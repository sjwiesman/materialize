// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs users' containers.
//!
//! A container that uses a DDIR runtime gets the address and token of its host in the environment
//! variables `MZ_DDIR_RUNTIME_URL` and `MZ_DDIR_RUNTIME_TOKEN`.

use std::collections::BTreeMap;
use std::num::NonZero;
use std::time::Duration;

use anyhow::Context;
use dec::OrderedDecimal;
use mz_catalog::memory::error::ErrorKind;
use mz_catalog::memory::objects::{CatalogItem, Container};
use mz_ddir_client::HostConfig;
use mz_ore::collections::CollectionExt;
use mz_ore::instrument;
use mz_ore::retry::Retry;
use mz_repr::CatalogItemId;
use mz_sql::catalog::CatalogError;
use mz_sql::names::ResolvedIds;
use mz_sql::plan;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{
    ContainerOption, ContainerOptionName, Raw, Statement, Value, WithOptionValue,
};

use crate::catalog;
use crate::command::ExecuteResponse;
use crate::coord::Coordinator;
use crate::session::Session;
use crate::{AdapterError, AdapterNotice};

impl Coordinator {
    #[instrument]
    pub(super) async fn sequence_create_container(
        &mut self,
        session: &Session,
        plan::CreateContainerPlan {
            name,
            container,
            if_not_exists,
        }: plan::CreateContainerPlan,
        resolved_ids: ResolvedIds,
    ) -> Result<ExecuteResponse, AdapterError> {
        if !self.controller.containers.is_available() {
            return Err(AdapterError::Unsupported("containers in this environment"));
        }
        let role_id = *session.current_role_id();
        let allowed_sizes = self
            .catalog()
            .get_role_allowed_cluster_sizes(&Some(role_id));
        let (size, create_sql) = match container.size {
            Some(size) => (size, container.create_sql),
            None => {
                let size = self.default_container_size(&allowed_sizes)?;
                // The default can change later, and this container must not.
                let create_sql = with_size(&container.create_sql, &size)?;
                (size, create_sql)
            }
        };
        self.catalog()
            .ensure_valid_replica_size(&allowed_sizes, &size, false)?;

        let (id, global_id) = self.allocate_user_id().await?;
        let op = catalog::Op::CreateItem {
            id,
            name: name.clone(),
            item: CatalogItem::Container(Container {
                create_sql,
                global_id,
                image: container.image,
                size,
                runtime: container.runtime,
                ports: container.ports,
                resolved_ids,
            }),
            owner_id: role_id,
        };
        match self.catalog_transact(Some(session), vec![op]).await {
            Ok(()) => Ok(ExecuteResponse::CreatedContainer),
            Err(AdapterError::Catalog(mz_catalog::memory::error::Error {
                kind: ErrorKind::Sql(CatalogError::ItemAlreadyExists(_, existing)),
            })) if if_not_exists && existing == name.item => {
                session.add_notice(AdapterNotice::ObjectAlreadyExists {
                    name: name.item,
                    ty: "container",
                });
                Ok(ExecuteResponse::CreatedContainer)
            }
            Err(e) => Err(e),
        }
    }

    /// The cheapest size that a container can have.
    fn default_container_size(&self, allowed: &[String]) -> Result<String, AdapterError> {
        self.catalog()
            .cluster_replica_sizes()
            .enabled_allocations()
            .filter(|(name, _)| allowed.is_empty() || allowed.contains(name))
            // A container is one process, whatever its size says.
            .filter(|(_, allocation)| allocation.scale == NonZero::<u16>::MIN)
            .min_by_key(|(name, allocation)| {
                let credits = OrderedDecimal(allocation.credits_per_hour);
                (credits, allocation.workers, *name)
            })
            .map(|(name, _)| name.clone())
            .ok_or_else(|| AdapterError::Internal("no size is available for containers".into()))
    }

    /// Ensures that a container runs.
    pub(super) fn launch_container(&mut self, id: CatalogItemId) {
        if self.controller.read_only() {
            return;
        }
        let CatalogItem::Container(container) = self.catalog().get_entry(&id).item() else {
            unreachable!("{id} is not a container");
        };
        let container = container.clone();
        let allocation = self
            .catalog()
            .cluster_replica_sizes()
            .0
            .get(&container.size);
        let Some(allocation) = allocation.cloned() else {
            tracing::error!(%id, size = container.size, "container has unknown size");
            return;
        };
        let secrets = self.secrets_controller.reader();
        let containers = self.controller.containers.clone();
        let ddir = self.controller.ddir.clone();
        let launch = async move {
            Retry::default()
                .clamp_backoff(Duration::from_secs(30))
                .retry_async(async |_| {
                    let launched: Result<_, anyhow::Error> = async {
                        let mut env = BTreeMap::new();
                        if let Some(runtime) = container.runtime {
                            let addr = ddir.host_addr(runtime);
                            let addr = addr.context("the DDIR runtime is starting")?;
                            let url = if addr.starts_with('/') {
                                format!("unix:{addr}")
                            } else {
                                format!("http://{addr}")
                            };
                            let config = secrets.read(runtime).await?;
                            let config: HostConfig = serde_json::from_slice(&config)?;
                            env.insert("MZ_DDIR_RUNTIME_URL".into(), url);
                            env.insert("MZ_DDIR_RUNTIME_TOKEN".into(), config.token);
                        }
                        let image = container.image.clone();
                        containers.ensure_container(
                            id,
                            image,
                            env,
                            &container.ports,
                            allocation.clone(),
                        )
                    }
                    .await;
                    launched.inspect_err(|error| {
                        tracing::info!(%id, %error, "cannot launch a container yet");
                    })
                })
                .await
                .expect("retries forever");
        };
        let task = mz_ore::task::spawn(|| format!("launch-container-{id}"), launch);
        self.container_launches.insert(id, task.abort_on_drop());
    }

    /// Stops a container that is no longer in the catalog.
    pub(super) fn drop_container(&mut self, id: CatalogItemId) {
        let launch = self.container_launches.remove(&id);
        let containers = self.controller.containers.clone();
        mz_ore::task::spawn(|| format!("drop-container-{id}"), async move {
            if let Some(launch) = launch {
                // Otherwise it could start the container again.
                launch.abort_and_wait().await;
            }
            // If this fails, the next bootstrap repeats it.
            if let Err(error) = containers.drop_container(id) {
                tracing::warn!(%id, %error, "cannot stop a container");
            }
        });
    }

    pub(super) fn bootstrap_containers(&mut self) {
        if self.controller.read_only() {
            return;
        }
        let ids: Vec<_> = self
            .catalog()
            .entries()
            .filter(|entry| matches!(entry.item(), CatalogItem::Container(_)))
            .map(|entry| entry.id())
            .collect();
        let cleanup = self
            .controller
            .containers
            .remove_other_containers(ids.iter().copied().collect());
        mz_ore::task::spawn(|| "remove-other-containers", async move {
            if let Err(error) = cleanup.await {
                tracing::warn!(%error, "cannot stop unused containers");
            }
        });
        for id in ids {
            self.launch_container(id);
        }
    }
}

/// Adds a size to a `CREATE CONTAINER` statement that has none.
fn with_size(create_sql: &str, size: &str) -> Result<String, AdapterError> {
    let stmt = mz_sql::parse::parse(create_sql)
        .map_err(|e| AdapterError::Internal(e.to_string()))?
        .into_element()
        .ast;
    let Statement::<Raw>::CreateContainer(mut stmt) = stmt else {
        return Err(AdapterError::Internal("not a CREATE CONTAINER".into()));
    };
    stmt.options.push(ContainerOption {
        name: ContainerOptionName::Size,
        value: Some(WithOptionValue::Value(Value::String(size.into()))),
    });
    Ok(stmt.to_ast_string_stable())
}
