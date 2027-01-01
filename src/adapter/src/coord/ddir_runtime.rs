// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Creates DDIR runtimes and keeps their hosts running.
//!
//! A runtime's tables come in two steps. Its log and state exist from the start, next to it. Its
//! outputs depend on the program, so they and their schemas are created once the host has one and
//! says what they are.
//!
//! [`Coordinator::launch_ddir_runtime`] brings a host up to date with the catalog. It runs when the
//! coordinator starts and whenever a runtime gets tables. The host's config is a secret, both because
//! it has credentials and because the host can then restart without the coordinator.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
use mz_catalog::SYSTEM_CONN_ID;
use mz_catalog::memory::error::ErrorKind;
use mz_catalog::memory::objects::{
    CatalogItem, DataSourceDesc, DdirRuntime, Table, TableDataSource,
};
use mz_ddir_client::{Collection, HostConfig, Output, Status};
use mz_ore::collections::CollectionExt;
use mz_ore::instrument;
use mz_ore::retry::Retry;
use mz_repr::role_id::RoleId;
use mz_repr::{CatalogItemId, GlobalId, RelationDesc, RelationVersion, Timestamp};
use mz_secrets::SecretsController;
use mz_sql::catalog::CatalogError;
use mz_sql::names::{
    DatabaseId, ItemQualifiers, ObjectId, QualifiedItemName, ResolvedDatabaseSpecifier, ResolvedIds,
};
use mz_sql::plan::{self, DdirRuntimeCollection, StatementContext};
use mz_sql::rbac;
use mz_sql::session::metadata::SessionMetadata;
use mz_storage_client::controller::DataSource;
use mz_storage_types::sources::Timeline;
use timely::PartialOrder;
use timely::progress::Antichain;
use uuid::Uuid;

use crate::catalog::{self, Catalog};
use crate::command::ExecuteResponse;
use crate::coord::id_bundle::CollectionIdBundle;
use crate::coord::timeline::TimelineContext;
use crate::coord::{Coordinator, Message};
use crate::session::Session;
use crate::{AdapterError, AdapterNotice};

/// How often to ask a host whether it knows its outputs.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

impl Coordinator {
    #[instrument]
    pub(super) async fn sequence_create_ddir_runtime(
        &mut self,
        session: &Session,
        plan::CreateDdirRuntimePlan {
            name,
            runtime,
            if_not_exists,
        }: plan::CreateDdirRuntimePlan,
        resolved_ids: ResolvedIds,
    ) -> Result<ExecuteResponse, AdapterError> {
        if !self.controller.ddir.is_available() {
            return Err(AdapterError::Unsupported(
                "DDIR runtimes in this environment",
            ));
        }
        let role_id = *session.current_role_id();
        let allowed_sizes = self
            .catalog()
            .get_role_allowed_cluster_sizes(&Some(role_id));
        self.catalog()
            .ensure_valid_replica_size(&allowed_sizes, &runtime.size, false)?;
        let timeline = self
            .catalog()
            .validate_timeline_context(runtime.inputs.values().copied())?;
        match timeline {
            TimelineContext::TimelineDependent(Timeline::EpochMilliseconds)
            | TimelineContext::TimestampDependent
            | TimelineContext::TimestampIndependent => (),
            TimelineContext::TimelineDependent(_) => {
                return Err(AdapterError::Unsupported(
                    "DDIR runtime inputs in a timeline other than that of tables",
                ));
            }
        }

        let ids = self.allocate_user_ids(3).await?;
        let [(id, global_id), log_ids, state_ids] = ids[..] else {
            unreachable!("asked for three ids");
        };
        let mut ops = vec![catalog::Op::CreateItem {
            id,
            name: name.clone(),
            item: CatalogItem::DdirRuntime(DdirRuntime {
                create_sql: runtime.create_sql,
                global_id,
                inputs: runtime.inputs.clone(),
                size: runtime.size,
                output_database: runtime.output_database,
                resolved_ids,
            }),
            owner_id: role_id,
        }];
        // The storage controller needs the log's id to be less than the state's.
        for (ids, suffix, collection, desc) in [
            (
                log_ids,
                "log",
                DdirRuntimeCollection::Log,
                mz_ddir_client::log_desc(),
            ),
            (
                state_ids,
                "state",
                DdirRuntimeCollection::State,
                mz_ddir_client::state_desc(),
            ),
        ] {
            let table_name = QualifiedItemName {
                qualifiers: name.qualifiers.clone(),
                item: format!("{}_{suffix}", name.item),
            };
            ops.push(create_table_op(
                self.catalog(),
                role_id,
                (id, &name),
                table_name,
                ids,
                collection,
                desc,
            )?);
        }

        // Keep the inputs readable until the log and state hold them.
        let inputs = CollectionIdBundle {
            storage_ids: runtime.inputs.into_values().collect(),
            compute_ids: BTreeMap::new(),
        };
        let _read_holds = self.acquire_read_holds(&inputs);
        match self.catalog_transact(Some(session), ops).await {
            Ok(()) => Ok(ExecuteResponse::CreatedDdirRuntime),
            Err(AdapterError::Catalog(mz_catalog::memory::error::Error {
                kind: ErrorKind::Sql(CatalogError::ItemAlreadyExists(_, existing)),
            })) if if_not_exists && existing == name.item => {
                session.add_notice(AdapterNotice::ObjectAlreadyExists {
                    name: name.item,
                    ty: "DDIR runtime",
                });
                Ok(ExecuteResponse::CreatedDdirRuntime)
            }
            Err(e) => Err(e),
        }
    }

    /// Creates the outputs of a runtime's program, unless they exist.
    #[instrument]
    pub(super) async fn create_ddir_outputs(
        &mut self,
        runtime_id: CatalogItemId,
        outputs: BTreeMap<String, Output>,
    ) {
        let Some(entry) = self.catalog().try_get_entry(&runtime_id) else {
            return;
        };
        let CatalogItem::DdirRuntime(runtime) = entry.item() else {
            return;
        };
        if !DdirTables::new(self.catalog(), runtime_id)
            .outputs
            .is_empty()
        {
            return;
        }
        let (runtime_name, owner_id) = (entry.name().clone(), *entry.owner_id());
        let database = runtime.output_database;

        let created: Result<(), AdapterError> = async {
            let schemas = outputs.values().map(|output| output.schema.clone());
            self.ensure_ddir_schemas(owner_id, database, schemas.collect())
                .await?;
            let count = u64::try_from(outputs.len()).expect("known to fit");
            let ids = self.allocate_user_ids(count).await?;
            let mut ops = vec![];
            for (ids, (name, Output { schema, desc })) in ids.into_iter().zip_eq(outputs) {
                let database_spec = ResolvedDatabaseSpecifier::Id(database);
                let schema = self.catalog().resolve_schema_in_database(
                    &database_spec,
                    &schema,
                    &SYSTEM_CONN_ID,
                )?;
                let table_name = QualifiedItemName {
                    qualifiers: ItemQualifiers {
                        database_spec,
                        schema_spec: schema.id.clone(),
                    },
                    item: name.clone(),
                };
                ops.push(create_table_op(
                    self.catalog(),
                    owner_id,
                    (runtime_id, &runtime_name),
                    table_name,
                    ids,
                    DdirRuntimeCollection::Output(name),
                    desc,
                )?);
            }
            self.catalog_transact(None, ops).await
        }
        .await;
        if let Err(error) = created {
            // The launch task asks again, so this can still succeed once the cause is gone.
            tracing::warn!(%runtime_id, %error, "cannot create the outputs of a DDIR runtime");
        }
    }

    /// Creates those schemas of a runtime's program that do not exist. They outlive the runtime.
    ///
    /// The program picks the names, so this checks that the runtime's owner may use them.
    async fn ensure_ddir_schemas(
        &mut self,
        owner_id: RoleId,
        database_id: DatabaseId,
        schemas: BTreeSet<String>,
    ) -> Result<(), AdapterError> {
        let database_spec = ResolvedDatabaseSpecifier::Id(database_id);
        let mut containers = vec![];
        let mut ops = vec![];
        for schema_name in schemas {
            let existing = self.catalog().resolve_schema_in_database(
                &database_spec,
                &schema_name,
                &SYSTEM_CONN_ID,
            );
            if let Ok(schema) = existing {
                containers.push(ObjectId::Schema((database_spec, schema.id.clone())));
            } else {
                containers.push(ObjectId::Database(database_id));
                ops.push(catalog::Op::CreateSchema {
                    database_id: database_spec,
                    schema_name,
                    owner_id,
                });
            }
        }
        let catalog = self.catalog().for_sessionless_user(owner_id);
        rbac::check_create_without_session(&catalog, owner_id, containers)?;
        if !ops.is_empty() {
            self.catalog_transact(None, ops).await?;
        }
        Ok(())
    }

    /// The first time at which all of a new runtime's tables are readable.
    pub(super) async fn ddir_table_since(
        &self,
        runtime_id: CatalogItemId,
        collection: &DdirRuntimeCollection,
    ) -> Antichain<Timestamp> {
        let collections = &self.controller.storage_collections;
        match collection {
            DdirRuntimeCollection::Log | DdirRuntimeCollection::State => {
                let mut since = Antichain::from_elem(self.get_local_read_ts().await);
                for id in ddir_inputs(self.catalog(), runtime_id).into_values() {
                    let frontiers = collections.collection_frontiers(id).expect("input exists");
                    if PartialOrder::less_than(&since, &frontiers.read_capabilities) {
                        since = frontiers.read_capabilities;
                    }
                }
                since
            }
            DdirRuntimeCollection::Output(_) => {
                let state = DdirTables::new(self.catalog(), runtime_id).state;
                let frontiers = collections.collection_frontiers(state);
                frontiers.expect("state exists").read_capabilities
            }
        }
    }

    /// Ensures that the runtime's host runs with a config that matches the catalog.
    pub(super) fn launch_ddir_runtime(&mut self, runtime_id: CatalogItemId) {
        if self.controller.read_only() {
            return;
        }
        let CatalogItem::DdirRuntime(runtime) = self.catalog().get_entry(&runtime_id).item() else {
            unreachable!("{runtime_id} is not a DDIR runtime");
        };
        let allocation = self.catalog().cluster_replica_sizes().0.get(&runtime.size);
        let Some(allocation) = allocation.cloned() else {
            tracing::error!(%runtime_id, size = runtime.size, "DDIR runtime has unknown size");
            return;
        };
        let mut config = self.ddir_host_config(runtime_id);
        let needs_outputs = config.outputs.is_none();

        let secrets = Arc::clone(&self.secrets_controller);
        let controller = self.controller.ddir.clone();
        let internal_cmd_tx = self.internal_cmd_tx.clone();
        let launch = async move {
            config.token = Retry::default()
                .clamp_backoff(Duration::from_secs(30))
                .retry_async(async |_| {
                    ddir_token(&*secrets, runtime_id).await.inspect_err(|error| {
                        tracing::warn!(%runtime_id, %error, "cannot read the config of a DDIR host");
                    })
                })
                .await
                .expect("retries forever");
            let contents = serde_json::to_vec(&config).expect("valid JSON");
            let addr = Retry::default()
                .clamp_backoff(Duration::from_secs(30))
                .retry_async(async |_| {
                    let launched: Result<_, anyhow::Error> = async {
                        secrets.ensure(runtime_id, &contents).await?;
                        controller.ensure_host(runtime_id, allocation.clone())
                    }
                    .await;
                    launched.inspect_err(|error| {
                        tracing::warn!(%runtime_id, %error, "cannot launch a DDIR host");
                    })
                })
                .await
                .expect("retries forever");
            if !needs_outputs {
                return;
            }
            loop {
                // The host may be starting, and it waits for as long as nobody sends a program.
                if let Ok(Status::NeedsOutputs(outputs)) =
                    mz_ddir_client::status(&addr, &config.token).await
                {
                    let message = Message::DdirRuntimeNeedsOutputs {
                        runtime_id,
                        outputs,
                    };
                    // Only fails when shutting down.
                    let _ = internal_cmd_tx.send(message);
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        };
        let task = mz_ore::task::spawn(|| format!("launch-ddir-runtime-{runtime_id}"), launch);
        // This aborts the previous launch, whose config is out of date.
        self.ddir_launches.insert(runtime_id, task.abort_on_drop());
    }

    /// Stops the host of a runtime that is no longer in the catalog.
    pub(super) fn drop_ddir_runtime(&mut self, runtime_id: CatalogItemId) {
        let launch = self.ddir_launches.remove(&runtime_id);
        let secrets = Arc::clone(&self.secrets_controller);
        let controller = self.controller.ddir.clone();
        mz_ore::task::spawn(|| format!("drop-ddir-runtime-{runtime_id}"), async move {
            if let Some(launch) = launch {
                // Otherwise it could start the host again.
                launch.abort_and_wait().await;
            }
            // If either of these fails, the next bootstrap repeats it.
            if let Err(error) = controller.drop_host(runtime_id) {
                tracing::warn!(%runtime_id, %error, "cannot stop a DDIR host");
            }
            if let Err(error) = secrets.delete(runtime_id).await {
                tracing::warn!(%runtime_id, %error, "cannot delete the config of a DDIR host");
            }
        });
    }

    pub(super) fn bootstrap_ddir_runtimes(&mut self) {
        if self.controller.read_only() {
            return;
        }
        let runtimes: Vec<_> = self
            .catalog()
            .entries()
            .filter(|entry| matches!(entry.item(), CatalogItem::DdirRuntime(_)))
            .map(|entry| entry.id())
            .collect();
        let cleanup = self
            .controller
            .ddir
            .remove_other_hosts(runtimes.iter().copied().collect());
        mz_ore::task::spawn(|| "remove-other-ddir-hosts", async move {
            if let Err(error) = cleanup.await {
                tracing::warn!(%error, "cannot stop unused DDIR hosts");
            }
        });
        for runtime in runtimes {
            self.launch_ddir_runtime(runtime);
        }
    }

    fn ddir_host_config(&self, runtime_id: CatalogItemId) -> HostConfig {
        let collection = |id| {
            let collections = &self.controller.storage_collections;
            let metadata = collections.collection_metadata(id);
            let metadata = metadata.expect("collections exist");
            Collection {
                shard: metadata.data_shard,
                desc: metadata.relation_desc,
                txns: metadata.txns_shard,
            }
        };
        let tables = DdirTables::new(self.catalog(), runtime_id);
        let frontiers = self
            .controller
            .storage_collections
            .collection_frontiers(tables.state)
            .expect("state exists");
        let location = self.controller.ddir.persist_location();
        HostConfig {
            blob_url: location.blob_uri.to_string_unredacted(),
            consensus_url: location.consensus_uri.to_string_unredacted(),
            // The launch task fills this in.
            token: String::new(),
            // The dependencies between the runtime's tables keep this before anything that the host
            // has yet to write.
            start: frontiers.read_capabilities.into_element().into(),
            inputs: ddir_inputs(self.catalog(), runtime_id)
                .into_iter()
                .map(|(name, id)| (name, collection(id)))
                .collect(),
            log: collection(tables.log).shard,
            state: collection(tables.state).shard,
            outputs: (!tables.outputs.is_empty()).then(|| {
                let outputs = tables.outputs.into_iter();
                outputs.map(|(name, id)| (name, collection(id))).collect()
            }),
            timestamp_oracle_url: self
                .controller
                .ddir
                .timestamp_oracle_url()
                .map(|url| url.to_string_unredacted()),
            persist_pubsub_url: Some(self.controller.ddir.persist_pubsub_url().to_string()),
            tick: self.catalog().system_config().default_timestamp_interval(),
        }
    }
}

/// The token that a runtime's host already has, or a new one.
async fn ddir_token(
    secrets: &dyn SecretsController,
    runtime_id: CatalogItemId,
) -> Result<String, anyhow::Error> {
    // A failure to read an existing token must not replace it, because a running container has it.
    if !secrets.list().await?.contains(&runtime_id) {
        return Ok(Uuid::new_v4().to_string());
    }
    let config = secrets.reader().read(runtime_id).await?;
    let config: HostConfig = serde_json::from_slice(&config)?;
    Ok(config.token)
}

/// The collections of a runtime's tables.
struct DdirTables {
    log: GlobalId,
    state: GlobalId,
    outputs: BTreeMap<String, GlobalId>,
}

impl DdirTables {
    fn new(catalog: &Catalog, runtime_id: CatalogItemId) -> Self {
        let (mut log, mut state, mut outputs) = (None, None, BTreeMap::new());
        for id in catalog.get_entry(&runtime_id).used_by() {
            let entry = catalog.get_entry(id);
            let CatalogItem::Table(Table {
                data_source:
                    TableDataSource::DataSource {
                        desc: DataSourceDesc::DdirRuntime { collection, .. },
                        ..
                    },
                ..
            }) = entry.item()
            else {
                continue;
            };
            let id = entry.latest_global_id();
            match collection {
                DdirRuntimeCollection::Log => log = Some(id),
                DdirRuntimeCollection::State => state = Some(id),
                DdirRuntimeCollection::Output(name) => {
                    outputs.insert(name.clone(), id);
                }
            }
        }
        DdirTables {
            log: log.expect("runtimes have a log"),
            state: state.expect("runtimes have a state"),
            outputs,
        }
    }
}

/// The collections that a runtime reads, by the program's names for them.
fn ddir_inputs(catalog: &Catalog, runtime_id: CatalogItemId) -> BTreeMap<String, GlobalId> {
    let CatalogItem::DdirRuntime(runtime) = catalog.get_entry(&runtime_id).item() else {
        unreachable!("{runtime_id} is not a DDIR runtime");
    };
    let first_version = |id| {
        // Every version has the same shard, but only the first is sure to have a smaller id than
        // the runtime's tables.
        let entry = catalog.get_entry_by_global_id(id);
        entry.global_ids().next().expect("items have a collection")
    };
    let inputs = runtime.inputs.iter();
    inputs
        .map(|(name, id)| (name.clone(), first_version(id)))
        .collect()
}

/// Describes to the storage controller how one of a runtime's tables is written.
pub(super) fn ddir_data_source(
    catalog: &Catalog,
    runtime_id: CatalogItemId,
    collection: &DdirRuntimeCollection,
) -> DataSource {
    // A host that restarts first finds the least upper of the state and outputs. It then reads the
    // state, the log and the inputs just before that.
    let mut dependencies: Vec<_> = ddir_inputs(catalog, runtime_id).into_values().collect();
    dependencies.sort();
    dependencies.dedup();
    let tables = DdirTables::new(catalog, runtime_id);
    match collection {
        DdirRuntimeCollection::Log => (),
        DdirRuntimeCollection::State => dependencies.push(tables.log),
        DdirRuntimeCollection::Output(_) => dependencies.extend([tables.log, tables.state]),
    }
    DataSource::DdirRuntime { dependencies }
}

fn create_table_op(
    catalog: &Catalog,
    owner_id: RoleId,
    runtime: (CatalogItemId, &QualifiedItemName),
    name: QualifiedItemName,
    (id, global_id): (CatalogItemId, GlobalId),
    collection: DdirRuntimeCollection,
    desc: RelationDesc,
) -> Result<catalog::Op, AdapterError> {
    let conn_catalog = catalog.for_sessionless_user(owner_id);
    let scx = StatementContext::new(None, &conn_catalog);
    let (table, resolved_ids) =
        plan::ddir_runtime_table(&scx, runtime, &name, collection.clone(), desc)?;
    let (runtime_id, _) = runtime;
    Ok(catalog::Op::CreateItem {
        id,
        name,
        item: CatalogItem::Table(Table {
            create_sql: Some(table.create_sql),
            desc: table.desc,
            collections: BTreeMap::from([(RelationVersion::root(), global_id)]),
            conn_id: None,
            resolved_ids,
            custom_logical_compaction_window: table.compaction_window,
            is_retained_metrics_object: false,
            data_source: TableDataSource::DataSource {
                desc: DataSourceDesc::DdirRuntime {
                    runtime_id,
                    collection,
                },
                timeline: Timeline::EpochMilliseconds,
            },
        }),
        owner_id,
    })
}
