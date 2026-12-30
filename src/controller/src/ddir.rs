// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs the hosts of DDIR runtimes as orchestrator services.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::num::NonZero;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use anyhow::{Context, anyhow};
use mz_orchestrator::{DiskLimit, NamespacedOrchestrator, ServiceConfig, ServicePort};
use mz_ore::url::SensitiveUrl;
use mz_persist_client::PersistLocation;
use mz_repr::CatalogItemId;
use mz_secrets_cli::SecretsReaderCliArgs;

use crate::clusters::ReplicaAllocation;

/// Starts and stops the hosts of DDIR runtimes.
///
/// Each runtime has one host process. Two hosts of the same runtime cannot corrupt it, but fence each
/// other, so only a controller that is not read-only may start any.
#[derive(Clone, Debug)]
pub struct DdirController {
    orchestrator: Arc<dyn NamespacedOrchestrator>,
    image: Option<String>,
    persist_location: PersistLocation,
    timestamp_oracle_url: Option<SensitiveUrl>,
    persist_pubsub_url: String,
    deploy_generation: u64,
    secrets_args: SecretsReaderCliArgs,
    /// The addresses of the hosts that this process has launched.
    addrs: Arc<Mutex<BTreeMap<CatalogItemId, String>>>,
}

impl DdirController {
    pub(crate) fn new(
        orchestrator: Arc<dyn NamespacedOrchestrator>,
        image: Option<String>,
        persist_location: PersistLocation,
        timestamp_oracle_url: Option<SensitiveUrl>,
        persist_pubsub_url: String,
        deploy_generation: u64,
        secrets_args: SecretsReaderCliArgs,
    ) -> Self {
        DdirController {
            orchestrator,
            image,
            persist_location,
            timestamp_oracle_url,
            persist_pubsub_url,
            deploy_generation,
            secrets_args,
            addrs: Default::default(),
        }
    }

    /// Whether this environment knows how to run hosts.
    pub fn is_available(&self) -> bool {
        self.image.is_some()
    }

    /// Where hosts find their shards.
    pub fn persist_location(&self) -> &PersistLocation {
        &self.persist_location
    }

    /// Where hosts find the timestamp oracle.
    pub fn timestamp_oracle_url(&self) -> Option<&SensitiveUrl> {
        self.timestamp_oracle_url.as_ref()
    }

    /// Where hosts learn of new data in their shards.
    pub fn persist_pubsub_url(&self) -> &str {
        &self.persist_pubsub_url
    }

    /// Ensures that the runtime's host is running, and returns its HTTP address. The host reads its
    /// config from the secret with the runtime's id.
    pub fn ensure_host(
        &self,
        runtime: CatalogItemId,
        allocation: ReplicaAllocation,
    ) -> Result<String, anyhow::Error> {
        let image = self
            .image
            .clone()
            .context("this environment has no image for DDIR hosts")?;
        let secrets_args = self.secrets_args.to_flags();
        let service = self.orchestrator.ensure_service(
            &self.service_name(runtime).to_string(),
            ServiceConfig {
                app_name: "ddir-host".into(),
                image,
                init_container_image: None,
                args: Box::new(move |assigned| {
                    let mut args = vec![
                        format!("--listen-addr={}", assigned.listen_addrs["http"]),
                        format!("--config-secret={runtime}"),
                        format!("--workers={}", allocation.workers),
                    ];
                    args.extend(secrets_args.clone());
                    args
                }),
                ports: vec![ServicePort {
                    name: "http".into(),
                    port_hint: 6880,
                }],
                memory_limit: allocation.memory_limit,
                memory_request: None,
                cpu_limit: allocation.cpu_limit,
                cpu_request: allocation.cpu_request,
                scale: NonZero::<u16>::MIN,
                labels: BTreeMap::from([
                    ("ddir-runtime-id".into(), runtime.to_string()),
                    ("generation".into(), self.deploy_generation.to_string()),
                    ("type".into(), "ddir-host".into()),
                ]),
                annotations: BTreeMap::new(),
                availability_zones: None,
                other_replicas_selector: vec![],
                replicas_selector: vec![],
                disk_limit: Some(DiskLimit::ZERO),
                swap_enabled: false,
                node_selector: allocation.selectors,
                env: BTreeMap::new(),
                untrusted: false,
            },
        )?;
        let addr = service
            .addresses("http")
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("the host of {runtime} has no address"))?;
        let mut addrs = self.addrs.lock().expect("lock poisoned");
        addrs.insert(runtime, addr.clone());
        Ok(addr)
    }

    /// The address of the runtime's host, once [`Self::ensure_host`] has launched it.
    pub fn host_addr(&self, runtime: CatalogItemId) -> Option<String> {
        let addrs = self.addrs.lock().expect("lock poisoned");
        addrs.get(&runtime).cloned()
    }

    /// Stops the runtime's host, if it is running.
    pub fn drop_host(&self, runtime: CatalogItemId) -> Result<(), anyhow::Error> {
        self.addrs.lock().expect("lock poisoned").remove(&runtime);
        let name = self.service_name(runtime).to_string();
        self.orchestrator.drop_service(&name)
    }

    /// Returns a task that stops the hosts of earlier deploy generations, and those of any runtime
    /// that is not in `runtimes`.
    pub fn remove_other_hosts(
        &self,
        runtimes: BTreeSet<CatalogItemId>,
    ) -> impl Future<Output = Result<(), anyhow::Error>> + use<> {
        let orchestrator = Arc::clone(&self.orchestrator);
        remove_other_services(orchestrator, self.deploy_generation, runtimes)
    }

    fn service_name(&self, runtime: CatalogItemId) -> ItemServiceName {
        ItemServiceName {
            item: runtime,
            generation: self.deploy_generation,
        }
    }
}

/// Drops the services of generations before `current`, and those of any item that is not in `items`.
pub(crate) async fn remove_other_services(
    orchestrator: Arc<dyn NamespacedOrchestrator>,
    current: u64,
    items: BTreeSet<CatalogItemId>,
) -> Result<(), anyhow::Error> {
    for service in orchestrator.list_services().await? {
        let name: ItemServiceName = service.parse()?;
        let orphaned = name.generation == current && !items.contains(&name.item);
        if name.generation < current || orphaned {
            orchestrator.drop_service(&service)?;
        }
    }
    Ok(())
}

/// The name of the service in the orchestrator that belongs to a catalog item.
#[derive(Debug, PartialEq)]
pub(crate) struct ItemServiceName {
    pub item: CatalogItemId,
    pub generation: u64,
}

impl fmt::Display for ItemServiceName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-gen-{}", self.item, self.generation)
    }
}

impl FromStr for ItemServiceName {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (item, generation) = s
            .split_once("-gen-")
            .ok_or_else(|| anyhow!("invalid service name: {s}"))?;
        Ok(ItemServiceName {
            item: item.parse()?,
            generation: generation.parse()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn service_name_roundtrip() {
        let name = ItemServiceName {
            item: CatalogItemId::User(12),
            generation: 3,
        };
        assert_eq!(name.to_string().parse::<ItemServiceName>().unwrap(), name);
    }
}
