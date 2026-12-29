// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs users' containers as orchestrator services.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::sync::Arc;

use mz_orchestrator::{DiskLimit, NamespacedOrchestrator, ServiceConfig, ServicePort};
use mz_repr::CatalogItemId;

use crate::clusters::ReplicaAllocation;
use crate::ddir::{ItemServiceName, remove_other_services};

/// Starts and stops users' containers.
///
/// Only a controller that is not read-only may start any, because a container acts on the world.
#[derive(Clone, Debug)]
pub struct ContainerController {
    orchestrator: Arc<dyn NamespacedOrchestrator>,
    deploy_generation: u64,
}

impl ContainerController {
    pub(crate) fn new(
        orchestrator: Arc<dyn NamespacedOrchestrator>,
        deploy_generation: u64,
    ) -> Self {
        ContainerController {
            orchestrator,
            deploy_generation,
        }
    }

    /// Whether this environment knows how to run containers.
    pub fn is_available(&self) -> bool {
        self.orchestrator.supports_untrusted()
    }

    /// Ensures that a container runs `image`, which others can reach at `ports`. A container that
    /// already runs keeps its `env`.
    pub fn ensure_container(
        &self,
        container: CatalogItemId,
        image: String,
        env: BTreeMap<String, String>,
        ports: &[u16],
        allocation: ReplicaAllocation,
    ) -> Result<(), anyhow::Error> {
        self.orchestrator.ensure_service(
            &self.service_name(container),
            ServiceConfig {
                app_name: "container".into(),
                image,
                init_container_image: None,
                args: Box::new(|_| vec![]),
                ports: ports
                    .iter()
                    .map(|port| ServicePort {
                        name: format!("port-{port}"),
                        port_hint: *port,
                    })
                    .collect(),
                memory_limit: allocation.memory_limit,
                memory_request: None,
                cpu_limit: allocation.cpu_limit,
                cpu_request: allocation.cpu_request,
                scale: NonZero::<u16>::MIN,
                labels: BTreeMap::from([
                    ("container-id".into(), container.to_string()),
                    ("generation".into(), self.deploy_generation.to_string()),
                    ("type".into(), "container".into()),
                ]),
                annotations: BTreeMap::new(),
                availability_zones: None,
                other_replicas_selector: vec![],
                replicas_selector: vec![],
                disk_limit: Some(DiskLimit::ZERO),
                swap_enabled: false,
                node_selector: allocation.selectors,
                env,
                untrusted: true,
            },
        )?;
        Ok(())
    }

    /// Stops the container, if it is running.
    pub fn drop_container(&self, container: CatalogItemId) -> Result<(), anyhow::Error> {
        self.orchestrator
            .drop_service(&self.service_name(container))
    }

    /// Returns a task that stops the containers of earlier deploy generations, and any that is not
    /// in `containers`.
    pub fn remove_other_containers(
        &self,
        containers: BTreeSet<CatalogItemId>,
    ) -> impl Future<Output = Result<(), anyhow::Error>> + use<> {
        let orchestrator = Arc::clone(&self.orchestrator);
        remove_other_services(orchestrator, self.deploy_generation, containers)
    }

    fn service_name(&self, container: CatalogItemId) -> String {
        let name = ItemServiceName {
            item: container,
            generation: self.deploy_generation,
        };
        name.to_string()
    }
}
