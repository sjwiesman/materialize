// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Runs next to a DDIR runtime, as a container of it, and serves its inputs as indexes.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use mz_opensearch::config::Config;
use mz_opensearch::host::Host;
use mz_opensearch::server::Server;
use mz_ore::cli::{self, CliConfig};

#[derive(Debug, Parser)]
struct Args {
    /// The URL of the runtime. Materialize sets this in a container.
    #[clap(long, env = "MZ_DDIR_RUNTIME_URL")]
    runtime_url: String,
    /// What the runtime wants to see in requests. Materialize sets this in a container.
    #[clap(long, env = "MZ_DDIR_RUNTIME_TOKEN", hide_env_values = true)]
    runtime_token: String,
    /// A JSON file that says who can connect and what the indexes look like.
    #[clap(
        long,
        env = "MZ_OPENSEARCH_CONFIG",
        default_value = "/etc/mz-opensearch/config.json"
    )]
    config: PathBuf,
    #[clap(long, env = "MZ_OPENSEARCH_LISTEN", default_value = "0.0.0.0:9200")]
    listen: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    let args: Args = cli::parse_args(CliConfig::default());
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let path = args.config.display().to_string();
    let config = std::fs::read(&args.config).with_context(|| format!("reading {path}"))?;
    let config: Config =
        serde_json::from_slice(&config).with_context(|| format!("reading {path}"))?;
    let server = Server::new(Host::new(&args.runtime_url, args.runtime_token)?, config)?;
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!("listening on {}", listener.local_addr()?);
    let router = server.clone().router();
    tokio::select! {
        served = axum::serve(listener, router) => served.context("serving requests"),
        never = async {
            server.install().await?;
            server.hold().await;
            Ok(())
        } => never,
    }
}
