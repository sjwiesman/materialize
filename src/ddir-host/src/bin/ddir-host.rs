// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Hosts the DDIR runtime that a [`HostConfig`] describes.
//!
//! See [`mz_ddir_client`] for what it serves. It exits if anything but a request fails, and expects
//! to be restarted.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::num::NonZero;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Query as Params, State};
use axum::http::header::{AUTHORIZATION, CONTENT_LENGTH};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use futures::{StreamExt, TryStreamExt, stream};
use mz_build_info::{BuildInfo, build_info};
use mz_ddir_client::wire::{read_lookups, write_found};
use mz_ddir_client::{
    Bytes, Clock, Committed, Found, HOLD_DURATION, Header, Hold, HostConfig, InputDesc, Lookup,
    MAX_HOLDER_BYTES, MAX_HOLDERS, Manifest, Query, Status,
};
use mz_ddir_host::changes::{Frames, Reader, Side};
use mz_ddir_host::metrics::Metrics;
use mz_ddir_host::receive::{Arrived, EVENT_BYTES, Memory, Received, receive};
use mz_ddir_host::{
    Asker, Config, Host, HostError, Intake, Live, check, describe, install, installed,
};
use mz_dyncfg::{ConfigUpdates, ConfigVal};
use mz_orchestrator_tracing::{StaticTracingConfig, TracingCliArgs};
use mz_ore::cli::CliConfig;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::netio::{Listener, SocketAddr, Stream};
use mz_ore::now::SYSTEM_TIME;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::rpc::{
    GrpcPubSubClient, PersistPubSubClient, PersistPubSubClientConfig, PubSubClientConnection,
};
use mz_persist_client::{PersistClient, PersistLocation};
use mz_repr::{CatalogItemId, Timestamp};
use mz_secrets::SecretsReader;
use mz_secrets_cli::SecretsReaderCliArgs;
use mz_storage_types::sources::Timeline;
use mz_timestamp_oracle::{TimestampOracle, TimestampOracleConfig};
use subtle::ConstantTimeEq;
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};

/// Persist stores writes below this size inline.
const INLINE_WRITE_BYTES: usize = 64 * 1024;

/// How much history to keep without a hold, in milliseconds. Clients ask for the latest time first
/// and read at it a moment later.
const RECENT: u64 = 5_000;

const BUILD_INFO: BuildInfo = build_info!();

#[derive(Debug, clap::Parser)]
#[clap(name = "ddir-host")]
struct Args {
    /// Where to serve HTTP.
    #[clap(long)]
    listen_addr: SocketAddr,
    /// The secret that holds the host's config.
    #[clap(long)]
    config_secret: CatalogItemId,
    /// How many threads run the program.
    #[clap(long, default_value = "1")]
    workers: NonZero<usize>,
    #[clap(flatten)]
    secrets: SecretsReaderCliArgs,
    #[clap(flatten)]
    tracing: TracingCliArgs,
    /// Orchestrators pass this to every service. A host has only one process.
    #[clap(long, default_value = "0")]
    process: usize,
    /// Orchestrators pass this to services that get no swap, which a host does not need to know.
    #[clap(long)]
    no_swap: bool,
}

/// Why a request failed, for the client to read.
type Failure = (StatusCode, String);

enum Request {
    Install(Manifest, oneshot::Sender<Result<(), Failure>>),
    Commit(Received, oneshot::Sender<Result<u64, Failure>>),
    Lookup(
        Vec<Lookup>,
        oneshot::Sender<Result<Vec<Vec<Found>>, Failure>>,
    ),
    Hold(Hold, oneshot::Sender<Result<(), Failure>>),
}

#[derive(Clone)]
struct Server {
    requests: mpsc::Sender<Request>,
    status: Arc<Mutex<Status>>,
    /// Set once the program runs.
    reader: Arc<OnceLock<Reader>>,
    /// The same, for queries.
    asker: Arc<OnceLock<Asker>>,
    /// The same, for commits.
    intake: Arc<OnceLock<Arc<Intake>>>,
    memory: Memory,
    /// Set once a program is installed.
    program: Arc<OnceLock<Manifest>>,
    inputs: Arc<BTreeMap<String, InputDesc>>,
    oracle: Option<Arc<dyn TimestampOracle<Timestamp> + Send + Sync>>,
}

impl Server {
    async fn send<T>(
        &self,
        request: impl FnOnce(oneshot::Sender<Result<T, Failure>>) -> Request,
    ) -> Result<T, Failure> {
        let stopping = || (StatusCode::SERVICE_UNAVAILABLE, "stopping".to_string());
        let (tx, rx) = oneshot::channel();
        let sent = self.requests.send(request(tx)).await;
        sent.map_err(|_| stopping())?;
        rx.await.map_err(|_| stopping())?
    }

    fn set_status(&self, status: Status) {
        *self.status.lock().expect("lock poisoned") = status;
    }
}

struct Incoming(Listener);

impl axum::serve::Listener for Incoming {
    type Io = Stream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Stream, SocketAddr) {
        loop {
            match self.0.accept().await {
                Ok(accepted) => return accepted,
                Err(error) => {
                    tracing::warn!(%error, "cannot accept a connection");
                    // The cause may be a limit on open files.
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Rejects requests that do not have the token.
async fn authorize(
    State(expected): State<Arc<str>>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let header = request.headers().get(AUTHORIZATION);
    let token = header.and_then(|header| header.as_bytes().strip_prefix(b"Bearer "));
    let authorized = token.is_some_and(|token| token.ct_eq(expected.as_bytes()).into());
    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

/// The largest body, except that of a commit, which [`receive`] limits.
const MAX_BODY: usize = 64 << 20;

/// How many times its size a body can take once it is decoded, roughly.
const DECODED: usize = 32;

/// Takes the memory for the body of a request and for what it says.
async fn admit(
    State(memory): State<Memory>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let reads = request.method() == Method::GET || request.uri().path() == "/events";
    if reads {
        return next.run(request).await;
    }
    let len = request.headers().get(CONTENT_LENGTH);
    let len = len.and_then(|len| len.to_str().ok()?.parse().ok());
    let len = len.unwrap_or(MAX_BODY);
    if len > MAX_BODY {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    match memory.take(len * DECODED) {
        Ok(_taken) => next.run(request).await,
        Err(e) => failure(e).into_response(),
    }
}

/// A body that keeps its memory until the client has read nearly all of it.
fn holding(body: Vec<u8>, taken: OwnedSemaphorePermit) -> Body {
    /// How much is sent at a time.
    const PIECE: usize = 1 << 20;
    let pieces = stream::unfold((Bytes::from(body), taken), async |(mut rest, taken)| {
        let piece = rest.split_to(rest.len().min(PIECE));
        (!piece.is_empty()).then_some((Ok::<_, io::Error>(piece), (rest, taken)))
    });
    Body::from_stream(pieces)
}

fn router(server: Server, token: String) -> Router {
    Router::new()
        .route(
            "/status",
            get(async |State(server): State<Server>| {
                Json(server.status.lock().expect("lock poisoned").clone())
            }),
        )
        .route(
            "/program",
            put(
                async |State(server): State<Server>, Json(manifest): Json<Manifest>| {
                    server.send(|tx| Request::Install(manifest, tx)).await
                },
            )
            .get(async |State(server): State<Server>| {
                let missing = || (StatusCode::NOT_FOUND, "no program is installed".to_string());
                let manifest = server.program.get().ok_or_else(missing)?;
                Ok::<_, Failure>(Json(manifest.clone()))
            }),
        )
        .route(
            "/events",
            post(async |State(server): State<Server>, body: Body| {
                // What arrives has to be cleaned up even if the client is gone, which drops this future.
                let commit = mz_ore::task::spawn(|| "ddir-host-commit", async move {
                    let intake = server.intake.get().ok_or_else(starting)?;
                    let body = body.into_data_stream();
                    let received = receive(intake, &server.memory, body).await;
                    let received = received.map_err(failure)?;
                    server.send(|tx| Request::Commit(received, tx)).await
                });
                let time = commit.await?;
                Ok::<_, Failure>(Json(BTreeMap::from([("committed", time)])))
            }),
        )
        .route(
            "/events",
            get(async |State(server): State<Server>| {
                let source = server.reader.get().ok_or_else(starting)?;
                Ok::<_, Failure>(source.kept().await.map_err(failure)?.to_binary())
            }),
        )
        .route(
            "/now",
            get(async |State(server): State<Server>| {
                let oracle = server.oracle.as_ref().ok_or_else(|| {
                    let error = "this environment has no timestamp oracle for hosts";
                    (StatusCode::NOT_IMPLEMENTED, error.to_string())
                })?;
                let now = u64::from(oracle.read_ts().await);
                Ok::<_, Failure>(Json(BTreeMap::from([("now", now)])))
            }),
        )
        .route(
            "/lookup",
            post(async |State(server): State<Server>, body: Bytes| {
                let lookups = read_lookups(&body).map_err(malformed)?;
                let found = server.send(|tx| Request::Lookup(lookups, tx)).await?;
                let bytes = found.iter().flatten().map(|f| EVENT_BYTES + f.val.len());
                let taken = server.memory.take(bytes.sum()).map_err(failure)?;
                Ok::<_, Failure>(holding(write_found(&found), taken))
            }),
        )
        .route(
            "/query",
            post(async |State(server): State<Server>, body: Bytes| {
                let query = Query::from_binary(&body).map_err(malformed)?;
                let asker = server.asker.get().ok_or_else(starting)?;
                let answer = asker.query(query).await.map_err(failure)?.to_binary();
                let taken = server.memory.take(answer.len()).map_err(failure)?;
                Ok::<_, Failure>(holding(answer, taken))
            }),
        )
        .route(
            "/inputs",
            get(async |State(server): State<Server>| Json(BTreeMap::clone(&server.inputs))),
        )
        .route(
            "/hold",
            post(
                async |State(server): State<Server>, Json(hold): Json<Hold>| {
                    server.send(|tx| Request::Hold(hold, tx)).await
                },
            ),
        )
        .route(
            "/changes",
            get(
                async |State(server): State<Server>, Params(query): Params<Follow>| {
                    follow(&server, query).await
                },
            ),
        )
        .layer(middleware::from_fn_with_state(server.memory.clone(), admit))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(Arc::from(token), authorize))
        .with_state(server)
}

/// Which changes to stream.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Follow {
    /// The names of outputs, with commas between them.
    outputs: Option<String>,
    /// The same for inputs.
    inputs: Option<String>,
    from: Option<u64>,
    /// Whether the contents come in parts.
    #[serde(default)]
    parts: bool,
    /// The time of those contents.
    at: Option<u64>,
    frames: Option<NonZero<usize>>,
    /// Numbers of columns, with commas between them.
    by: Option<String>,
}

/// More than this helps nobody, and each costs memory.
const MAX_FRAMES: usize = 1024;

async fn follow(
    server: &Server,
    Follow {
        outputs,
        inputs,
        from,
        parts,
        at,
        frames,
        by,
    }: Follow,
) -> Result<Body, Failure> {
    let (side, names) = match (outputs, inputs) {
        (Some(names), None) => (Side::Outputs, names),
        (None, Some(names)) => (Side::Inputs, names),
        _ => {
            let error = "expected either outputs or inputs".to_string();
            return Err((StatusCode::UNPROCESSABLE_ENTITY, error));
        }
    };
    let names: Vec<_> = names.split(',').map(String::from).collect();
    let count = frames.unwrap_or(NonZero::<usize>::MIN);
    if count.get() > MAX_FRAMES {
        let error = format!("a stream has at most {MAX_FRAMES} frames");
        return Err((StatusCode::UNPROCESSABLE_ENTITY, error));
    }
    let by = by.iter().flat_map(|by| by.split(','));
    let by = by.map(|by| by.parse::<usize>()).collect::<Result<_, _>>();
    let by = by.map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, format!("by: {e}")))?;
    let frames = Frames { count, by };
    let source = server.reader.get().ok_or_else(starting)?;
    let cuts = match (side, parts, from, at) {
        (Side::Inputs, true, None, at) => source.parts(&names, at, frames).await,
        (_, false, from, None) => source.follow(side, &names, from, frames).await,
        _ => {
            let error = "parts are for the contents of inputs at a time".to_string();
            return Err((StatusCode::UNPROCESSABLE_ENTITY, error));
        }
    };
    let cuts = cuts.map_err(failure)?;
    let messages = cuts
        .map_ok(|cut| stream::iter(cut).map(Ok::<_, HostError>))
        .try_flatten();
    Ok(Body::from_stream(messages))
}

fn malformed(error: anyhow::Error) -> Failure {
    (StatusCode::UNPROCESSABLE_ENTITY, format!("{error:#}"))
}

fn starting() -> Failure {
    let error = "the program is starting".to_string();
    (StatusCode::SERVICE_UNAVAILABLE, error)
}

fn failure(error: HostError) -> Failure {
    let code = match &error {
        HostError::InvalidEvent(_) | HostError::InvalidRead(_) => StatusCode::UNPROCESSABLE_ENTITY,
        HostError::TooOld(_) => StatusCode::GONE,
        HostError::TooNew => StatusCode::TOO_EARLY,
        HostError::Busy | HostError::Memory { alone: false } => StatusCode::TOO_MANY_REQUESTS,
        HostError::Memory { alone: true } => StatusCode::PAYLOAD_TOO_LARGE,
        HostError::Stalled => StatusCode::REQUEST_TIMEOUT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (code, error.to_string())
}

/// Refuses a request that needs a different phase.
fn refuse(request: Request, installed: &Manifest) {
    // The client is gone if sending fails.
    match request {
        Request::Install(manifest, tx) => {
            let _ = tx.send(if manifest == *installed {
                Ok(())
            } else {
                let error = "the runtime has a different program".to_string();
                Err((StatusCode::CONFLICT, error))
            });
        }
        Request::Commit(_, tx) => {
            let _ = tx.send(Err(starting()));
        }
        Request::Lookup(_, tx) => {
            let _ = tx.send(Err(starting()));
        }
        Request::Hold(_, tx) => {
            let _ = tx.send(Err(starting()));
        }
    }
}

/// Waits for a program that can run.
async fn obtain(
    client: &PersistClient,
    config: &HostConfig,
    requests: &mut mpsc::Receiver<Request>,
) -> Result<Manifest, anyhow::Error> {
    loop {
        match requests.recv().await.context("the server stopped")? {
            Request::Install(manifest, tx) => {
                if let Err(e) = check(&manifest, &config.inputs) {
                    let _ = tx.send(Err((StatusCode::UNPROCESSABLE_ENTITY, format!("{e:#}"))));
                    continue;
                }
                let text = serde_json::to_string(&manifest)?;
                install(client, config.log, config.start, text).await?;
                let _ = tx.send(Ok(()));
                return Ok(manifest);
            }
            request => refuse(request, &Manifest::default()),
        }
    }
}

async fn read_config(
    secrets: &dyn SecretsReader,
    id: CatalogItemId,
) -> Result<HostConfig, anyhow::Error> {
    let config = secrets.read(id).await?;
    // The error could quote a credential.
    serde_json::from_slice(&config).map_err(|_| anyhow!("the config is invalid"))
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    let args: Args = mz_ore::cli::parse_args(CliConfig {
        env_prefix: Some("DDIR_HOST_"),
        enable_version_flag: true,
    });
    let metrics_registry = MetricsRegistry::new();
    let static_config = StaticTracingConfig {
        service_name: "ddir-host",
        build_info: BUILD_INFO,
    };
    let _tracing = args
        .tracing
        .configure_tracing(static_config, metrics_registry.clone())
        .await?;
    mz_alloc::register_metrics_into(&metrics_registry).await;
    let secrets = mz_secrets_loader::load(args.secrets).await?;
    let mut config = read_config(&*secrets, args.config_secret).await?;
    let persist_cfg = PersistConfig::new_default_configs(&BUILD_INFO, SYSTEM_TIME.clone());
    let mut updates = ConfigUpdates::default();
    // A commit waits for its events to be durable, and a small write is faster in the consensus store
    // than as a blob of its own.
    let inline = ConfigVal::Usize(INLINE_WRITE_BYTES);
    updates.add_dynamic("persist_inline_writes_single_max_bytes", inline);
    // The PubSub client only connects once the configs have been synced.
    persist_cfg.apply_from(&updates);
    let persist = PersistClientCache::new(
        persist_cfg,
        &metrics_registry,
        |persist_cfg, metrics| match &config.persist_pubsub_url {
            Some(url) => {
                let config = PersistPubSubClientConfig {
                    url: url.clone(),
                    caller_id: args.tracing.log_prefix.clone().unwrap_or_default(),
                    persist_cfg: persist_cfg.clone(),
                };
                GrpcPubSubClient::connect(config, metrics)
            }
            None => PubSubClientConnection::noop(),
        },
    );
    let client = persist
        .open(PersistLocation {
            blob_uri: config.blob_url.parse().context("invalid blob URL")?,
            consensus_uri: config
                .consensus_url
                .parse()
                .context("invalid consensus URL")?,
        })
        .await?;

    let oracle = match &config.timestamp_oracle_url {
        Some(url) => {
            let url = url.parse().context("invalid timestamp oracle URL")?;
            let oracle = TimestampOracleConfig::from_url(&url, &metrics_registry)?;
            let timeline = Timeline::EpochMilliseconds.to_string();
            let now = SYSTEM_TIME.clone();
            Some(oracle.open(timeline, Timestamp::MIN, now, true).await)
        }
        None => None,
    };
    let manifest = installed(&client, config.log).await?;
    let inputs = config.inputs.iter();
    let inputs = inputs.map(|(name, input)| (name.clone(), describe(input)));
    let inputs = inputs.collect();
    let (requests, mut rx) = mpsc::channel(16);
    let server = Server {
        requests,
        status: Arc::new(Mutex::new(Status::NeedsProgram)),
        reader: Arc::new(OnceLock::new()),
        asker: Arc::new(OnceLock::new()),
        intake: Arc::new(OnceLock::new()),
        memory: Memory::default(),
        program: Arc::new(OnceLock::new()),
        inputs: Arc::new(inputs),
        oracle,
    };
    let listener = Incoming(Listener::bind(args.listen_addr).await?);
    let registry = metrics_registry.clone();
    let metrics = get(async move |headers: HeaderMap| {
        mz_http_util::handle_prometheus(&registry, headers).await
    });
    // Whoever collects metrics has no token.
    let router = router(server.clone(), config.token.clone()).route("/metrics", metrics);
    let serve = axum::serve(listener, router).into_future();
    let _serve = mz_ore::task::spawn(|| "ddir-host-http", serve).abort_on_drop();

    let manifest = match manifest {
        Some(manifest) => serde_json::from_str(&manifest)?,
        None => obtain(&client, &config, &mut rx).await?,
    };
    let _ = server.program.set(manifest.clone());
    let outputs = loop {
        if let Some(outputs) = config.outputs.take() {
            break outputs;
        }
        let needed = check(&manifest, &config.inputs)?;
        if needed.is_empty() {
            // Materialize has nothing to create, so the config would never change.
            break BTreeMap::new();
        }
        server.set_status(Status::NeedsOutputs(needed));
        let mut retry = std::pin::pin!(tokio::time::sleep(Duration::from_secs(1)));
        loop {
            tokio::select! {
                request = rx.recv() => refuse(request.context("the server stopped")?, &manifest),
                _ = &mut retry => break,
            }
        }
        config = read_config(&*secrets, args.config_secret).await?;
    };
    let live = Live::default();
    let reader = Reader::new(
        client.clone(),
        &manifest,
        config.inputs.clone(),
        outputs.clone(),
        config.log,
        live.clone(),
    )?;
    let tick = config.tick;
    let config = Config {
        program: manifest.program.clone(),
        collections: config.inputs,
        columns: manifest.inputs.clone(),
        events: manifest.events.clone(),
        outputs,
        lookups: manifest.lookups.clone(),
        queries: manifest.queries.clone(),
        log: config.log,
        state: config.state,
        slack: 0,
        workers: args.workers,
        metrics: Metrics::register_into(&metrics_registry),
        live,
        clock: manifest.clock,
        start: config.start,
    };
    run(&client, config, &manifest, tick, &server, reader, rx).await
}

async fn run(
    client: &PersistClient,
    config: Config,
    manifest: &Manifest,
    tick: Duration,
    server: &Server,
    reader: Reader,
    mut requests: mpsc::Receiver<Request>,
) -> Result<(), anyhow::Error> {
    let mut host = match Host::start(client, config).await {
        Ok(host) => host,
        Err(HostError::Finished) => {
            server.set_status(Status::Running {
                upper: None,
                committed: None,
            });
            loop {
                refuse(
                    requests.recv().await.context("the server stopped")?,
                    manifest,
                );
            }
        }
        Err(e) => return Err(e.into()),
    };
    // The inputs may be complete up to some time already, and nothing else may come for long.
    host.step().await?;
    // Before this, the outputs may have no contents to start a stream from.
    let mut reader = Some(reader);
    let _ = server.asker.set(host.asker());
    let _ = server.intake.set(host.intake());
    let mut holds = Holds::default();
    holds.add(String::new(), host.floor());
    let mut ticks = tokio::time::interval(tick);
    // The times and sizes of commits that are in the log but not in all outputs, and the sum.
    let mut backlog_bytes = host.outstanding();
    let mut backlog = VecDeque::from([(host.committed().unwrap_or(0), backlog_bytes)]);
    // The commits whose clients wait for the outputs.
    let mut waiting: Vec<(u64, oneshot::Sender<Result<u64, Failure>>)> = vec![];
    // The commits that have arrived, and when they stop to wait for the one before them.
    let mut arrived: Vec<(Instant, Received, oneshot::Sender<Result<u64, Failure>>)> = vec![];
    loop {
        let upper = host.upper();
        server.set_status(Status::Running {
            upper,
            committed: host.last().ok(),
        });
        if upper != Some(0)
            && let Some(reader) = reader.take()
        {
            let _ = server.reader.set(reader);
        }
        let passed = |time| upper.is_none_or(|upper| upper > time);
        for (time, tx) in waiting.extract_if(.., |(time, _)| passed(*time)) {
            let _ = tx.send(Ok(time));
        }
        while let Some((_, bytes)) = backlog.pop_front_if(|(time, _)| passed(*time)) {
            backlog_bytes -= bytes;
        }

        // Without a collection, nothing else tells the program that time passes, and its outputs must
        // keep up with the clock for SQL to read them.
        let ticking = !host.listening() && manifest.clock == Clock::Host;
        let last = host.committed().unwrap_or(u64::MAX);
        let now = Instant::now();
        let early = |received: &Received| received.header.after.is_some_and(|after| after > last);
        // A commit that is too early only gets an error, once it has waited for long enough.
        let due = arrived
            .iter()
            .position(|(until, received, _)| match early(received) {
                true => *until <= now,
                false => backlog_bytes <= MAX_BACKLOG,
            });
        if let Some(due) = due {
            let (_, received, tx) = arrived.remove(due);
            let (wait, bytes) = (received.header.wait, received.bytes);
            let result = commit(&mut host, &mut holds, received).await?;
            if let Ok(time) = result {
                backlog.push_back((time, bytes));
                backlog_bytes += bytes;
            }
            match result {
                Ok(time) if wait => waiting.push((time, tx)),
                result => {
                    let _ = tx.send(result);
                }
            }
            // Some requests below go on without this, and nothing else may come for long.
            host.step().await?;
        }
        let waits = arrived.iter().filter(|(_, received, _)| early(received));
        let patience = waits.map(|(until, _, _)| *until).min();
        let expires = patience.is_some();
        let patience = tokio::time::sleep_until(patience.unwrap_or(now).into());
        // These futures are cancel safe. Everything else runs to completion between them.
        tokio::select! {
            _ = std::future::ready(()), if due.is_some() => {}
            request = requests.recv() => match request.context("the server stopped")? {
                Request::Commit(received, tx) => {
                    arrived.push((Instant::now() + PREDECESSOR, received, tx));
                    continue;
                }
                Request::Lookup(lookups, tx) => {
                    let _ = tx.send(host.lookup(&lookups).map_err(failure));
                    continue;
                }
                Request::Hold(Hold { at, holder }, tx) => {
                    let result = holds.check(&host, &holder, at);
                    if result.is_ok() {
                        holds.add(holder, at);
                    }
                    let _ = tx.send(result);
                }
                request @ Request::Install(..) => refuse(request, manifest),
            },
            changed = host.changed() => changed?,
            _ = patience, if expires => continue,
            _ = ticks.tick(), if ticking => host.advance(SYSTEM_TIME()).await?,
        }
        host.step().await?;

        let latest = host
            .upper()
            .map_or_else(|| host.floor(), |upper| upper.saturating_sub(1));
        let recent = latest.saturating_sub(RECENT);
        let floor = holds.least().unwrap_or(recent);
        host.trim(floor.min(latest));
    }
}

/// How many bytes of events can be on their way to the outputs before the next commit has to wait. All of them
/// are in memory, in several forms.
const MAX_BACKLOG: usize = 256 << 20;

/// How long a commit waits for the one before it, whose events can still be on their way.
const PREDECESSOR: Duration = Duration::from_secs(60);

/// What clients still want to read, by holder.
#[derive(Default)]
struct Holds(BTreeMap<String, (u64, Instant)>);

impl Holds {
    fn check(&mut self, host: &Host, holder: &str, at: u64) -> Result<(), Failure> {
        self.expire();
        if at < host.floor() {
            return Err(failure(HostError::TooOld(host.floor())));
        }
        if holder.len() > MAX_HOLDER_BYTES {
            let error = format!("the name of a holder has more than {MAX_HOLDER_BYTES} bytes");
            return Err((StatusCode::UNPROCESSABLE_ENTITY, error));
        }
        if self.0.len() >= MAX_HOLDERS && !self.0.contains_key(holder) {
            let error = format!("there are {MAX_HOLDERS} holders already");
            return Err((StatusCode::TOO_MANY_REQUESTS, error));
        }
        Ok(())
    }

    fn add(&mut self, holder: String, at: u64) {
        self.0.insert(holder, (at, Instant::now() + HOLD_DURATION));
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.0.retain(|_, (_, expiry)| now < *expiry);
    }

    fn least(&mut self) -> Option<u64> {
        self.expire();
        self.0.values().map(|(at, _)| *at).min()
    }
}

/// Commits what has arrived, if it is still what the client expected. Fails if the host has to start
/// again.
async fn commit(
    host: &mut Host,
    holds: &mut Holds,
    received: Received,
) -> Result<Result<u64, Failure>, HostError> {
    let last = host.last()?;
    let Header {
        after, after_id, ..
    } = &received.header;
    let other_time = after.is_some_and(|after| after != last.at);
    if other_time || (!after_id.is_empty() && *after_id != last.id) {
        received.discard().await;
        let Committed { at, id } = last;
        let error = format!("the last commit is {id:?} at {at}");
        return Ok(Err((StatusCode::CONFLICT, error)));
    }
    if let Some(at) = received.header.hold
        && let Err(e) = holds.check(host, &received.header.holder, at)
    {
        received.discard().await;
        return Ok(Err(e));
    }
    let Received { header, events, .. } = received;
    let (frames, interval) = match events {
        Arrived::Frames(frames, interval) => (frames, interval),
        Arrived::Messages(frames) => match host.prepare_messages(frames, header.at).await {
            Ok(prepared) => prepared,
            Err(e @ HostError::InvalidEvent(_)) => return Ok(Err(failure(e))),
            Err(e) => return Err(e),
        },
    };
    host.commit_frames(frames, interval, header.id).await?;
    if let Some(at) = header.hold {
        holds.add(header.holder, at);
    }
    Ok(Ok(interval.at))
}
