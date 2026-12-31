// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shared types for the `mz-controller` crate
//! How Materialize configures and talks to the hosts of DDIR runtimes.
//!
//! A host starts with a [`HostConfig`] and serves HTTP to whoever has its token:
//!
//! * `PUT /program` installs a [`Manifest`]. The first one is permanent. Sending the same one again
//!   has no effect, and sending another fails with 409.
//! * `GET /status` returns a [`Status`].
//! * `POST /events` takes [`Events`] and returns `{"committed": time}`. Fails with 409 if `after` is
//!   not the time of the last commit.
//! * `GET /events` returns [`Kept`], for a client that has lost track of what it sent.
//! * `GET /changes?outputs=a,b&from=time` streams a [`Cut`] per line. Without `from`, the first line
//!   has the outputs' contents. Fails with 410 if some change at `from` is no longer available, which
//!   can only be after a minute. A line can come before SQL can read its changes, but no restart takes
//!   them back. `inputs=a,b` instead streams what the program's collections hold,
//!   which the outputs may not reflect yet.
//! * `GET /changes?inputs=a,b&parts=true&at=time` starts with the contents at a time, over as many
//!   lines as that takes. Those have this time as their `upper`, and their order can differ from one
//!   request to the next. A line without changes follows them, whose `upper` is later. Without `at`,
//!   the time is the latest that is complete. Fails with 410 if it is no longer available, and with
//!   425 if it is not complete. It stays available while no commit is more than 100 ms later.
//! * `GET /now` returns `{"now": time}`, a time no earlier than that of any write to Materialize that
//!   finished before the request. A stream of inputs that is complete through it has those writes.
//! * `POST /lookup` takes a list of [`Lookup`] and returns a list of [`Found`] for each. Fails with 410
//!   if some time is no longer available, and with 425 if the outputs have not reached it.
//! * `POST /query` takes a [`Query`] and returns an [`Answer`]. Nothing about it is durable. Fails with
//!   410 if the time is no longer available, and with 425 if the program has not reached it.
//! * `GET /program` returns the installed [`Manifest`], or fails with 404.
//! * `GET /inputs` returns an [`InputDesc`] for each collection that the program may read, by name.
//! * `POST /hold` takes a [`Hold`]. Fails with 410 if the time is no longer available.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::{Context, bail};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use mz_ore::netio::Stream;
use mz_persist_types::ShardId;
use mz_repr::{RelationDesc, SqlScalarType};
use serde::{Deserialize, Serialize};

/// What Materialize decides about a host. It contains credentials.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub blob_url: String,
    pub consensus_url: String,
    /// What a request needs in its `Authorization` header, after `Bearer`.
    pub token: String,
    /// The time whose input contents the program starts from. Once the program has committed
    /// something, it resumes from there and this has no effect.
    ///
    /// Materialize must keep the inputs, log and state readable at this time, and afterwards at the
    /// time just before the least upper of the state and outputs.
    pub start: u64,
    /// The shards that the program may read, by input name.
    pub inputs: BTreeMap<String, Collection>,
    /// Holds the program and its events.
    pub log: ShardId,
    /// Holds what the program remembers from earlier times.
    pub state: ShardId,
    /// The shard for each of the program's outputs. The host needs these once it has a program, and
    /// reads its config again until they appear.
    pub outputs: Option<BTreeMap<String, Collection>>,
    /// The timestamp oracle of the environment, if hosts can use it.
    #[serde(default)]
    pub timestamp_oracle_url: Option<String>,
    /// The server that tells hosts of new data in their shards. Without it they poll.
    #[serde(default)]
    pub persist_pubsub_url: Option<String>,
    /// How often the time of a program with [`Clock::Host`] advances.
    #[serde(default = "default_tick")]
    pub tick: Duration,
}

fn default_tick() -> Duration {
    Duration::from_secs(1)
}

/// A table that a program needs for one of its outputs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Output {
    pub schema: String,
    pub desc: RelationDesc,
}

/// A shard that holds a Materialize collection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Collection {
    pub shard: ShardId,
    pub desc: RelationDesc,
    /// The shard of the transactions that write this one, which says how far it is complete.
    #[serde(default)]
    pub txns: Option<ShardId>,
}

/// The columns of a log shard.
pub fn log_desc() -> RelationDesc {
    text_desc(["input", "key", "val"])
}

/// The columns of a state shard.
pub fn state_desc() -> RelationDesc {
    text_desc(["name", "key", "val"])
}

fn text_desc(columns: [&str; 3]) -> RelationDesc {
    let mut desc = RelationDesc::builder();
    for column in columns {
        desc = desc.with_column(column, SqlScalarType::String.nullable(false));
    }
    desc.finish()
}

/// How long an event stays in its input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Retention {
    /// For the one time it is committed at.
    Pulse,
    /// Until the client commits the same row with an opposite diff.
    Keep,
    /// The program has no such input. The event changes the stored output of the same name, whose
    /// contents the host never reads again. The key is a tuple of all columns, each an `Option`, and
    /// the value is `tuple()`.
    Append,
}

/// A program and what it needs from its host.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// The DDIR text.
    pub program: String,
    /// The inputs that take events, and the outputs that do. The program's other inputs are
    /// collections.
    #[serde(default)]
    pub events: BTreeMap<String, Retention>,
    /// The columns that the program takes from a collection, in the order of its input's fields. Each
    /// has a name and a type, which is that of the column, or `text` or `json` for any column. The
    /// name `*` with the type `json` is an object of the whole row. A collection that is not here
    /// gives all of its columns with their own types.
    ///
    /// The host does not read a collection that the program does not declare, and only serves its
    /// changes to clients. The key of a change is a tuple of all columns, and the value is `tuple()`.
    #[serde(default)]
    pub inputs: BTreeMap<String, Vec<(String, String)>>,
    /// The outputs in each schema, with the name and SQL type of each column. An output is a table
    /// of the same name. A schema that does not exist is created. A column is nullable if the
    /// program gives it an `Option` type.
    pub outputs: BTreeMap<String, BTreeMap<String, Vec<(String, String)>>>,
    /// The outputs that the host keeps in memory to answer a [`Lookup`]. Those that are not in
    /// `outputs` as well are not stored anywhere.
    #[serde(default)]
    pub lookups: BTreeSet<String>,
    /// The outputs whose indexes stay in the dataflow, for a [`Query`] to read. Those that are not in
    /// `outputs` as well are not stored anywhere.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub queries: BTreeSet<String>,
    #[serde(default)]
    pub clock: Clock,
}

/// What makes time pass for a program.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Clock {
    /// The program's collections, or the host's clock if it has none. SQL can always read the outputs
    /// at the current time.
    #[default]
    Host,
    /// Nothing but [`Events`], so that the client can choose the time of each and respond to a change
    /// in a collection at the time of the change. The outputs stand still, and SQL waits for them,
    /// while the client sends none.
    Events,
}

/// The events that are in effect at a time, for the inputs with [`Retention::Keep`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Kept {
    pub at: u64,
    pub events: Vec<Event>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// No program is installed.
    NeedsProgram,
    /// The program is installed and needs these outputs.
    NeedsOutputs(BTreeMap<String, Output>),
    /// The outputs are durable up to this time, or complete if there is none.
    Running { upper: Option<u64> },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Events {
    /// The earliest time to commit at.
    #[serde(default)]
    pub at: u64,
    /// Commits only if this is the time of the last commit. A client that starts with an empty commit
    /// thereby stops an earlier one that always sends this.
    #[serde(default)]
    pub after: Option<u64>,
    /// Whether to respond only once the program's outputs durably reflect the events.
    #[serde(default)]
    pub wait: bool,
    /// Does the same as a [`Hold`] at this time. Nothing commits if that fails.
    #[serde(default)]
    pub hold: Option<u64>,
    pub events: Vec<Event>,
}

/// A signed row for an event input.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    /// A time before that of the commit. Without one, the event has the time of the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
    pub input: String,
    /// The key and value in the spelling that DDIR feeds use, such as `tuple(1,list(2,3))`.
    pub key: String,
    #[serde(default = "unit")]
    pub val: String,
    #[serde(default = "one")]
    pub diff: i64,
}

fn unit() -> String {
    "tuple()".into()
}

fn one() -> i64 {
    1
}

/// Asks for the rows of an output that have some key, as of a time.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lookup {
    pub output: String,
    pub key: String,
    pub at: u64,
}

/// Asks for the outputs of a program that runs once, over indexes that the installed program keeps.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    /// The DDIR text.
    pub program: String,
    /// Which of [`Manifest::queries`] each input reads, by the input's label.
    #[serde(default)]
    pub inputs: BTreeMap<String, String>,
    /// The rows of every other input, by label. Each has a key and a value in the spelling of
    /// [`Event`].
    #[serde(default)]
    pub params: BTreeMap<String, Vec<(String, String)>>,
    /// The time to read at. Without one, this is the latest that is complete.
    #[serde(default)]
    pub at: Option<u64>,
}

/// The contents of a [`Query`]'s outputs at a time.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    pub at: u64,
    /// The rows of each output as key, value and number of copies, in no particular order.
    pub outputs: BTreeMap<String, Vec<(String, String, i64)>>,
}

/// The columns of a collection that a program may read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputDesc {
    pub columns: Vec<InputColumn>,
    /// Sets of columns, by position, whose values together appear in at most one row.
    pub keys: Vec<Vec<usize>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputColumn {
    pub name: String,
    /// The SQL type without its modifiers. That of an array or list ends in `[]`.
    #[serde(rename = "type")]
    pub typ: String,
    pub nullable: bool,
}

/// Keeps every time from `at` on available to a [`Lookup`] or [`Query`], for [`HOLD_DURATION`] or until the next
/// request like it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hold {
    pub at: u64,
}

/// How long a [`Hold`] lasts, so that a client that is gone does not make the host's memory grow.
pub const HOLD_DURATION: Duration = Duration::from_secs(60);

/// A row and how many copies of it exist.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Found {
    pub val: String,
    pub diff: i64,
}

/// A signed change to an output.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Change {
    pub key: String,
    pub val: String,
    pub time: u64,
    pub diff: i64,
}

/// A line of a change stream. It has every change to the stream's collections since the previous line
/// and before `upper`. Nothing follows a line without an `upper`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Cut {
    pub upper: Option<u64>,
    /// The changes by input or output, without those that have none.
    pub changes: BTreeMap<String, Vec<Change>>,
}

/// The status of the host that listens at `addr`.
pub async fn status(addr: &str, token: &str) -> Result<Status, anyhow::Error> {
    let (code, body) = request(addr, token, Method::GET, "/status", vec![]).await?;
    if !code.is_success() {
        bail!("{code}: {}", String::from_utf8_lossy(&body));
    }
    Ok(serde_json::from_slice(&body)?)
}

/// Sends one request to the host that listens at `addr`, which may be a Unix socket.
pub async fn request(
    addr: &str,
    token: &str,
    method: Method,
    path: &str,
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), anyhow::Error> {
    let stream = Stream::connect(addr)
        .await
        .with_context(|| format!("connecting to {addr}"))?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let connection = mz_ore::task::spawn(|| "ddir-client-connection", connection);
    let _connection = connection.abort_on_drop();
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "ddir-host")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .body(Full::new(Bytes::from(body)))?;
    let response = sender.send_request(request).await?;
    let code = response.status();
    Ok((code, response.into_body().collect().await?.to_bytes()))
}
