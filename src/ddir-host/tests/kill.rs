// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
//! Kills a running `ddir-host` process at arbitrary moments.
//!
//! This needs consensus that outlives a process, so it is skipped unless
//! `MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL` names a Postgres-compatible database.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use futures::StreamExt;
use futures::future::join_all;
use http::{Method, StatusCode};
use mz_build_info::build_info;
use mz_ddir_client::wire::{Input, write_byte_list, write_commit, write_events, write_int};
use mz_ddir_client::{
    Bytes, Change, Collection, Committed, Cut, Event, Header, HostConfig, Messages, Output, Status,
    request, status,
};
use mz_ddir_host::shard;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_ore::task::spawn_blocking;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::rpc::PubSubClientConnection;
use mz_persist_client::{PersistClient, PersistLocation, ShardId};
use mz_repr::{Datum, RelationDesc, Row, SqlScalarType};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::process::{Child, Command};

const EVENTS: u64 = 600;
const KILLS: u32 = 15;

fn start(dir: &Path) -> Child {
    // The last process may have left its socket.
    let _ = std::fs::remove_file(dir.join("socket"));
    let flag = |name: &str, value: &Path| format!("--{name}={}", value.display());
    Command::new(env!("CARGO_BIN_EXE_ddir-host"))
        .arg(flag("listen-addr", &dir.join("socket")))
        .arg("--config-secret=u1")
        .arg("--workers=3")
        .arg("--secrets-reader=local-file")
        .arg(flag("secrets-reader-local-file-dir", dir))
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

const TOKEN: &str = "secret";

/// Sends every event before `until` that is not known to be processed, until all are.
async fn drive(addr: &str, done: &mut u64, until: u64) {
    while *done < until {
        let (mut key, mut val) = (vec![], vec![]);
        write_byte_list(&mut key, b"a");
        write_int(&mut key, i64::try_from(*done).unwrap());
        write_int(&mut val, 1);
        let event = Event {
            at: None,
            input: "claims".into(),
            key: key.into(),
            val: val.into(),
            diff: 1,
        };
        let header = Header {
            wait: true,
            ..Header::default()
        };
        let body = write_commit(&header, &[event]).unwrap();
        match request(addr, TOKEN, Method::POST, "/events", body).await {
            Ok((StatusCode::OK, _)) => *done += 1,
            // The host is starting, or dead.
            _ => tokio::time::sleep(Duration::from_millis(5)).await,
        }
    }
}

async fn send_program(addr: &str, program: &Value) -> (StatusCode, String) {
    let body = program.to_string().into_bytes();
    let (code, body) = request(addr, TOKEN, Method::PUT, "/program", body)
        .await
        .unwrap();
    (code, String::from_utf8(body.to_vec()).unwrap())
}

/// The first status that satisfies `ready`.
async fn wait_for(addr: &str, ready: impl Fn(&Status) -> bool) -> Status {
    loop {
        match status(addr, TOKEN).await {
            Ok(status) if ready(&status) => return status,
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // spawns processes
async fn events_are_processed_once_across_kills() {
    let Some((client, mut config, dir)) = setup().await else {
        return;
    };

    let limits = Collection {
        shard: ShardId::new(),
        desc: RelationDesc::builder()
            .with_column("account", SqlScalarType::String.nullable(false))
            .with_column("limit", SqlScalarType::Int64.nullable(false))
            .finish(),
        txns: None,
    };
    let limit = Row::pack_slice(&[Datum::String("a"), Datum::Int64(200)]);
    let mut writer = shard::appender(&client, &limits).await.unwrap();
    writer.append(vec![(limit, 0, 1)], None).await.unwrap();

    config.inputs = BTreeMap::from([("limits".into(), limits)]);
    write_config(dir.path(), &config);
    let addr = dir.path().join("socket").display().to_string();

    let program = json!({
        "program": include_str!("testdata/claims.ddp"),
        "events": {"claims": "pulse"},
        "outputs": {"claims_out": {
            "decisions": [
                ["account", "text"], ["id", "bigint"], ["amount", "bigint"], ["accepted", "boolean"],
            ],
            "available": [["account", "text"], ["amount", "bigint"]],
        }},
    });
    let host = start(dir.path());
    wait_for(&addr, |status| *status == Status::NeedsProgram).await;
    let mut wrong = program.clone();
    wrong["outputs"]["claims_out"]["available"][1][1] = json!("text");
    let (code, error) = send_program(&addr, &wrong).await;
    assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(error.contains("output available"), "{error}");
    assert_eq!(send_program(&addr, &program).await.0, StatusCode::OK);
    assert_eq!(send_program(&addr, &program).await.0, StatusCode::OK);
    assert_eq!(send_program(&addr, &wrong).await.0, StatusCode::CONFLICT);

    // The program survives a kill, and still needs its outputs.
    drop(host);
    let host = start(dir.path());
    let outputs = create_outputs(dir.path(), &mut config, &addr).await;
    let decisions = outputs["decisions"].clone();
    wait_for(&addr, |status| matches!(status, Status::Running { .. })).await;
    drop(host);

    let mut done = 0;
    for kill in 0..KILLS {
        // Spread the kills over startup, recovery and steady state.
        let mut host = start(dir.path());
        let lifetime = Duration::from_millis(150 + 97 * u64::from(kill));
        // However fast the host is, every kill leaves events for the next one.
        let until = EVENTS * u64::from(kill + 1) / u64::from(KILLS + 1);
        let _ = tokio::time::timeout(lifetime, drive(&addr, &mut done, until)).await;
        // This is SIGKILL.
        host.kill().await.unwrap();
    }
    assert!(done > 0, "no event was processed between kills");
    let _host = start(dir.path());
    drive(&addr, &mut done, EVENTS).await;

    let upper = shard::appender(&client, &decisions).await.unwrap().upper();
    let mut rows = shard::snapshot(&client, &decisions, upper.unwrap() - 1)
        .await
        .unwrap();
    differential_dataflow::consolidation::consolidate(&mut rows);
    let mut found: Vec<_> = rows
        .iter()
        .map(|(row, diff)| {
            assert_eq!(*diff, 1);
            let datums: Vec<_> = row.iter().collect();
            (datums[1].unwrap_int64(), datums[3].unwrap_bool())
        })
        .collect();
    found.sort();
    let events = i64::try_from(EVENTS).unwrap();
    let expected: Vec<_> = (0..events).map(|id| (id, id < 200)).collect();
    assert_eq!(found, expected);
}

/// Shards on disk and a host without inputs, unless there is no database for them.
async fn setup() -> Option<(PersistClient, HostConfig, TempDir)> {
    let Ok(consensus) = std::env::var("MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL") else {
        assert!(
            !mz_ore::env::is_var_truthy("CI"),
            "CI needs MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL"
        );
        eprintln!("skipping: MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL is not set");
        return None;
    };
    let dir = tempfile::tempdir().unwrap();
    let blob = format!("file://{}/blob", dir.path().display());
    let cache = PersistClientCache::new(
        // Persist refuses shards from versions that it does not know, such as that of tests.
        PersistConfig::new_default_configs(&build_info!(), SYSTEM_TIME.clone()),
        &MetricsRegistry::new(),
        |_, _| PubSubClientConnection::noop(),
    );
    let client = cache
        .open(PersistLocation {
            blob_uri: blob.parse().unwrap(),
            consensus_uri: consensus.parse().unwrap(),
        })
        .await
        .unwrap();
    let config = HostConfig {
        blob_url: blob,
        consensus_url: consensus,
        token: TOKEN.into(),
        start: 1,
        inputs: BTreeMap::new(),
        log: ShardId::new(),
        state: ShardId::new(),
        outputs: None,
        timestamp_oracle_url: None,
        persist_pubsub_url: None,
        tick: Duration::from_secs(1),
    };
    Some((client, config, dir))
}

fn write_config(dir: &Path, config: &HostConfig) {
    // The host may read at any time, so the change must be atomic.
    let path = dir.join("new");
    std::fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
    std::fs::rename(&path, dir.join("u1")).unwrap();
}

/// Creates the outputs that the host asks for, and returns them.
async fn create_outputs(
    dir: &Path,
    config: &mut HostConfig,
    addr: &str,
) -> BTreeMap<String, Collection> {
    let status = wait_for(addr, |status| matches!(status, Status::NeedsOutputs(_))).await;
    let Status::NeedsOutputs(outputs) = status else {
        unreachable!("just checked")
    };
    let outputs = outputs.into_iter().map(|(name, Output { desc, .. })| {
        let shard = ShardId::new();
        let txns = None;
        (name, Collection { shard, desc, txns })
    });
    let outputs: BTreeMap<_, _> = outputs.collect();
    config.outputs = Some(outputs.clone());
    write_config(dir, config);
    outputs
}

/// What a client does that has several threads, for an input that it copies to its state and to
/// appended rows.
struct Copier {
    addr: String,
    frames: usize,
    /// How many commits can be on their way.
    ahead: usize,
}

impl Copier {
    /// Copies everything before `until`. Returns an error if the host dies or refuses something, and
    /// then a new call goes on from what was committed.
    async fn run(&self, until: u64) -> Result<(), anyhow::Error> {
        let Status::Running { committed, .. } = status(&self.addr, TOKEN).await? else {
            bail!("not running");
        };
        let mut last = committed.context("finished")?;
        let query = format!(
            "inputs=rows&from={}&frames={}&by=1",
            last.at + 1,
            self.frames
        );
        let mut changes = Messages::changes(&self.addr, TOKEN, &query).await?;
        let mut sent = VecDeque::new();
        while last.at + 1 < until {
            let mut tasks = vec![];
            for _ in 0..self.frames {
                let message = changes.next().await?.context("no more changes")?;
                tasks.push(spawn_blocking(
                    || "copy",
                    move || {
                        let cut = Cut::from_binary(&message).unwrap();
                        let at = cut.upper.unwrap() - 1;
                        let changes = cut.changes.into_values().flatten();
                        let events: Vec<_> = changes.flat_map(copies).collect();
                        (at, events.len(), write_events(&events, at).unwrap())
                    },
                ));
            }
            let (mut body, mut events, mut at) = (vec![], 0, 0);
            for (own, count, frame) in join_all(tasks).await {
                at = own;
                events += u64::try_from(count)?;
                body.extend(frame);
            }
            let header = Header {
                at,
                after: Some(last.at),
                after_id: last.id,
                id: uuid(),
                ..Header::default()
            };
            last = Committed {
                at,
                id: header.id.clone(),
            };
            let mut all = header.to_binary()?;
            all.append(&mut body);
            all.extend([0; 4]);
            all.extend(u32::try_from(self.frames)?.to_le_bytes());
            all.extend(events.to_le_bytes());
            let addr = self.addr.clone();
            sent.push_back(mz_ore::task::spawn(|| "commit", async move {
                request(&addr, TOKEN, Method::POST, "/events", all).await
            }));
            while sent.len() > self.ahead || (last.at + 1 >= until && !sent.is_empty()) {
                let (code, body) = sent.pop_front().expect("not empty").await?;
                ensure!(code == StatusCode::OK, "{}", String::from_utf8_lossy(&body));
            }
        }
        Ok(())
    }
}

/// An id that no other attempt has.
fn uuid() -> String {
    ShardId::new().to_string()
}

/// The events for a row `(id, value)`. Both columns of the appended row are nullable.
fn copies(change: Change) -> [Event; 2] {
    let Change {
        key, time, diff, ..
    } = change;
    let id = key.len() - {
        let mut rest = Input(&key);
        rest.int().unwrap();
        rest.0.len()
    };
    let appended = [&[1], &key[..id], &[1], &key[id..]].concat();
    let event = |input: &str, key, val| Event {
        at: Some(time),
        input: input.into(),
        key,
        val,
        diff,
    };
    [
        event("state", key.slice(..id), key.slice(id..)),
        event("appended", appended.into(), Bytes::from_static(&[0])),
    ]
}

async fn copied(
    client: &PersistClient,
    config: &mut HostConfig,
    dir: &Path,
) -> (shard::Appender, BTreeMap<String, Collection>) {
    let rows = Collection {
        shard: ShardId::new(),
        desc: RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(false))
            .with_column("value", SqlScalarType::Int64.nullable(false))
            .finish(),
        txns: None,
    };
    let mut writer = shard::appender(client, &rows).await.unwrap();
    writer.append(vec![], Some(2)).await.unwrap();
    config.inputs = BTreeMap::from([("rows".into(), rows)]);
    write_config(dir, config);
    let program = json!({
        "program": "input state : (int, int); output kept = state;",
        "events": {"state": "keep", "appended": "append"},
        "clock": "events",
        "outputs": {"copies": {
            "kept": [["id", "bigint"], ["value", "bigint"]],
            "appended": [["id", "bigint"], ["value", "bigint"]],
        }},
    });
    let addr = dir.join("socket").display().to_string();
    let _host = start(dir);
    wait_for(&addr, |status| *status == Status::NeedsProgram).await;
    let (code, error) = send_program(&addr, &program).await;
    assert_eq!(code, StatusCode::OK, "{error}");
    let outputs = create_outputs(dir, config, &addr).await;
    wait_for(&addr, |status| matches!(status, Status::Running { .. })).await;
    (writer, outputs)
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // spawns processes
async fn a_parallel_client_is_exact_across_kills() {
    const STEPS: u64 = 250;
    const ROWS: u64 = 400;
    let Some((client, mut config, dir)) = setup().await else {
        return;
    };
    let (mut writer, outputs) = copied(&client, &mut config, dir.path()).await;
    let row = |step: u64, i: u64| {
        let id = i64::try_from(step * ROWS + i).unwrap();
        let value = i64::try_from(step).unwrap();
        Row::pack_slice(&[Datum::Int64(id), Datum::Int64(value)])
    };
    let written = mz_ore::task::spawn(|| "write", async move {
        for step in 2..STEPS {
            let rows = (0..ROWS).map(|i| (row(step, i), step, 1)).collect();
            writer.append(rows, Some(step + 1)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    });

    let addr = dir.path().join("socket").display().to_string();
    let mut progress = 0;
    for kill in 0..KILLS {
        let mut host = start(dir.path());
        // The client can use another number of frames each time.
        let copier = Copier {
            addr: addr.clone(),
            frames: [1, 4, 3][usize::try_from(kill % 3).unwrap()],
            ahead: 2,
        };
        let work = async {
            while let Err(e) = copier.run(STEPS).await {
                eprintln!("the client starts over: {e:#}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let lifetime = Duration::from_millis(150 + 61 * u64::from(kill));
        let _ = tokio::time::timeout(lifetime, work).await;
        if let Ok(Status::Running { committed, .. }) = status(&addr, TOKEN).await {
            let at = committed.unwrap().at;
            assert!(at >= progress, "{at} is before {progress}");
            progress = at;
        }
        host.kill().await.unwrap();
    }
    assert!(progress > 1, "nothing was committed between kills");
    eprintln!("committed {progress} of {STEPS} steps between kills");
    written.await;
    let _host = start(dir.path());
    wait_for(&addr, |status| matches!(status, Status::Running { .. })).await;
    let copier = Copier {
        addr: addr.clone(),
        frames: 4,
        ahead: 2,
    };
    copier.run(STEPS).await.unwrap();
    wait_for(
        &addr,
        |status| matches!(status, Status::Running { upper: Some(upper), .. } if *upper >= STEPS),
    )
    .await;

    let mut expected: Vec<_> = (2..STEPS)
        .flat_map(|step| (0..ROWS).map(move |i| (row(step, i), step, 1)))
        .collect();
    expected.sort();
    for (name, output) in outputs {
        // Nothing has compacted these, so the changes still have their times.
        let mut changes = shard::follow(&client, &output, 0, true).await.unwrap();
        let (mut history, mut reached) = (vec![], Some(0));
        while reached.is_some_and(|reached| reached < STEPS) {
            let (rows, upper) = changes.next().await.unwrap().unwrap();
            history.extend(rows);
            reached = upper;
        }
        differential_dataflow::consolidation::consolidate_updates(&mut history);
        assert!(history == expected, "{name} is wrong");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // spawns processes
async fn commits_complete_while_others_ask() {
    let Some((client, mut config, dir)) = setup().await else {
        return;
    };
    let (_writer, _outputs) = copied(&client, &mut config, dir.path()).await;
    let addr = dir.path().join("socket").display().to_string();
    let _host = start(dir.path());
    wait_for(&addr, |status| matches!(status, Status::Running { .. })).await;
    // The host refuses these, but only after they took their turn.
    let asking = (0..16).map(|_| {
        let addr = addr.clone();
        let task = mz_ore::task::spawn(|| "ask", async move {
            let lookup = [&[1, 4][..], b"none", &[0], &[1]].concat();
            loop {
                let asked = request(&addr, TOKEN, Method::POST, "/lookup", lookup.clone());
                let (code, error) = asked.await.unwrap();
                let error = String::from_utf8_lossy(&error).into_owned();
                assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY, "{error}");
                assert!(error.contains("keeps no output"), "{error}");
            }
        });
        task.abort_on_drop()
    });
    let _asking: Vec<_> = asking.collect();
    for at in 2..300 {
        let header = Header {
            at,
            wait: true,
            ..Header::default()
        };
        let commit = write_commit(&header, &[]).unwrap();
        let commit = request(&addr, TOKEN, Method::POST, "/events", commit);
        let commit = tokio::time::timeout(Duration::from_secs(10), commit).await;
        let (code, error) = commit.expect("the commit is stuck").unwrap();
        let error = String::from_utf8_lossy(&error);
        assert_eq!(code, StatusCode::OK, "{error}");
    }
}
