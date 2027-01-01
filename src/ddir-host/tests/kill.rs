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

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use http::{Method, StatusCode};
use mz_build_info::build_info;
use mz_ddir_client::wire::{write_byte_list, write_int};
use mz_ddir_client::{Collection, Event, Events, HostConfig, Output, Status, request, status};
use mz_ddir_host::shard;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::rpc::PubSubClientConnection;
use mz_persist_client::{PersistLocation, ShardId};
use mz_repr::{Datum, RelationDesc, Row, SqlScalarType};
use serde_json::{Value, json};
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
        let events = Events {
            at: 0,
            after: None,
            wait: true,
            hold: None,
            events: vec![event],
        };
        let body = events.to_binary().unwrap();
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
    let Ok(consensus) = std::env::var("MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL") else {
        eprintln!("skipping: MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL is not set");
        return;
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

    let mut config = HostConfig {
        blob_url: blob,
        consensus_url: consensus,
        token: TOKEN.into(),
        start: 1,
        inputs: BTreeMap::from([("limits".into(), limits)]),
        log: ShardId::new(),
        state: ShardId::new(),
        outputs: None,
        timestamp_oracle_url: None,
        persist_pubsub_url: None,
        tick: Duration::from_secs(1),
    };
    let write_config = |config: &HostConfig| {
        // The host may read at any time, so the change must be atomic.
        let path = dir.path().join("new");
        std::fs::write(&path, serde_json::to_vec(config).unwrap()).unwrap();
        std::fs::rename(&path, dir.path().join("u1")).unwrap();
    };
    write_config(&config);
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
    let status = wait_for(&addr, |status| *status != Status::NeedsProgram).await;
    let Status::NeedsOutputs(descs) = status else {
        panic!("unexpected status {status:?}");
    };
    let outputs: BTreeMap<_, _> = descs
        .into_iter()
        .map(|(name, Output { schema, desc })| {
            assert_eq!(schema, "claims_out");
            let shard = ShardId::new();
            (
                name,
                Collection {
                    shard,
                    desc,
                    txns: None,
                },
            )
        })
        .collect();
    let decisions = outputs["decisions"].clone();
    config.outputs = Some(outputs);
    write_config(&config);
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
