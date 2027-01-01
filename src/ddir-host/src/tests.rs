// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZero;
use std::sync::Arc;
use std::time::Duration;

use differential_dataflow::consolidation::consolidate_updates;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use mz_ddir_client::wire::{write_byte_list, write_events, write_int};
use mz_ddir_client::{Answer, Cut, Lookup, Query};
use mz_ddir_client::{Header, MAX_ID_BYTES};
use mz_ore::metrics::MetricsRegistry;
use mz_persist_client::Diagnostics;
use mz_persist_client::PersistLocation;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::critical::{CriticalReaderId, Opaque, SinceHandle};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{RelationDesc, SqlScalarType, Timestamp};
use mz_storage_types::StorageDiff;
use mz_storage_types::controller::TxnsCodecRow;
use mz_storage_types::sources::SourceData;
use mz_txn_wal::txns::TxnsHandle;

use super::*;
use crate::changes::Frames;
use crate::encoding::check_row;

const CLAIMS: &str = include_str!("../tests/testdata/claims.ddp");

/// The upsert recipe, whose writes are retained and count only at their own time.
const UPSERT: &str = r#"
    input limits : (List(int), int);
    input puts : (int, int);
    let put_now = puts
        - (puts | lift | delay((_, (_, (t))) -> ((t, 1) add)) | map((k, (v, _)) -> (k, v)));
    let written = put_now | min;
    let touched = written | map((k, _) -> (k, ()));
    var before : (int, int);
    let kept = before - (before | join(touched, (k, (v, ())) -> (k, v)));
    output table = kept + written;
    set before = table;
"#;

/// The bytes of a value in the spelling that DDIR's own feeds use. A float needs a point.
fn encoded(text: impl AsRef<str>) -> Bytes {
    fn item<'a>(text: &'a str, out: &mut Vec<u8>) -> &'a str {
        let items = |mut rest: &'a str| {
            let mut items = vec![];
            while !rest.starts_with(')') {
                let mut item_bytes = vec![];
                let start = rest;
                rest = item(rest, &mut item_bytes);
                items.push((&start[..start.len() - rest.len()], item_bytes));
                rest = rest.strip_prefix(',').unwrap_or(rest);
            }
            (items, &rest[1..])
        };
        if let Some(rest) = text.strip_prefix("tuple(") {
            let (fields, rest) = items(rest);
            if fields.is_empty() {
                out.push(0);
            }
            fields.iter().for_each(|(_, bytes)| out.extend(bytes));
            return rest;
        }
        if let Some(rest) = text.strip_prefix("list(") {
            let (elements, rest) = items(rest);
            let bytes = elements.iter().map(|(text, _)| text.parse::<u8>());
            if let Ok(bytes) = bytes.collect::<Result<Vec<_>, _>>() {
                write_byte_list(out, &bytes);
            } else {
                encoding::write_header(out, elements.len());
                elements.iter().for_each(|(_, bytes)| out.extend(bytes));
            }
            return rest;
        }
        if let Some(rest) = text.strip_prefix("inject(") {
            let (lane, rest) = rest.split_once(',').unwrap();
            write_uint(out, lane.parse().unwrap());
            return item(rest, out).strip_prefix(')').unwrap();
        }
        let end = text.find([',', ')']).unwrap_or(text.len());
        match text[..end].parse() {
            Ok(x) => write_int(out, x),
            Err(_) => out.extend(text[..end].parse::<f64>().unwrap().to_le_bytes()),
        }
        &text[end..]
    }
    let mut out = vec![];
    assert_eq!(item(text.as_ref(), &mut out), "");
    out.into()
}

/// The bytes of no value.
const INVALID: Bytes = Bytes::from_static(&[128]);

fn desc(columns: &[(&str, SqlScalarType, bool)]) -> RelationDesc {
    let mut desc = RelationDesc::builder();
    for (name, typ, nullable) in columns {
        desc = desc.with_column(*name, typ.clone().nullable(*nullable));
    }
    desc.finish()
}

fn collection(columns: &[(&str, SqlScalarType, bool)]) -> Collection {
    Collection {
        shard: ShardId::new(),
        desc: desc(columns),
        txns: None,
    }
}

async fn client() -> PersistClient {
    let config = PersistConfig::new_for_tests();
    let registry = mz_ore::metrics::MetricsRegistry::new();
    let cache = PersistClientCache::new(config, &registry, |_, _| {
        mz_persist_client::rpc::PubSubClientConnection::noop()
    });
    cache.open(PersistLocation::new_in_mem()).await.unwrap()
}

fn config(program: &str, collections: &[(&str, &Collection)]) -> Config {
    Config {
        program: program.into(),
        collections: collections
            .iter()
            .map(|(label, collection)| (label.to_string(), (*collection).clone()))
            .collect(),
        columns: BTreeMap::new(),
        events: BTreeMap::new(),
        outputs: BTreeMap::new(),
        lookups: BTreeSet::new(),
        queries: BTreeSet::new(),
        log: ShardId::new(),
        state: ShardId::new(),
        slack: 0,
        workers: NonZero::new(3).expect("not zero"),
        metrics: Metrics::register_into(&MetricsRegistry::new()),
        live: Live::default(),
        clock: Clock::Host,
        start: 0,
    }
}

async fn hold(
    client: &PersistClient,
    shard: ShardId,
    reader: &CriticalReaderId,
) -> SinceHandle<SourceData, (), Timestamp, StorageDiff> {
    let diagnostics = Diagnostics::for_tests();
    client
        .open_critical_since(shard, reader.clone(), Opaque::encode(&0u64), diagnostics)
        .await
        .unwrap()
}

/// Compacts everything that a restart may read as far as it permits.
async fn compact(client: &PersistClient, config: &Config, reader: &CriticalReaderId) {
    let state = shard::state(config.state);
    let mut uppers = vec![];
    for target in config.outputs.values().chain([&state]) {
        uppers.push(shard::appender(client, target).await.unwrap().upper());
    }
    let lookback = program::prepare(&config.program, None).unwrap().lookback;
    let since = meet(uppers).map_or(u64::MAX, |upper| upper.saturating_sub(1 + lookback));
    let sources = config.collections.values().map(|source| source.shard);
    for shard in sources.chain([config.log, config.state]) {
        let mut hold = hold(client, shard, reader).await;
        let opaque = hold.opaque().clone();
        let since = shard::to_antichain(Some(since));
        hold.compare_and_downgrade_since(&opaque, (&opaque, &since))
            .await
            .unwrap();
    }
}

/// Every change to a shard, given a hold that has kept it readable from time zero.
async fn history(client: &PersistClient, collection: &Collection) -> Vec<(String, u64, i64)> {
    let upper = shard::appender(client, collection).await.unwrap().upper();
    let mut subscribe = shard::reader(client, collection)
        .await
        .unwrap()
        .subscribe(shard::to_antichain(Some(0)))
        .await
        .unwrap();
    let mut updates = vec![];
    let mut reached = Some(0);
    while reached.is_some() && reached < upper {
        for event in subscribe.fetch_next().await {
            match event {
                ListenEvent::Progress(progress) => reached = from_antichain(&progress),
                ListenEvent::Updates(batch) => {
                    for ((data, ()), time, diff) in batch {
                        updates.push((row(data).unwrap().to_string(), u64::from(time), diff));
                    }
                }
            }
        }
    }
    consolidate_updates(&mut updates);
    updates.sort_by_key(|(row, time, diff)| (*time, *diff, row.clone()));
    updates
}

/// What a test program and its shards look like, for [`run`].
struct Scenario {
    program: &'static str,
    events: (&'static str, Retention),
    outputs: Vec<(&'static str, Collection)>,
}

fn claims() -> Scenario {
    use SqlScalarType::*;
    Scenario {
        program: CLAIMS,
        events: ("claims", Retention::Pulse),
        outputs: vec![
            (
                "decisions",
                collection(&[
                    ("account", String, false),
                    ("id", Int64, false),
                    ("amount", Int32, false),
                    ("accepted", Bool, false),
                ]),
            ),
            (
                "available",
                collection(&[("account", String, false), ("amount", Int64, false)]),
            ),
        ],
    }
}

fn upsert() -> Scenario {
    use SqlScalarType::*;
    Scenario {
        program: UPSERT,
        events: ("puts", Retention::Keep),
        outputs: vec![(
            "table",
            collection(&[("key", Int64, false), ("value", Int64, false)]),
        )],
    }
}

/// Feeds a fixed schedule of events and collection changes, crashing once in every round if asked
/// to, and returns the outputs' histories.
async fn run(scenario: &Scenario, crash: Option<Crash>) -> Vec<Vec<(String, u64, i64)>> {
    let client = client().await;
    let limits = collection(&[
        ("account", SqlScalarType::String, false),
        ("limit", SqlScalarType::Int64, false),
    ]);
    let mut config = config(scenario.program, &[("limits", &limits)]);
    let (label, retention) = scenario.events;
    config.events.insert(label.into(), retention);
    for (name, output) in &scenario.outputs {
        config.outputs.insert(name.to_string(), output.clone());
    }
    let observer = CriticalReaderId::new();
    for (_, output) in &scenario.outputs {
        // Dropping the handle leaves the hold in place.
        hold(&client, output.shard, &observer).await;
    }

    let limit =
        |account: &str, limit: i64| Row::pack_slice(&[Datum::String(account), Datum::Int64(limit)]);
    let mut writer = shard::appender(&client, &limits).await.unwrap();
    let initial = vec![(limit("ann", 10), 0, 1), (limit("bo", 5), 0, 1)];
    writer.append(initial, Some(10)).await.unwrap();

    let reader = CriticalReaderId::new();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    for round in 1..12u64 {
        let at = round * 10;
        let row = match label {
            "claims" => {
                // Rounds 8 and up repeat earlier claims, which must have no effect.
                let id = round % 7;
                let account = ["ann", "bo", "nobody"][usize::try_from(id % 3).unwrap()];
                let bytes: Vec<_> = account.bytes().map(|b| b.to_string()).collect();
                let key = format!("tuple(list({}),{id})", bytes.join(","));
                (key, id.to_string())
            }
            _ => ((round % 3).to_string(), round.to_string()),
        };
        let event = Event {
            at: None,
            input: label.into(),
            key: encoded(row.0),
            val: encoded(row.1),
            diff: 1,
        };

        host.crash = crash;
        let mut committed = host.commit(vec![event.clone()], at).await;
        let mut changes = vec![];
        if round == 6 {
            changes.push((limit("ann", 10), at + 5, -1));
            changes.push((limit("ann", 20), at + 5, 1));
        }
        writer.append(changes, Some(at + 10)).await.unwrap();
        if let Some(Crash::Behind(mask)) = crash {
            host.complete(committed.unwrap()).await.unwrap();
            if round % 4 == 3 {
                host.saved(mask).await.unwrap();
                drop(host);
                compact(&client, &config, &reader).await;
                host = Host::start(&client, config.clone()).await.unwrap();
            }
            continue;
        }
        if crash.is_some() {
            if let Ok(time) = committed {
                host.settle(time).await.expect_err("crash");
            }
            drop(host);
            compact(&client, &config, &reader).await;
            host = Host::start(&client, config.clone()).await.unwrap();
            // Only a client whose event has an id may retry when it cannot tell whether the event
            // is in the log.
            if label == "claims" || matches!(crash, Some(Crash::BeforeLog)) {
                if committed.is_err() {
                    committed = host.commit(vec![event], at).await;
                }
            }
        }
        host.settle(committed.unwrap_or(at)).await.unwrap();
        compact(&client, &config, &reader).await;
    }
    // Pass the last change to the collection, which is later than the last event.
    host.settle(119).await.unwrap();

    let mut histories = vec![];
    for (_, output) in &scenario.outputs {
        histories.push(history(&client, output).await);
    }
    histories
}

async fn check_crashes(scenario: fn() -> Scenario) {
    let expected = run(&scenario(), None).await;
    assert!(expected.iter().all(|history| !history.is_empty()));
    let scenario = scenario();
    let sinks = scenario.outputs.len() + 1;
    let mut crashes = vec![Crash::BeforeLog, Crash::AfterLog];
    crashes.extend((0..1 << sinks).map(Crash::Sinks));
    crashes.extend((0..1 << sinks).map(Crash::Behind));
    for crash in crashes {
        assert_eq!(run(&scenario, Some(crash)).await, expected, "{crash:?}");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn feedback_survives_crashes() {
    check_crashes(claims).await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn lift_and_delay_survive_crashes() {
    check_crashes(upsert).await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn claims_are_decided_once() {
    let scenario = claims();
    let histories = run(&scenario, None).await;
    let decisions: Vec<_> = histories[0]
        .iter()
        .map(|(row, time, diff)| (row.as_str(), *time, *diff))
        .collect();
    assert_eq!(
        decisions,
        [
            ("(\"bo\", 1, 1, true)", 10, 1),
            ("(\"nobody\", 2, 2, false)", 20, 1),
            ("(\"ann\", 3, 3, true)", 30, 1),
            ("(\"bo\", 4, 4, true)", 40, 1),
            ("(\"nobody\", 5, 5, false)", 50, 1),
            ("(\"ann\", 6, 6, true)", 60, 1),
            ("(\"ann\", 0, 0, true)", 70, 1),
        ]
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn joins_collections_with_nulls() {
    use SqlScalarType::*;
    let client = client().await;
    let people = collection(&[("id", Int32, false), ("name", String, true)]);
    let scores = collection(&[("id", Int16, false), ("score", Float64, false)]);
    let joined = collection(&[
        ("id", Int64, false),
        ("name", String, true),
        ("score", Float64, true),
    ]);
    let program = r#"
        enum Score = Missing | Found float;
        input people : (int, Option(List(int)));
        input scores : (int, float);
        let found = people | join(scores, (id, (name, score)) -> (id, (name, score inject Found)));
        let missing = people - (people | join(scores, (id, (name, _)) -> (id, name)));
        output joined = found + (missing | map((id, name) -> (id, (name, () inject Missing))));
    "#;
    let mut config = config(program, &[("people", &people), ("scores", &scores)]);
    config.outputs.insert("joined".into(), joined.clone());
    let person = |id, name| Row::pack_slice(&[Datum::Int32(id), name]);
    let score = |id, score: f64| Row::pack_slice(&[Datum::Int16(id), Datum::from(score)]);
    let mut people_writer = shard::appender(&client, &people).await.unwrap();
    let mut scores_writer = shard::appender(&client, &scores).await.unwrap();

    let rows = vec![
        (person(1, Datum::String("żaba")), 0, 1),
        (person(2, Datum::Null), 0, 1),
    ];
    people_writer.append(rows, Some(5)).await.unwrap();
    scores_writer
        .append(vec![(score(1, 0.5), 3, 1)], Some(5))
        .await
        .unwrap();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    host.settle(4).await.unwrap();
    drop(host);

    // Both inputs change while nothing runs, and one of them finishes.
    people_writer
        .append(vec![(person(2, Datum::Null), 7, -1)], None)
        .await
        .unwrap();
    scores_writer
        .append(
            vec![(score(1, 0.5), 8, -1), (score(1, -2.0), 8, 1)],
            Some(9),
        )
        .await
        .unwrap();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    host.settle(8).await.unwrap();
    let rows = shard::snapshot(&client, &joined, 8).await.unwrap();
    let mut rows: Vec<_> = rows.iter().map(|(row, d)| (row.to_string(), *d)).collect();
    differential_dataflow::consolidation::consolidate(&mut rows);
    assert_eq!(rows, [("(1, \"żaba\", -2)".to_string(), 1)]);

    scores_writer.append(vec![], None).await.unwrap();
    host.settle(u64::MAX).await.unwrap();
    assert_eq!(host.upper(), None);
    let restarted = Host::start(&client, config).await;
    assert!(matches!(restarted, Err(HostError::Finished)));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn second_host_fences_first() {
    let client = client().await;
    let program = "input x : (int, int); output y = x;";
    let mut config = config(program, &[]);
    config.events.insert("x".into(), Retention::Keep);
    let y = collection(&[
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int64, false),
    ]);
    config.outputs.insert("y".into(), y);
    let event = |key| Event {
        at: None,
        input: "x".into(),
        key,
        val: encoded("0"),
        diff: 1,
    };
    let mut first = Host::start(&client, config.clone()).await.unwrap();
    let mut second = Host::start(&client, config).await.unwrap();
    let invalid = second.commit(vec![event(INVALID)], 1).await;
    assert!(matches!(invalid, Err(HostError::InvalidEvent(_))));
    let time = second.commit(vec![event(encoded("1"))], 1).await.unwrap();
    let fenced = first.commit(vec![event(encoded("2"))], 1).await;
    assert!(matches!(fenced, Err(HostError::Fenced { .. })));
    second.settle(time).await.unwrap();
}

/// Programs that remember times in different ways. Each reads `x` and `y` and writes `out`.
const TIMED: &[(&str, &str)] = &[
    (
        "when rows arrived",
        "output out = x | lift | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add));",
    ),
    (
        "timers",
        "output out = x | lift
            | delay((_, (v, (t))) -> ((t, (v, 7) mul) add)) | map((k, (v, _)) -> (k, v));",
    ),
    (
        "timers that outlive their row",
        "let edge = x - (x | lift | delay((_, (_, (t))) -> ((t, 1) add)) | map((k, (v, _)) -> (k, v)));
         output out = edge | lift
            | delay((_, (v, (t))) -> ((t, (v, 25) mul) add)) | lift
            | map((k, ((v, (a)), (b))) -> (k, (a, (b, 1000) mul) add));",
    ),
    (
        "delayed rows among others",
        "let late = x | delay((_, v) -> ((v, 40) mul)) | map((k, v) -> (k, (v, 10) add));
         let all = late + y - (y | delay((_, v) -> ((v, 30) mul)));
         output out = all | map((k, v) -> (v, k)) | min;",
    ),
    (
        "delayed again",
        "let once = x | delay((_, v) -> ((v, 40) mul)) | map((k, v) -> (k, (v, 10) add));
         let twice = once + y | delay((_, v) -> ((v, 9) mul));
         output out = twice | map((k, v) -> (v, k)) | min;",
    ),
    (
        "changes as they happen",
        "let at = x | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add)));
         output out = now | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add)) | min;",
    ),
    (
        "changes to changes",
        "let a_at = x + y | lift;
         let a = a_at - (a_at | delay((_, (_, (t))) -> ((t, 1) add))) | map((k, (v, _)) -> (k, v));
         let b_at = a | min | lift;
         let b = b_at - (b_at | delay((_, (_, (t))) -> ((t, 1) add)));
         let c_at = b | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add)) | min | lift;
         let c = c_at - (c_at | delay((_, (_, (t))) -> ((t, 1) add)));
         output out = c | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add));",
    ),
    (
        "changes to what only they read",
        "let at = x | map((k, v) -> (v, k)) | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add)));
         output out = now | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add));",
    ),
    (
        "changes that never start a loop",
        "let at = x | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add)));
         let seed = now | filter((_, (_, (t))) -> (t, 1) gt) | map((k, (v, _)) -> (k, v))
            | join(now | filter((_, (_, (t))) -> (t, 1) le) | map((k, _) -> (k, ())), (k, (v, ())) -> (k, v));
         let r = loop {
            var reach : (int, int);
            let next = seed + reach;
            set reach = next;
         };
         output out = r::next + y;",
    ),
    (
        "feedback that remembers changes",
        "var seen : (int, int);
         let at = x | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add))) | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add));
         let next = seen + (now | min) | distinct;
         let new_at = next | lift;
         let new = new_at - (new_at | delay((_, (_, (t))) -> ((t, 1) add))) | map((k, (v, _)) -> (k, v));
         set seen = next;
         output out = next + (new | min);",
    ),
    (
        "changes in a region and a loop",
        "let r = region {
            var before : (int, int);
            let at = x + before | lift;
            let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add))) | map((k, (v, _)) -> (k, v));
            set before = now | min | map((k, v) -> (v, k));
         };
         let added = r::now | count | filter((_, n) -> (n, 0) gt) | map((row, _) -> row);
         let l = loop {
            var reach : (int, int);
            let next = added + (reach | join(y, (_, (a, to)) -> (to, a))) | min;
            set reach = next;
         };
         let at = l::next | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add)));
         output out = now | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add));",
    ),
    (
        "changes next to when rows arrived",
        "let at = x | lift;
         let now = at - (at | delay((_, (_, (t))) -> ((t, 1) add)));
         output out = now + at + (y | lift) | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add)) | min;",
    ),
    (
        "changes for a while",
        "let at = x | lift;
         let now = at - (at | delay((_, (v, (t))) -> ((t, (v, 9) mul) add)));
         output out = now + (y | lift) | map((k, (v, (t))) -> (k, ((v, 1000) mul, t) add)) | min;",
    ),
    (
        "one row to many times",
        "output out = x | join_function((k, v) ->
            (((k, v), (0), 1) enlist, ((k, (v, 100) add), ((v, 30) mul), -2) enlist) append);",
    ),
    (
        "timed input to a join and a reduction",
        "let at = x | lift | map((k, (_, (t))) -> (k, t));
         let latest = at | map((k, t) -> (k, t neg)) | min;
         output out = y | join(latest, (_, (v, t)) -> (v, t neg));",
    ),
    (
        "delta join",
        "let fwd = x | lift | half_join(y, 0);
         let rev = y | lift | half_join(x, 1, (k, ((b, a), t)) -> (k, ((a, b), t)));
         output out = fwd + rev | delay((_, (_, t)) -> t)
            | map((k, ((a, b), _)) -> (k, ((a, 100) mul, b) add));",
    ),
    (
        "join against the past",
        "output out = x | lift | half_join(y, 1, (k, ((a, b), (t))) -> (k, (((a, b) add, 1000) mul, t) add));",
    ),
    (
        "feedback in a region",
        "let r = region {
            var seen : (int, int);
            let known = seen | map((k, _) -> (k, ()));
            let fresh = x - (x | join(known, (k, (v, ())) -> (k, v))) | min;
            let next = seen + fresh;
            set seen = next;
         };
         output out = r::next;",
    ),
    (
        "feedback through lift",
        "var log : (int, int);
         let now = x | lift | map((_, (v, (t))) -> (t, v));
         let next = log + now | distinct;
         set log = next;
         output out = next;",
    ),
    (
        "feedback of rows that are not pairs",
        "var seen : (int, int, int);
         let next = seen + (x | lift | map((k, (v, (t))) -> (k, v, t))) | distinct;
         set seen = next;
         output out = next | map((k, v, t) -> (k, ((v, 1000) mul, t) add));",
    ),
    (
        "feedback with product diffs",
        "var sums : int;
         let next = sums + (x | map((k, v) -> (k, (v, 1))) | scale);
         set sums = next;
         output out = next | count | map((k, (a, b)) -> (k, ((a, 1000) mul, b) add));",
    ),
    (
        "lift of product diffs",
        "let sums = x | map((k, v) -> ((k, ()), (v, 1))) | scale | lift | map((k, (_, (t))) -> (k, t));
         output out = sums | count
            | map(((k, t), (a, b)) -> (k, (((a, 100) mul, b) add, (t, 10000) mul) add));",
    ),
    (
        "lift in a loop",
        "let r = loop {
            var reach : (int, int);
            let step = reach | join(x, (_, (from, to)) -> (to, from));
            let next = (x | map((k, _) -> (k, k))) + step | distinct;
            set reach = next;
            let timed = next | lift | map((to, (from, (t, n))) -> ((to, from), ((t, 100) mul, n) add));
            let first = timed | min;
         };
         output out = r::first | map(((to, from), at) -> (((to, 100) mul, from) add, at));",
    ),
    (
        "rounds of a reduction in a loop",
        "let r = loop {
            var reach : (int, int);
            let step = reach | join(x, (_, (from, to)) -> (to, from));
            let next = (x | map((k, _) -> (k, k))) + step | distinct;
            set reach = next;
            let timed = next | lift | map((to, (from, (t, n))) -> (to, (n neg, t, from)));
            let last = timed | min | lift | map((to, ((a, t, from), (u, n))) -> (to, (((a, 100) mul, n) add, u)));
         };
         output out = r::last | map((to, (a, u)) -> (to, (a, (u, 10000) mul) add));",
    ),
    (
        "delay in a loop",
        "let r = loop {
            var reach : (int, int);
            let held = x | delay((k, _) -> (0, k));
            let later = y | delay((k, v) -> ((v, 20) mul, k));
            let step = reach | join(x, (_, (from, to)) -> (to, from));
            let next = held + later + step | distinct;
            set reach = next;
         };
         output out = r::next;",
    ),
    (
        "timed rows into and out of a loop",
        "let at = x | lift | map((k, (v, (t))) -> (k, (v, (t, 3) rem) add));
         let r = loop {
            var reach : (int, int);
            let next = at + (reach | join(y, (_, (a, to)) -> (to, a))) | min;
            set reach = next;
            let raw = next | lift | map((k, (a, (t, n))) -> (k, (((a, 100) mul, n) add, (t, 10000) mul) add));
         };
         output out = r::raw;",
    ),
];

/// Runs a [`TIMED`] program on a pseudorandom schedule and returns the history of `out` and the
/// number of rows it needed to restart. The program restarts after every round if asked to.
async fn run_timed(program: &str, restart: bool) -> (Vec<(String, u64, i64)>, usize) {
    let client = client().await;
    let program = format!("input x : (int, int); input y : (int, int); {program}");
    let mut config = config(&program, &[]);
    let pulses = program::prepare(&config.program, None).unwrap().lookback > 0;
    for input in ["x", "y"] {
        config.events.insert(input.into(), Retention::Keep);
    }
    let out = collection(&[
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int64, false),
    ]);
    config.outputs.insert("out".into(), out.clone());
    // Dropping the handle leaves the hold in place.
    hold(&client, out.shard, &CriticalReaderId::new()).await;
    let reader = CriticalReaderId::new();

    let mut host = Host::start(&client, config.clone()).await.unwrap();
    let mut random = 7u64;
    let mut next = |n: u64| {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (random >> 33) % n
    };
    let mut present: Vec<Event> = vec![];
    for round in 1..=30u64 {
        let mut events = vec![];
        for _ in 0..=next(2) {
            if present.len() > 6 || (!present.is_empty() && next(3) == 0) {
                let index = usize::try_from(next(u64::try_from(present.len()).unwrap())).unwrap();
                let mut event = present.remove(index);
                event.diff = -1;
                events.push(event);
            } else {
                let event = Event {
                    at: None,
                    input: ["x", "y"][usize::try_from(next(2)).unwrap()].into(),
                    key: encoded(next(4).to_string()),
                    val: encoded((1 + next(4)).to_string()),
                    diff: 1,
                };
                present.push(event.clone());
                events.push(event);
            }
        }
        // A restart is only hard for pulses if something changed just before.
        let time = match pulses {
            true => round / 3 * 5 + round % 3,
            false => round * 5,
        };
        let time = host.commit(events, time).await.unwrap();
        host.settle(time).await.unwrap();
        if restart {
            drop(host);
            compact(&client, &config, &reader).await;
            host = Host::start(&client, config.clone()).await.unwrap();
        }
    }
    host.advance(400).await.unwrap();
    host.settle(399).await.unwrap();
    let state = shard::state(config.state);
    let mut rows = shard::snapshot(&client, &state, 399).await.unwrap();
    differential_dataflow::consolidation::consolidate(&mut rows);
    // One row has the origin.
    (history(&client, &out).await, rows.len() - 1)
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn timed_programs_survive_restarts() {
    let checks = TIMED.iter().map(|(name, program)| {
        mz_ore::task::spawn(|| *name, async move {
            let (expected, _) = run_timed(program, false).await;
            assert!(expected.len() >= 4, "{name}: {expected:?}");
            let (found, _) = run_timed(program, true).await;
            (expected != found).then(|| format!("{name}: {expected:?}, but restarted: {found:?}"))
        })
    });
    let failed: Vec<_> = join_all(checks).await.into_iter().flatten().collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[mz_ore::test]
fn only_feedback_is_saved() {
    let program = |name| {
        let (_, program) = TIMED.iter().find(|(n, _)| *n == name).unwrap();
        let program = format!("input x : (int, int); input y : (int, int); {program}");
        let prepared = program::prepare(&program, None).unwrap();
        let other = prepared.saved.iter().filter(|saved| !saved.momentary);
        (prepared.lookback, other.count())
    };
    assert_eq!(program("delayed again"), (0, 0));
    assert_eq!(program("delay in a loop"), (0, 0));
    assert_eq!(program("changes as they happen"), (1, 0));
    assert_eq!(program("changes to changes"), (3, 0));
    assert_eq!(program("feedback that remembers changes"), (2, 0));
    assert_eq!(program("changes in a region and a loop"), (2, 0));
}

/// The replay makes up changes that the program never had, and they need not fit the columns.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn a_replay_is_not_seen() {
    let client = client().await;
    let program = "input x : (int, int);
        let one_at = x | lift;
        let one = one_at - (one_at | delay((_, (_, (t))) -> ((t, 1) add))) | map((k, (v, _)) -> (k, v));
        let two_at = x - one | lift;
        let two = two_at - (two_at | delay((_, (_, (t))) -> ((t, 1) add)));
        output out = two | map((k, (_, (t))) -> (k, t));";
    let input = collection(&[
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int64, false),
    ]);
    let mut config = config(program, &[("x", &input)]);
    let out = collection(&[
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int16, false),
    ]);
    config.outputs.insert("out".into(), out.clone());
    config.lookups.insert("out".into());
    let mut writer = shard::appender(&client, &input).await.unwrap();
    let row = Row::pack_slice(&[Datum::Int64(1), Datum::Int64(2)]);
    writer
        .append(vec![(row, 1, 1)], Some(40_001))
        .await
        .unwrap();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    host.settle(40_000).await.unwrap();
    drop(host);

    let host = Host::start(&client, config).await.unwrap();
    let lookup = Lookup {
        output: "out".into(),
        key: encoded("1"),
        at: 40_000,
    };
    assert!(host.lookup(&[lookup]).unwrap()[0].is_empty());
}

/// The state holds what is still to come, and not what has been.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn state_does_not_grow_with_history() {
    let edges = "output out = x
        - (x | lift | delay((_, (_, (t))) -> ((t, 1) add)) | map((k, (v, _)) -> (k, v)));";
    let (_, rows) = run_timed(edges, true).await;
    // At most the rows of `x` that are present.
    assert!(rows <= 8, "{rows}");

    let delayed = "let late = x | delay((_, v) -> ((v, 4) mul)) | map((k, v) -> (k, (v, 10) add));
         output out = late + y | min;";
    let (_, rows) = run_timed(delayed, true).await;
    assert_eq!(rows, 0);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn program_is_installed_once() {
    let client = client().await;
    let log = ShardId::new();
    assert_eq!(installed(&client, log).await.unwrap(), None);
    install(&client, log, 7, "first".into()).await.unwrap();
    install(&client, log, 7, "second".into()).await.unwrap_err();
    assert_eq!(installed(&client, log).await.unwrap().unwrap(), "first");

    // Events follow the manifest and leave it in place.
    let mut config = config("input x : (int, int); output y = x;", &[]);
    config.log = log;
    config.start = 7;
    config.events.insert("x".into(), Retention::Keep);
    let y = collection(&[
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int64, false),
    ]);
    config.outputs.insert("y".into(), y.clone());
    let event = Event {
        at: None,
        input: "x".into(),
        key: encoded("1"),
        val: encoded("2"),
        diff: 1,
    };
    for _ in 0..2 {
        let mut host = Host::start(&client, config.clone()).await.unwrap();
        let time = host.commit(vec![event.clone()], 0).await.unwrap();
        assert!(time > 7);
        host.settle(time).await.unwrap();
        compact(&client, &config, &CriticalReaderId::new()).await;
        let rows = shard::snapshot(&client, &y, time).await.unwrap();
        assert!(rows.iter().map(|(_, diff)| diff).sum::<i64>() > 0);
    }
    assert_eq!(installed(&client, log).await.unwrap().unwrap(), "first");
}

#[mz_ore::test]
fn syntax_errors_are_errors() {
    program::prepare("input x (int", None).unwrap_err();
}

/// A claims host with its changes stream, after claims at some times.
async fn followed() -> (Host, changes::Reader, impl Sized) {
    let client = client().await;
    let mut config = config(CLAIMS, &[]);
    config.events = BTreeMap::from([
        ("claims".into(), Retention::Pulse),
        ("limits".into(), Retention::Keep),
    ]);
    config.outputs = BTreeMap::from([
        (
            "decisions".into(),
            collection(&[
                ("account", SqlScalarType::String, false),
                ("id", SqlScalarType::Int64, false),
                ("amount", SqlScalarType::Int64, false),
                ("accepted", SqlScalarType::Bool, false),
            ]),
        ),
        (
            "available".into(),
            collection(&[
                ("account", SqlScalarType::String, false),
                ("amount", SqlScalarType::Int64, false),
            ]),
        ),
    ]);
    config.lookups = BTreeSet::from(["available".into()]);
    let manifest = Manifest {
        program: config.program.clone(),
        events: config.events.clone(),
        ..Default::default()
    };
    // Materialize decides how much history stays, and here this does.
    let mut history = vec![];
    for output in config.outputs.values() {
        history.push(shard::reader(&client, output).await.unwrap());
    }
    let outputs = config.outputs.clone();
    let outputs = changes::Reader::new(
        client.clone(),
        &manifest,
        BTreeMap::new(),
        outputs,
        config.log,
        config.live.clone(),
    )
    .unwrap();
    let mut host = Host::start(&client, config).await.unwrap();
    for (input, key, val, at) in [
        ("limits", "list(97)", "10", 1),
        ("claims", "tuple(list(97),1)", "4", 5),
        ("claims", "tuple(list(97),2)", "3", 9),
    ] {
        let event = Event {
            at: None,
            input: input.into(),
            key: encoded(key),
            val: encoded(val),
            diff: 1,
        };
        assert_eq!(host.commit(vec![event], at).await.unwrap(), at);
        host.settle(at).await.unwrap();
    }
    // Completes the time at which the last claim's amount is taken off.
    host.commit(vec![], 10).await.unwrap();
    host.settle(10).await.unwrap();
    (host, outputs, history)
}

type Cuts = BoxStream<'static, Result<Cut, HostError>>;

/// A stream with one frame.
fn cuts(messages: BoxStream<'static, Result<changes::Messages, HostError>>) -> Cuts {
    let cut = |messages: changes::Messages| {
        let message = messages.into_iter().exactly_one().unwrap();
        Cut::from_binary(&message.slice(4..)).unwrap()
    };
    messages.map_ok(cut).boxed()
}

async fn follow(
    reader: &changes::Reader,
    side: changes::Side,
    names: &[&str],
    from: Option<u64>,
) -> Result<Cuts, HostError> {
    let names: Vec<_> = names.iter().map(|name| name.to_string()).collect();
    let messages = reader.follow(side, &names, from, Frames::default());
    Ok(cuts(messages.await?))
}

/// The changes to `available` that `cuts` completes before `until`.
async fn available(outputs: &changes::Reader, from: Option<u64>) -> Vec<(u64, Bytes, i64)> {
    let names = ["decisions", "available"];
    let cuts = follow(outputs, changes::Side::Outputs, &names, from);
    let mut cuts = cuts.await.unwrap();
    let mut changes = vec![];
    let mut seen = Some(0);
    while seen < Some(11) {
        let cut = cuts.next().await.unwrap().unwrap();
        for change in cut.changes.values().flatten() {
            assert!(Some(change.time) >= seen, "a cut before {seen:?} was final");
            assert!(Some(change.time) < cut.upper);
        }
        seen = cut.upper;
        let available = cut.changes.get("available").into_iter().flatten();
        changes.extend(available.map(|c| (c.time, c.val.clone(), c.diff)));
    }
    changes
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn changes_start_from_contents_or_a_time() {
    let (_host, outputs, _history) = followed().await;
    let owned = |changes: &[(u64, &str, i64)]| -> Vec<_> {
        let changes = changes.iter();
        changes.map(|(t, v, d)| (*t, encoded(v), *d)).collect()
    };
    // A claim's amount is taken off at the time after it.
    let last = [(10, "3", 1), (10, "6", -1)];
    assert_eq!(available(&outputs, None).await, owned(&[(10, "3", 1)]));
    assert_eq!(available(&outputs, Some(10)).await, owned(&last));
    let middle = [(6, "6", 1), (6, "10", -1)];
    assert_eq!(
        available(&outputs, Some(2)).await,
        owned(&[&middle[..], &last[..]].concat())
    );
    let first = [(1, "10", 1)];
    assert_eq!(
        available(&outputs, Some(0)).await,
        owned(&[&first[..], &middle[..], &last[..]].concat())
    );
    let unknown = follow(&outputs, changes::Side::Outputs, &["nothing"], None).await;
    assert!(matches!(unknown, Err(HostError::InvalidRead(_))));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn changes_do_not_wait_until_they_are_durable() {
    let (mut host, outputs, _history) = followed().await;
    let names = ["decisions", "available"];
    let follow = || follow(&outputs, changes::Side::Outputs, &names, Some(11));
    let (mut prompt, mut slow) = (follow().await.unwrap(), follow().await.unwrap());
    let claim = |id: u64| Event {
        at: None,
        input: "claims".into(),
        key: encoded(format!("tuple(list(97),{id})")),
        val: encoded("0"),
        diff: 1,
    };
    // More steps than a slow follower can catch up with from memory.
    for id in 11..=200 {
        host.commit(vec![claim(id)], id).await.unwrap();
        host.complete(id).await.unwrap();
        let cut = prompt.next().await.unwrap().unwrap();
        assert_eq!(
            (cut.upper, cut.changes["decisions"].len()),
            (Some(id + 1), 1)
        );
    }
    let mut decided = vec![];
    let mut seen = Some(0);
    while seen < Some(201) {
        let (cut, ()) = futures::join!(slow.next(), async { host.settle(200).await.unwrap() });
        let cut = cut.unwrap().unwrap();
        assert!(cut.upper > seen);
        seen = cut.upper;
        decided.extend(
            cut.changes
                .into_values()
                .flatten()
                .map(|c| (c.time, c.diff)),
        );
    }
    assert_eq!(decided, (11..=200).map(|id| (id, 1)).collect::<Vec<_>>());

    host.crash = Some(Crash::Behind(0));
    host.commit(vec![claim(201)], 201).await.unwrap();
    host.complete(201).await.unwrap();
    let cut = prompt.next().await.unwrap().unwrap();
    assert_eq!(cut.changes["decisions"][0].time, 201);
    assert_eq!(host.upper(), Some(201), "this became durable");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn lookups_read_held_times() {
    let (mut host, _outputs, _history) = followed().await;
    let find = async |host: &Host, output: &str, key: Bytes, at| {
        let output = output.into();
        let found = host.lookup(&[Lookup { output, key, at }])?;
        Ok::<_, HostError>(
            found
                .into_iter()
                .flatten()
                .map(|f| (f.val, f.diff))
                .collect::<Vec<_>>(),
        )
    };
    let one = |val: &str| vec![(encoded(val), 1)];
    for (at, val) in [(1, "10"), (5, "10"), (6, "6"), (9, "6"), (10, "3")] {
        let found = find(&host, "available", encoded("list(97)"), at)
            .await
            .unwrap();
        assert_eq!(found, one(val), "at {at}");
    }
    assert_eq!(
        find(&host, "available", encoded("list(98)"), 9)
            .await
            .unwrap(),
        []
    );
    let lookups = [("list(97)", 9), ("list(98)", 9), ("list(97)", 1)].map(|(key, at)| Lookup {
        output: "available".into(),
        key: encoded(key),
        at,
    });
    let found = host.lookup(&lookups).unwrap();
    let vals = found.iter().map(|rows| rows.iter().map(|f| f.val.clone()));
    let vals: Vec<Vec<_>> = vals.map(Iterator::collect).collect();
    assert_eq!(vals, [vec![encoded("6")], vec![], vec![encoded("10")]]);
    let early = find(&host, "available", encoded("list(97)"), 11).await;
    assert!(matches!(early, Err(HostError::TooNew)), "{early:?}");
    for (output, key) in [
        ("decisions", encoded("tuple(list(97),1)")),
        ("available", INVALID),
    ] {
        let invalid = find(&host, output, key, 9).await;
        assert!(
            matches!(invalid, Err(HostError::InvalidRead(_))),
            "{invalid:?}"
        );
    }

    host.trim(6);
    // Going back is not an error, and changes nothing.
    host.trim(3);
    let late = find(&host, "available", encoded("list(97)"), 5).await;
    assert!(matches!(late, Err(HostError::TooOld(6))), "{late:?}");
    let found = find(&host, "available", encoded("list(97)"), 6)
        .await
        .unwrap();
    assert_eq!(found, one("6"));
}

fn small_claim(id: u64, at: Option<u64>) -> Event {
    Event {
        at,
        input: "claims".into(),
        key: encoded(format!("tuple(list(97),{id})")),
        val: encoded("1"),
        diff: 1,
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn requests_do_not_wait_for_a_step() {
    let (mut host, _outputs, _history) = followed().await;
    host.commit(vec![small_claim(3, None)], 20).await.unwrap();
    assert!(host.step().await.unwrap());
    // The host only learns of the results in `changed`, so for it the step still runs.
    for (id, at) in [(4, 21), (5, 22)] {
        let time = host.commit(vec![small_claim(id, None)], at).await.unwrap();
        assert_eq!(time, at);
        assert!(!host.step().await.unwrap(), "two steps at once");
    }
    let find = |at| Lookup {
        output: "available".into(),
        key: encoded("list(97)"),
        at,
    };
    assert_eq!(host.lookup(&[find(10)]).unwrap()[0][0].val, encoded("3"));
    let early = host.lookup(&[find(20)]);
    assert!(matches!(early, Err(HostError::TooNew)), "{early:?}");
    host.complete(20).await.unwrap();
    assert!(host.running.is_some(), "the later commits share a step");
    host.commit(vec![], 23).await.unwrap();
    host.settle(23).await.unwrap();
    // Nothing left is no row.
    for (at, left) in [
        (20, vec!["3"]),
        (21, vec!["2"]),
        (22, vec!["1"]),
        (23, vec![]),
    ] {
        let found = host.lookup(&[find(at)]).unwrap();
        let vals: Vec<_> = found[0].iter().map(|found| found.val.clone()).collect();
        let left: Vec<_> = left.into_iter().map(encoded).collect();
        assert_eq!(vals, left, "at {at}");
    }
}

/// The histories of both outputs after these commits, with a crash before the commit of this index,
/// while a step runs.
async fn decided(
    commits: Vec<(u64, Vec<Event>)>,
    crash: Option<usize>,
) -> Vec<Vec<(String, u64, i64)>> {
    let client = client().await;
    let scenario = claims();
    let mut config = config(scenario.program, &[]);
    config.events = BTreeMap::from([
        ("claims".into(), Retention::Pulse),
        ("limits".into(), Retention::Keep),
    ]);
    let outputs = scenario.outputs.into_iter();
    config.outputs = outputs.map(|(name, c)| (name.into(), c)).collect();
    let reader = CriticalReaderId::new();
    let mut holds = vec![];
    for output in config.outputs.values() {
        holds.push(hold(&client, output.shard, &reader).await);
    }
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    let last = commits.last().unwrap().0;
    for (i, (at, events)) in commits.into_iter().enumerate() {
        if crash == Some(i) {
            assert!(host.running.is_some());
            drop(host);
            host = Host::start(&client, config.clone()).await.unwrap();
        }
        assert_eq!(host.commit(events, at).await.unwrap(), at);
        host.step().await.unwrap();
    }
    host.settle(last).await.unwrap();
    let mut histories = vec![];
    for output in config.outputs.values() {
        histories.push(history(&client, output).await);
    }
    histories
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn a_commit_can_have_events_at_earlier_times() {
    let limit = |at| Event {
        at,
        input: "limits".into(),
        key: encoded("list(97)"),
        val: encoded("3"),
        diff: 1,
    };
    let apart = decided(
        vec![
            (1, vec![limit(None)]),
            (5, vec![small_claim(1, None)]),
            (6, vec![small_claim(2, None), small_claim(3, None)]),
            (9, vec![small_claim(4, None)]),
            (10, vec![]),
        ],
        None,
    )
    .await;
    assert!(apart.iter().all(|history| history.len() > 3), "{apart:?}");
    let together = || {
        vec![
            (1, vec![limit(None)]),
            (
                6,
                vec![
                    small_claim(2, None),
                    small_claim(1, Some(5)),
                    small_claim(3, Some(6)),
                ],
            ),
            (9, vec![small_claim(4, None)]),
            (10, vec![]),
        ]
    };
    assert_eq!(decided(together(), None).await, apart);
    for crash in 1..4 {
        assert_eq!(decided(together(), Some(crash)).await, apart, "{crash}");
    }

    let (mut host, _outputs, _history) = followed().await;
    let late = host.commit(vec![small_claim(3, Some(21))], 20).await;
    assert!(matches!(late, Err(HostError::InvalidEvent(_))), "{late:?}");
    assert_eq!(host.committed().unwrap(), 10, "nothing was committed");
    // Its own time is taken, so it gets the first one that is not.
    host.commit(vec![small_claim(3, Some(4))], 20)
        .await
        .unwrap();
    host.settle(20).await.unwrap();
    let find = |at| Lookup {
        output: "available".into(),
        key: encoded("list(97)"),
        at,
    };
    let found = host.lookup(&[find(11), find(12)]).unwrap();
    assert_eq!(found[0][0].val, encoded("3"));
    assert_eq!(found[1][0].val, encoded("2"));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn events_can_have_consecutive_times() {
    let (mut host, outputs, _history) = followed().await;
    let claim = |id: u64| Event {
        at: None,
        input: "claims".into(),
        key: encoded(format!("tuple(list(97),{id})")),
        val: encoded("1"),
        diff: 1,
    };
    for (id, at) in [(3, 20), (4, 21)] {
        assert_eq!(host.commit(vec![claim(id)], at).await.unwrap(), at);
    }
    host.settle(22).await.unwrap_err();
    assert_eq!(host.committed().unwrap(), 21);
    host.commit(vec![], 22).await.unwrap();
    assert_eq!(host.committed().unwrap(), 22);
    host.settle(22).await.unwrap();
    let lookup = Lookup {
        output: "available".into(),
        key: encoded("list(97)"),
        at: 22,
    };
    let found = host.lookup(&[lookup]);
    // Every claim counted once, so every pulse ended.
    assert_eq!(found.unwrap()[0][0].val, encoded("1"));
    let kept = outputs.kept().await.unwrap();
    assert_eq!(kept.at, 22);
    let inputs: Vec<_> = kept.events.iter().map(|e| (&*e.input, e.diff)).collect();
    assert_eq!(inputs, [("limits", 1)]);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn client_responds_at_the_time_of_a_change() {
    let client = client().await;
    let limits = collection(&[
        ("account", SqlScalarType::String, false),
        ("limit", SqlScalarType::Int64, false),
    ]);
    let Scenario {
        program, outputs, ..
    } = claims();
    let mut config = config(program, &[("limits", &limits)]);
    config.clock = Clock::Events;
    config.events = BTreeMap::from([("claims".into(), Retention::Pulse)]);
    config.outputs = outputs
        .into_iter()
        .map(|(name, output)| (name.to_string(), output))
        .collect();
    let manifest = Manifest {
        program: program.into(),
        events: config.events.clone(),
        clock: Clock::Events,
        ..Default::default()
    };
    let reader = changes::Reader::new(
        client.clone(),
        &manifest,
        config.collections.clone(),
        config.outputs.clone(),
        config.log,
        config.live.clone(),
    )
    .unwrap();
    let decisions = config.outputs["decisions"].clone();
    let _history = shard::reader(&client, &decisions).await.unwrap();

    let mut writer = shard::appender(&client, &limits).await.unwrap();
    let limit = |n| Row::pack_slice(&[Datum::String("a"), Datum::Int64(n)]);
    writer.append(vec![], Some(5)).await.unwrap();
    let mut host = Host::start(&client, config).await.unwrap();
    let cuts = follow(&reader, changes::Side::Inputs, &["limits"], None);
    let mut cuts = cuts.await.unwrap();
    // The change that lets the claim through is at 7, and nothing says so but the stream.
    let updates = vec![(limit(10), 7, 1)];
    writer.append(updates, Some(20)).await.unwrap();
    let time = loop {
        let cut = cuts.next().await.unwrap().unwrap();
        if let Some(changes) = cut.changes.get("limits") {
            assert_eq!(cut.upper, Some(20));
            assert_eq!(changes[0].key, encoded("list(97)"));
            break changes[0].time;
        }
    };
    while host.collections["limits"] != Some(20) {
        host.changed().await.unwrap();
        host.step().await.unwrap();
    }
    assert!(host.upper() <= Some(1), "time passed without the client");

    let claim = Event {
        at: None,
        input: "claims".into(),
        key: encoded("tuple(list(97),1)"),
        val: encoded("4"),
        diff: 1,
    };
    assert_eq!(host.commit(vec![claim], time).await.unwrap(), time);
    host.settle(time).await.unwrap();
    assert_eq!(host.upper(), Some(time + 1));
    let decided = history(&client, &decisions).await;
    let accepted = Row::pack_slice(&[
        Datum::String("a"),
        Datum::Int64(1),
        Datum::Int32(4),
        Datum::True,
    ]);
    assert_eq!(decided, [(accepted.to_string(), 7, 1)]);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn tables_are_read_through_their_transactions() {
    use SqlScalarType::{Date, Int64, String};
    let client = client().await;
    let mut limits = collection(&[
        ("account", String, false),
        ("limit", Int64, false),
        ("at", Date, true),
    ]);
    let txns_id = ShardId::new();
    limits.txns = Some(txns_id);
    let mut txns = TxnsHandle::<_, _, _, _, TxnsCodecRow>::open(
        Timestamp::MIN,
        client.clone(),
        mz_txn_wal::all_dyncfgs(client.dyncfgs().clone()),
        Arc::new(mz_txn_wal::metrics::Metrics::new(
            &mz_ore::metrics::MetricsRegistry::new(),
        )),
        txns_id,
        Opaque::encode(&0u64),
    )
    .await;
    let writer = client
        .open_writer::<SourceData, (), Timestamp, StorageDiff>(
            limits.shard,
            Arc::new(limits.desc.clone()),
            Arc::new(UnitSchema),
            Diagnostics::for_tests(),
        )
        .await
        .unwrap();
    txns.register(Timestamp::new(1), [writer]).await.unwrap();

    let seen = collection(&[("account", String, false), ("row", String, false)]);
    let program = "input limits : (List(int), List(int)); output seen = limits;";
    let mut config = config(program, &[("limits", &limits)]);
    config.start = 1;
    let columns = [("account", "text"), ("*", "json")];
    let columns = columns.map(|(name, typ)| (name.to_string(), typ.to_string()));
    config.columns.insert("limits".into(), columns.into());
    config.outputs.insert("seen".into(), seen.clone());
    hold(&client, seen.shard, &CriticalReaderId::new()).await;

    let reader = CriticalReaderId::new();
    for round in 1..5u64 {
        let at = round * 10;
        let mut host = Host::start(&client, config.clone()).await.unwrap();
        let mut txn = txns.begin();
        let limit = Datum::Int64(round.try_into().unwrap());
        let row = Row::pack_slice(&[Datum::String("ann"), limit, Datum::Null]);
        txn.write(&limits.shard, SourceData(Ok(row)), (), 1).await;
        let apply = txn.commit_at(&mut txns, Timestamp::new(at)).await.unwrap();
        // The next transaction writes nothing to this table, and time passes for it all the same.
        let mut empty = txns.begin();
        let _ = empty.commit_at(&mut txns, Timestamp::new(at + 5)).await;
        // The table's own shard gets the row only now, and the host has to wait for that.
        let late = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            apply.apply(&mut txns).await
        };
        let (settled, tidy) = futures::join!(host.settle(at + 4), late);
        settled.unwrap();
        drop(host);
        compact(&client, &config, &reader).await;
        // The next host starts from a time that the transactions no longer know about.
        let later = Timestamp::new(at + 8);
        let mut cleanup = txns.begin();
        cleanup.tidy(tidy);
        cleanup.commit_at(&mut txns, later).await.unwrap();
        txns.compact_to(later).await;
    }
    let rows = history(&client, &seen).await;
    let expected = (1..5u64).map(|round| {
        let json = format!(r#"{{\"account\":\"ann\",\"at\":null,\"limit\":{round}}}"#);
        (format!(r#"("ann", "{json}")"#), round * 10, 1)
    });
    assert_eq!(rows, expected.collect::<Vec<_>>());
}

const PLACES: &str =
    "input places : (int, List(int)); output by_name = places | map((id, name) -> (name, id));";

/// A host whose collection has id 1 as `a` from time 0 and as `b` from time 5, through time 9.
async fn places() -> (PersistClient, Config, Host) {
    let client = client().await;
    let places = collection(&[
        ("id", SqlScalarType::Int64, false),
        ("name", SqlScalarType::String, false),
    ]);
    let mut config = config(PLACES, &[("places", &places)]);
    config.queries.insert("by_name".into());
    let place = |name| Row::pack_slice(&[Datum::Int64(1), Datum::String(name)]);
    let mut writer = shard::appender(&client, &places).await.unwrap();
    let updates = vec![(place("a"), 0, 1), (place("a"), 5, -1), (place("b"), 5, 1)];
    writer.append(updates, Some(10)).await.unwrap();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    host.settle(9).await.unwrap();
    (client, config, host)
}

/// Finds the ids with a name.
fn named(name: &str, at: Option<u64>) -> Query {
    let program = "input index : (List(int), int); input wanted : (List(int), ());
        output found = wanted | join(index, (_, (_, id)) -> (id, ()));";
    let mut key = vec![];
    write_byte_list(&mut key, name.as_bytes());
    Query {
        program: program.into(),
        inputs: BTreeMap::from([("index".into(), "by_name".into())]),
        params: BTreeMap::from([("wanted".into(), vec![(key.into(), encoded("tuple()"))])]),
        at,
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn queries_read_held_times() {
    let (client, config, mut host) = places().await;
    let ask = async |host: &Host, name, at| {
        let answer = host.asker().query(named(name, at)).await?;
        Ok::<_, HostError>((answer.at, answer.outputs["found"].len()))
    };
    assert_eq!(ask(&host, "a", Some(4)).await.unwrap(), (4, 1));
    assert_eq!(ask(&host, "a", Some(5)).await.unwrap(), (5, 0));
    assert_eq!(ask(&host, "b", None).await.unwrap(), (9, 1));
    let early = ask(&host, "a", Some(10)).await;
    assert!(matches!(early, Err(HostError::TooNew)), "{early:?}");
    host.trim(6);
    let late = ask(&host, "a", Some(5)).await;
    assert!(matches!(late, Err(HostError::TooOld(6))), "{late:?}");
    assert_eq!(ask(&host, "b", Some(6)).await.unwrap(), (6, 1));

    // The index is computed again from the inputs.
    drop(host);
    let mut host = Host::start(&client, config).await.unwrap();
    host.settle(9).await.unwrap();
    assert_eq!(ask(&host, "b", None).await.unwrap(), (9, 1));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn bad_queries_leave_the_good_ones_alone() {
    let (_client, _config, host) = places().await;
    let with = |change: fn(&mut Query)| {
        let mut query = named("b", None);
        change(&mut query);
        query
    };
    let bad = [
        with(|q| q.program = "output (".into()),
        with(|q| q.program = q.program.replace("(List(int), int)", "(int, int)")),
        with(|q| q.program = "output x = nothing;".into()),
        with(|q| {
            q.program
                .insert_str(0, "l: loop { var x : ((), ()); set x = x; } ")
        }),
        with(|q| drop(q.inputs.insert("index".into(), "nope".into()))),
        with(|q| q.inputs.clear()),
        with(|q| drop(q.params.insert("nope".into(), vec![]))),
        with(|q| q.params.get_mut("wanted").unwrap()[0].0 = INVALID),
    ];
    // These run together.
    let asked = bad.into_iter().enumerate().map(|(i, bad)| {
        let (bad, good) = (
            host.asker().query(bad),
            host.asker().query(named("b", None)),
        );
        async move {
            let (bad, good) = futures::join!(bad, good);
            assert!(
                matches!(bad, Err(HostError::InvalidRead(_))),
                "{i}: {bad:?}"
            );
            assert_eq!(
                good.unwrap().outputs["found"],
                [(encoded("1"), encoded("tuple()"), 1)]
            );
        }
    });
    join_all(asked).await;
}

/// Uses every operator that a query may have, on shared rows and on those of a query.
const EVERYTHING: &str = "input index : (List(int), int); input wanted : (List(int), int);
    input limit : ((), int);
    let hits = wanted | join(index, (name, (n, id)) -> (id, (n, name)));
    let all = index | map((name, id) -> (id, name)) | filter((id, _) -> (id, 1) ge);
    let sum = hits | map((id, (n, _)) -> (id, n)) | scale | count;
    let least = all | map((id, _) -> ((), id)) | min;
    output best = hits | map((id, (n, _)) -> ((), (n, id)))
        | reduce(limit 2, (_, vals) -> vals map ((v, _) -> (v, 1)));
    output both = (hits | map((id, _) -> (id, ()))) + (all | map((id, _) -> (id, ()))) | negate;
    output joined = hits | filter((_, (n, _)) -> (n, 0) gt) | join(sum, (id, ((n, _), _)) -> (id, n));
    output mixed = all | join(sum, (id, (name, n)) -> (id, (name, n)));
    output each = (hits | map((id, _) -> (id, id)))
        | flatmap((id, n) -> (0, n) range map (x -> (x, 1)));
    output brought = wanted;
    output first = least;
    output limited = limit | join(least, (_, (a, b)) -> (a, b));";

fn everything(wanted: &[(&str, i64)]) -> Query {
    let rows = wanted
        .iter()
        .map(|(k, n)| (encoded(k), encoded(n.to_string())));
    Query {
        program: EVERYTHING.into(),
        inputs: BTreeMap::from([("index".into(), "by_name".into())]),
        params: BTreeMap::from([
            ("wanted".into(), rows.collect()),
            ("limit".into(), vec![(encoded("tuple()"), encoded("4"))]),
        ]),
        at: None,
    }
}

/// Replaces a part of the program.
fn with(mut query: Query, from: &str, to: &str) -> Query {
    assert!(query.program.contains(from), "{from}");
    query.program = query.program.replace(from, to);
    query
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn queries_merge_unless_names_could_clash() {
    let (a, b) = (everything(&[("list(97)", 2)]), everything(&[]));
    let tagged = |queries: &[&Query]| {
        let programs = queries
            .iter()
            .map(|query| crate::program::parse(&query.program).unwrap());
        let programs: Vec<_> = programs.collect();
        let pairs: Vec<_> = programs.iter().zip(queries.iter().copied()).collect();
        let merged = crate::batch::merge(&pairs)?;
        let parsed = crate::program::parse(&merged.query.program).unwrap();
        if let Err(problems) = interactive::validate::validate(&parsed, &|_| None) {
            panic!("{}\n{}", problems.join("; "), merged.query.program);
        }
        assert_eq!(merged.query.params["limit"].len(), 1);
        Some(merged.tagged.into_iter().collect::<Vec<_>>())
    };
    let brought = ["best", "both", "brought", "each", "joined", "mixed"];
    assert_eq!(tagged(&[&a, &b]).unwrap(), brought);
    let other = with(b.clone(), "(n, 0) gt", "(n, 1) gt");
    assert_eq!(tagged(&[&a, &other]).unwrap(), brought);
    // All queries share these rows.
    let other = with(b.clone(), "(id, 1) ge", "(id, 2) ge");
    assert_eq!(tagged(&[&a, &other]), None);
    let other = with(b.clone(), "map (x -> (x, 1))", "map (x -> (x, 2))");
    assert_eq!(tagged(&[&a, &other]), None);

    for (from, to) in [
        ("(a, b)", "(a__, b)"),
        (
            "joined = hits | ",
            "joined = hits | map(_ -> (input.0, (1, input.1.1))) | ",
        ),
    ] {
        let queries = [with(a.clone(), from, to), with(b.clone(), from, to)];
        assert_eq!(tagged(&[&queries[0], &queries[1]]), None);
    }
}

#[mz_ore::test]
fn literals_are_what_can_differ() {
    let split = |text| crate::batch::split(text).1;
    let text = "output o = p1 | reduce(limit 3, (_, v) -> v.0) | map((a2, b) -> \
                (a2 shr_b64 56, (-1, 2.50), [1, -2], [0.5], [], [(1, 2)], 1e5));";
    assert_eq!(
        split(text),
        ["56", "-1", "2.50", "[1, -2]", "[0.5]", "1", "2"]
    );
    let template = |text| crate::batch::split(text).0;
    assert_eq!(template("(a, 1) ge"), template("(a, 25) ge"));
    assert_eq!(template("(a, [1]) eq"), template("(a, [2, 3]) eq"));
    assert_ne!(template("(a, 1) ge"), template("(a, 1.0) ge"));
    assert_ne!(
        template("reduce(limit 1, x)"),
        template("reduce(limit 2, x)")
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn numbers_that_are_not_literals_stay_apart() {
    let (_client, _config, host) = places().await;
    let programs = [
        "input p : (int, int); output o = p | map((k, _) -> (N, [0] map (x -> \"\u{e9}\")));",
        "input p : (int, int); output o = p(k, N) |- (k, ());",
        "input N as p : (int, int); output o = p;",
        "input p : (int, int);\n-- \"\noutput o = p | map((k, _) -> (k, \"N\"));",
        "input p : (int, int); output o = p | map((k, _) -> (k, \"N\"));",
        "input p : (int, int); output o = p | map((k, v) -> (k, (v, N) add)); -- N",
        "input p : (int, int); output o = p | map((k, v) -> (k, (0, 5) range sort_limit N));",
        "input p : (int, int); output o = p | map((k, v) -> (k, v shr_b64 N));",
    ];
    for program in programs {
        let query = |n: &str| {
            let label = if program.contains("input N") { n } else { "p" };
            Query {
                program: program.replace('N', n),
                inputs: BTreeMap::new(),
                params: BTreeMap::from([(label.into(), vec![(encoded(n), encoded("9"))])]),
                at: Some(9),
            }
        };
        let queries = ["1", "2", "9"].map(query);
        let mut alone = vec![];
        for query in &queries {
            alone.push(host.asker().query(query.clone()).await.unwrap());
        }
        let asked = queries.iter().cycle().take(5 * queries.len());
        let together = join_all(asked.map(|query| host.asker().query(query.clone()))).await;
        for (i, answer) in together.into_iter().enumerate() {
            assert_eq!(answer.unwrap(), alone[i % queries.len()], "{program}");
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn queries_have_the_same_answers_together_as_alone() {
    let (_client, _config, host) = places().await;
    let (a, b) = ("list(97)", "list(98)");
    let literals = "(id, 1) ge";
    let nested = "map (x -> (x, 1))";
    let queries = [
        with(everything(&[(b, 2)]), literals, "(id, 2) ge"),
        with(everything(&[(a, 2), (b, 1)]), literals, "(id, -5) ge"),
        with(everything(&[(b, 2), (b, 3)]), "(n, 0) gt", "(n, 2) gt"),
        with(everything(&[(b, 2), (b, 3)]), "(n, 0) gt", "(n, 1) gt"),
        with(everything(&[(b, 3)]), nested, "map (x -> (x, 2))"),
        with(everything(&[(b, 4)]), nested, "map (x -> (x, 3))"),
        with(everything(&[(b, 4)]), "limit 2", "limit 1"),
        everything(&[(b, 2)]),
        everything(&[]),
        everything(&[(a, 3)]),
        everything(&[(b, 2), (b, 2), (b, 5), (b, 1), (a, 7)]),
        everything(&[(b, 2)]),
        everything(&[(b, -1)]),
    ];
    let sorted = |mut answer: Answer| {
        answer.outputs.values_mut().for_each(|rows| rows.sort());
        answer
    };
    let mut alone = vec![];
    for query in &queries {
        alone.push(sorted(host.asker().query(query.clone()).await.unwrap()));
    }
    assert_eq!(alone[0].outputs["mixed"].len(), 0);
    assert_eq!(alone[7].outputs["mixed"].len(), 1);
    // The first one starts before the rest have come, so repeat them.
    let asked = queries.iter().cycle().take(5 * queries.len());
    let together = join_all(asked.map(|query| host.asker().query(query.clone()))).await;
    for (i, answer) in together.into_iter().enumerate() {
        let i = i % queries.len();
        assert_eq!(sorted(answer.unwrap()), alone[i], "query {i}");
    }
}

const KEPT: &str = "input state : (List(int), int); output kept = state;";

/// Commits one row of state and some appended rows at each of `rounds` adjacent times, and starts
/// again from compacted shards after each crash. Returns the history of the appended output.
async fn append(crash: Option<Crash>) -> Vec<(String, u64, i64)> {
    let client = client().await;
    let words = collection(&[
        ("word", SqlScalarType::String, true),
        ("n", SqlScalarType::Int64, true),
    ]);
    let mut config = config(KEPT, &[]);
    config.clock = Clock::Events;
    config.events = BTreeMap::from([
        ("state".into(), Retention::Keep),
        ("words".into(), Retention::Append),
    ]);
    config.outputs = BTreeMap::from([
        (
            "kept".into(),
            collection(&[
                ("key", SqlScalarType::String, false),
                ("n", SqlScalarType::Int64, false),
            ]),
        ),
        ("words".into(), words.clone()),
    ]);
    hold(&client, words.shard, &CriticalReaderId::new()).await;
    let event = |input: &str, key: &str, val: &str, diff| Event {
        at: None,
        input: input.into(),
        key: encoded(key),
        val: encoded(val),
        diff,
    };
    let reader = CriticalReaderId::new();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    for round in 1..12u64 {
        // Most rounds append the same row, whose events cancel in the log. Some append nothing.
        let mut events = vec![event("state", "list(97)", &round.to_string(), 1)];
        if round > 1 {
            let old = (round - 1).to_string();
            events.push(event("state", "list(97)", &old, -1));
        }
        for n in 0..round % 4 {
            let word = if n == 1 {
                "inject(0,tuple())"
            } else {
                "inject(1,list(98))"
            };
            let key = format!("tuple({word},inject(1,{n}))");
            events.push(event("words", &key, "tuple()", 1));
        }
        host.crash = crash;
        let committed = host.commit(events.clone(), round).await;
        if let Some(crash) = crash {
            match (committed, crash) {
                // Several rounds are only in the log by the time of the restart.
                (Ok(time), Crash::Behind(_)) => {
                    host.complete(time).await.unwrap();
                    if round % 4 != 3 {
                        continue;
                    }
                }
                (Ok(time), _) => {
                    host.settle(time).await.expect_err("crash");
                }
                (Err(_), _) => (),
            }
            drop(host);
            compact(&client, &config, &reader).await;
            host = Host::start(&client, config.clone()).await.unwrap();
            // A client learns this way whether its commit made it.
            if host.committed().unwrap() < round {
                assert!(matches!(crash, Crash::BeforeLog));
                host.commit(events, round).await.unwrap();
            }
        }
        host.settle(round).await.unwrap();
        compact(&client, &config, &reader).await;
    }
    host.settle(11).await.unwrap();
    history(&client, &words).await
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn appended_rows_survive_crashes() {
    let expected = append(None).await;
    let count: i64 = expected.iter().map(|(_, _, diff)| diff).sum();
    assert_eq!(count, (1..12).map(|round| round % 4).sum::<i64>());
    let mut crashes = vec![Crash::BeforeLog, Crash::AfterLog];
    crashes.extend((0..1 << 3).map(Crash::Sinks));
    crashes.extend((0..1 << 3).map(Crash::Behind));
    for crash in crashes {
        assert_eq!(append(Some(crash)).await, expected, "{crash:?}");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn undeclared_collections_are_streams() {
    let client = client().await;
    let bids = collection(&[
        ("id", SqlScalarType::Int64, false),
        ("note", SqlScalarType::String, true),
    ]);
    let kept = collection(&[
        ("key", SqlScalarType::String, false),
        ("n", SqlScalarType::Int64, false),
    ]);
    let mut config = config(KEPT, &[("bids", &bids)]);
    config.clock = Clock::Events;
    config.events.insert("state".into(), Retention::Keep);
    config.outputs.insert("kept".into(), kept);
    let manifest = Manifest {
        program: KEPT.into(),
        events: config.events.clone(),
        clock: Clock::Events,
        ..Default::default()
    };
    let reader = changes::Reader::new(
        client.clone(),
        &manifest,
        config.collections.clone(),
        config.outputs.clone(),
        config.log,
        config.live.clone(),
    )
    .unwrap();

    hold(&client, bids.shard, &CriticalReaderId::new()).await;
    let row = |id, note: Datum<'_>| Row::pack_slice(&[Datum::Int64(id), note]);
    let mut writer = shard::appender(&client, &bids).await.unwrap();
    let rows = vec![
        (row(1, Datum::Null), 1, 1),
        (row(2, Datum::String("a")), 3, 1),
    ];
    writer.append(rows, Some(5)).await.unwrap();

    // The stream stands still, and this does not wait for it.
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    host.commit(vec![], 7).await.unwrap();
    host.settle(7).await.unwrap();

    let names = ["bids".to_string()];
    let all = follow(&reader, changes::Side::Inputs, &["bids"], None);
    let mut all = all.await.unwrap();
    let cut = all.next().await.unwrap().unwrap();
    let keys = |cut: &mz_ddir_client::Cut| -> Vec<_> {
        let changes = cut.changes.get("bids").into_iter().flatten();
        changes.map(|c| (c.key.clone(), c.time)).collect()
    };
    assert_eq!(cut.upper, Some(5));
    let first = encoded("tuple(1,inject(0,tuple()))");
    let second = encoded("tuple(2,inject(1,list(97)))");
    assert_eq!(keys(&cut), [(first, 4), (second.clone(), 4)]);

    let later = follow(&reader, changes::Side::Inputs, &["bids"], Some(2));
    let cut = later.await.unwrap().next().await.unwrap().unwrap();
    assert_eq!(keys(&cut), [(second, 3)]);

    // A stream says nothing before it has something new.
    let none = follow(&reader, changes::Side::Inputs, &["bids"], Some(5)).await;
    let mut none = none.unwrap();
    let wait = tokio::time::timeout(Duration::from_millis(300), none.next());
    assert!(wait.await.is_err());

    // One row leaves and many come before the contents are read, and one more comes after them.
    let mut rows = vec![(row(1, Datum::Null), 5, -1)];
    rows.extend((3..25_003).map(|id| (row(id, Datum::Null), 6, 1)));
    rows.push((row(0, Datum::Null), 8, 1));
    writer.append(rows, Some(9)).await.unwrap();
    for _ in 0..2 {
        let parts = reader.parts(&names, Some(7), Frames::default());
        let mut parts = cuts(parts.await.unwrap());
        let (mut contents, mut count) = (vec![], 0);
        let end = loop {
            let cut = parts.next().await.unwrap().unwrap();
            if cut.upper != Some(7) {
                break cut;
            }
            contents.extend(keys(&cut));
            count += 1;
        };
        assert!(count > 2, "{count}");
        assert_eq!((end.upper, keys(&end)), (Some(8), vec![]));
        let ids = contents.iter().map(|(key, time)| {
            assert_eq!(*time, 7);
            Input(key).int().unwrap()
        });
        assert_eq!(ids.collect::<BTreeSet<_>>(), (2..25_003).collect());
        assert_eq!(contents.len(), 25_001);
        let later = parts.next().await.unwrap().unwrap();
        let added = encoded("tuple(0,inject(0,tuple()))");
        assert_eq!((later.upper, keys(&later)), (Some(9), vec![(added, 8)]));
    }
    let early = reader.parts(&names, Some(9), Frames::default()).await;
    assert!(matches!(early.map(drop), Err(HostError::TooNew)));

    // The frames have the same rows as one alone, in order, and each stays in its own.
    let expected = follow(&reader, changes::Side::Inputs, &["bids"], Some(6)).await;
    let expected = expected.unwrap().next().await.unwrap().unwrap();
    let key = |change: &mz_ddir_client::Change| change.key.clone();
    for (count, by) in [
        (1, vec![]),
        (3, vec![]),
        (3, vec![1]),
        (40, vec![2]),
        (2, vec![0]),
    ] {
        let count = NonZero::new(count).unwrap();
        let first_by = by.first().copied();
        let frames = Frames { count, by };
        let all = reader.follow(changes::Side::Inputs, &names, Some(6), frames);
        let messages = all.await.unwrap().next().await.unwrap().unwrap();
        let mut rows = vec![];
        for (i, message) in messages.iter().enumerate() {
            let mut cut = Cut::from_binary(&message.slice(4..)).unwrap();
            assert_eq!(cut.upper, expected.upper);
            let changes = cut.changes.remove("bids").unwrap_or_default();
            assert!(changes.is_sorted_by_key(|change| (change.time, key(change))));
            for change in &changes {
                let mut rest = Input(&change.key);
                rest.int().unwrap();
                let first = change.key.len() - rest.0.len();
                let hashed = match first_by {
                    Some(0) => &[],
                    Some(1) => &change.key[..first],
                    _ => &change.key[..],
                };
                assert_eq!(mz_ddir_client::wire::frame(hashed, count.get()), i);
            }
            rows.extend(changes);
        }
        assert_eq!(messages.len(), count.get());
        rows.sort_by_key(|change| (change.time, key(change)));
        assert_eq!(rows, expected.changes["bids"]);
    }
    let too_many = Frames {
        by: vec![3],
        ..Frames::default()
    };
    let wrong = reader.follow(changes::Side::Inputs, &names, None, too_many);
    assert!(matches!(
        wrong.await.map(drop),
        Err(HostError::InvalidRead(_))
    ));

    writer.append(vec![], None).await.unwrap();
    let all = follow(&reader, changes::Side::Inputs, &["bids"], None);
    let mut all = all.await.unwrap();
    let cut = all.next().await.unwrap().unwrap();
    assert_eq!(cut.upper, None);
    assert!(!keys(&cut).is_empty());
    assert!(all.next().await.is_none());

    // The outputs can finish after a follower has learned where the live results are.
    drop(host);
    let writer = shard::appender(&client, &config.outputs["kept"]);
    writer.await.unwrap().append(vec![], None).await.unwrap();
    assert!(config.live.follow().1.is_some());
    let all = follow(&reader, changes::Side::Outputs, &["kept"], None);
    let mut all = all.await.unwrap();
    assert_eq!(all.next().await.unwrap().unwrap().upper, None);
    assert!(all.next().await.is_none());
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn events_are_decoded_on_several_threads() {
    let client = client().await;
    let words = collection(&[
        ("word", SqlScalarType::String, true),
        ("n", SqlScalarType::Int64, true),
    ]);
    let mut config = config(KEPT, &[]);
    config.clock = Clock::Events;
    config.events = BTreeMap::from([
        ("state".into(), Retention::Keep),
        ("words".into(), Retention::Append),
    ]);
    config.lookups.insert("kept".into());
    config.outputs = BTreeMap::from([("words".into(), words.clone())]);
    config.workers = 3.try_into().unwrap();
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    let event = |input: &str, key: String, val: &str| Event {
        at: None,
        input: input.into(),
        key: encoded(key),
        val: encoded(val),
        diff: 1,
    };
    let word = |n: usize| {
        let word = if n % 3 == 0 {
            "inject(0,tuple())".to_string()
        } else {
            format!("inject(1,list({}))", 97 + n % 3)
        };
        event("words", format!("tuple({word},inject(1,{n}))"), "tuple()")
    };
    let state = |n: usize| event("state", format!("list({n})"), "1");
    let events: Vec<_> = (0..1300).flat_map(|n| [word(n), state(n)]).collect();
    for (i, bad) in [(1400, word(1)), (1401, state(1))] {
        let mut events = events.clone();
        events[i] = Event {
            key: encoded("7"),
            ..bad
        };
        let refused = host.commit(events, 1).await;
        assert!(matches!(refused, Err(HostError::InvalidEvent(_))));
    }
    assert_eq!(host.commit(events, 1).await.unwrap(), 1);
    host.settle(1).await.unwrap();
    drop(host);
    let mut rows = history(&client, &words).await;
    rows.sort();
    let mut expected: Vec<_> = (0..1300i64)
        .map(|n| {
            let word = ["", "b", "c"][usize::try_from(n % 3).unwrap()];
            let word = if n % 3 == 0 {
                Datum::Null
            } else {
                Datum::String(word)
            };
            (Row::pack_slice(&[word, Datum::Int64(n)]).to_string(), 1, 1)
        })
        .collect();
    expected.sort();
    assert_eq!(rows, expected);

    // Equal rows at consecutive times cancel in the log, but a restarted host needs each of them.
    let mut host = Host::start(&client, config.clone()).await.unwrap();
    assert_eq!(host.outstanding(), 0);
    host.crash = Some(Crash::Behind(0));
    for at in 2..102 {
        host.commit(vec![word(1)], at).await.unwrap();
    }
    drop(host);
    let host = Host::start(&client, config).await.unwrap();
    assert!(host.outstanding() > 100 * crate::receive::EVENT_BYTES);
}

#[mz_ore::test]
fn appends_must_be_outputs_of_their_own() {
    let manifest = |events: &[(&str, Retention)], outputs: &[&str]| {
        let columns = vec![
            ("a".to_string(), "text".to_string()),
            ("b".to_string(), "bigint".to_string()),
        ];
        let outputs = outputs
            .iter()
            .map(|name| (name.to_string(), columns.clone()));
        Manifest {
            program: KEPT.into(),
            events: events.iter().map(|(n, r)| (n.to_string(), *r)).collect(),
            outputs: BTreeMap::from([("s".into(), outputs.collect())]),
            ..Default::default()
        }
    };
    let state = ("state", Retention::Keep);
    let words = ("words", Retention::Append);
    let error = |manifest| check(&manifest, &BTreeMap::new()).unwrap_err().to_string();
    let outputs = check(
        &manifest(&[state, words], &["kept", "words"]),
        &BTreeMap::new(),
    );
    assert!(
        outputs.unwrap()["words"]
            .desc
            .iter_types()
            .all(|t| t.nullable)
    );
    assert!(error(manifest(&[state, words], &["kept"])).contains("not an output"));
    assert!(error(manifest(&[state], &["kept", "words"])).contains("no output words"));
    let kept = ("kept", Retention::Append);
    assert!(error(manifest(&[state, kept], &["kept"])).contains("both the program and events"));
    let state = ("state", Retention::Append);
    assert!(error(manifest(&[state], &["kept"])).contains("cannot be an output as well"));

    let saved = program::prepare(UPSERT, None).unwrap().saved;
    for name in ["", saved[0].name.as_str()] {
        let mut manifest = manifest(&[(name, Retention::Append)], &["table", name]);
        manifest.program = UPSERT.into();
        for columns in manifest.outputs.values_mut().flat_map(|o| o.values_mut()) {
            columns[0].1 = "bigint".into();
        }
        manifest.events.insert("puts".into(), Retention::Keep);
        manifest.events.insert("limits".into(), Retention::Keep);
        assert!(error(manifest).contains("reserved name"), "{name:?}");
    }
}

#[mz_ore::test]
fn rows_have_one_form() {
    let list = |shape| Shape::List(Box::new(shape));
    let key = Shape::Prod(vec![
        Shape::Int,
        list(Shape::Int),
        list(list(Shape::Int)),
        Shape::Sum(vec![Shape::Unit, Shape::Float]),
    ]);
    let val = Shape::Unit;
    let shapes = (key, val);
    let rows = [
        "tuple(0,list(),list(),inject(0,tuple()))",
        "tuple(-9223372036854775808,list(0,255),list(list(),list(1)),inject(1,-0.0))",
        "tuple(300,list(0,256),list(list(-1,1)),inject(1,1.5))",
        "tuple(9223372036854775807,list(1),list(list(7),list(70000)),inject(0,tuple()))",
    ];
    let mut decoder = encoding::Decoder::new(&shapes);
    let mut expected = vec![];
    for (i, row) in rows.iter().enumerate() {
        let (key, val) = (encoded(row), encoded("tuple()"));
        decoder.push(&key, &val, i64::try_from(i).unwrap()).unwrap();
        let row = EncodedRow { key, val };
        check_row(&row, &shapes).unwrap();
        expected.push(row);
    }
    let columns = decoder.finish();
    assert_eq!(columns.diffs.ints().as_ref(), [0, 1, 2, 3]);
    let back = encoding::encode(columns.keys.root(), columns.vals.root());
    assert_eq!(back, expected);

    let refused = |bytes: &[u8], shape: &Shape| {
        let pushed = encoding::Decoder::new(&(shape.clone(), Shape::Unit)).push(bytes, &[0], 1);
        let checked = check_value(bytes, shape);
        assert!(pushed.is_err() && checked.is_err(), "{bytes:?}");
    };
    for EncodedRow { key, .. } in &expected {
        for len in 0..key.len() {
            refused(&key[..len], &shapes.0);
        }
        refused(&[key, &[0][..]].concat(), &shapes.0);
    }
    // The list 1, which has to be `[3, 1]`.
    refused(&[2, 2], &list(Shape::Int));
    // An empty one, which has to be `[0]`.
    refused(&[1], &list(Shape::Int));
    refused(&[3, 1], &list(Shape::Unit));
    refused(&[1], &Shape::Unit);
    refused(&[2, 0], &Shape::Sum(vec![Shape::Unit, Shape::Int]));
    refused(
        &[254, 255, 255, 255, 255, 255, 255, 255, 255, 1],
        &list(Shape::Int),
    );
}

/// A program that has each kind of event, and what its outputs hold in a directory.
const KINDS: &str = "input state : (int, int); input pulse : (int, int);
    output kept = state; output pulsed = pulse;";

async fn kinds(dir: &std::path::Path, consensus: &str) -> (PersistClient, Config) {
    let registry = MetricsRegistry::new();
    let cache = PersistClientCache::new(PersistConfig::new_for_tests(), &registry, |_, _| {
        mz_persist_client::rpc::PubSubClientConnection::noop()
    });
    let location = PersistLocation {
        blob_uri: format!("file://{}", dir.display()).parse().unwrap(),
        consensus_uri: consensus.parse().unwrap(),
    };
    let client = cache.open(location).await.unwrap();
    let mut config = config(KINDS, &[]);
    config.clock = Clock::Events;
    config.events = BTreeMap::from([
        ("state".into(), Retention::Keep),
        ("pulse".into(), Retention::Pulse),
        ("appended".into(), Retention::Append),
    ]);
    let columns = [
        ("a", SqlScalarType::Int64, false),
        ("b", SqlScalarType::Int64, false),
    ];
    for name in ["kept", "pulsed"] {
        config.outputs.insert(name.into(), collection(&columns));
    }
    let columns = columns.map(|(name, typ, _)| (name, typ, true));
    config
        .outputs
        .insert("appended".into(), collection(&columns));
    (client, config)
}

/// One event of each kind for every `id`, and a pulse before the time of the commit.
fn of_each_kind(ids: std::ops::Range<i64>, at: u64) -> Vec<Event> {
    let event = |own, input: &str, key: Vec<u8>, val: Vec<u8>| Event {
        at: own,
        input: input.into(),
        key: key.into(),
        val: val.into(),
        diff: 1,
    };
    let int = |x| {
        let mut out = vec![];
        write_int(&mut out, x);
        out
    };
    let mut events = vec![];
    for id in ids {
        events.push(event(None, "state", int(id), int(1)));
        events.push(event(None, "pulse", int(id), int(1)));
        events.push(event(Some(at - 1), "pulse", int(id), int(2)));
        let row = [vec![1], int(id), vec![1], int(3)].concat();
        events.push(event(None, "appended", row, vec![0]));
    }
    events
}

fn message(header: &Header, frames: &[Vec<Event>]) -> Vec<u8> {
    let mut out = header.to_binary().unwrap();
    for frame in frames {
        out.extend(write_events(frame, header.at).unwrap());
    }
    out.extend([0; 4]);
    out.extend(u32::try_from(frames.len()).unwrap().to_le_bytes());
    let events: usize = frames.iter().map(Vec::len).sum();
    out.extend(u64::try_from(events).unwrap().to_le_bytes());
    out
}

/// Receives a message that comes in pieces of this size.
async fn received(
    host: &Host,
    message: &[u8],
    size: usize,
) -> Result<receive::Received, HostError> {
    let pieces = message.chunks(size).map(Bytes::copy_from_slice);
    let pieces: Vec<_> = pieces.map(Ok::<_, anyhow::Error>).collect();
    let body = futures::stream::iter(pieces);
    receive::receive(&host.intake(), &receive::Memory::default(), body).await
}

async fn commit_received(host: &mut Host, received: receive::Received) {
    let receive::Arrived::Frames(frames, interval) = received.events else {
        panic!("the client chose the time");
    };
    let id = received.header.id;
    host.commit_frames(frames, interval, id).await.unwrap();
}

#[mz_ore::test]
fn large_rows_get_parts_of_their_own() {
    let update = Update {
        row: EncodedRow {
            key: Bytes::from(vec![0; 1 << 20]),
            val: Bytes::new(),
        },
        time: 1,
        diff: 1,
    };
    let mut parts = LogParts::default();
    for _ in 0..100 {
        parts.push("state", &update);
    }
    assert_eq!(parts.finish().len(), 4);
}

fn uint(x: u64) -> Vec<u8> {
    let mut out = vec![];
    write_uint(&mut out, x);
    out
}

fn blobs(dir: &std::path::Path) -> usize {
    let entries = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap());
    entries
        .map(|entry| match entry.file_type().unwrap().is_dir() {
            true => blobs(&entry.path()),
            false => 1,
        })
        .sum()
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn a_commit_in_frames_is_one_commit() {
    let mut histories = vec![];
    for framed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (client, config) = kinds(dir.path(), "mem://").await;
        install(&client, config.log, 0, String::new())
            .await
            .unwrap();
        let mut host = Host::start(&client, config.clone()).await.unwrap();
        let mut ready = None;
        for step in 0..4_u64 {
            let (after, at) = (step * 10, step * 10 + 10);
            let ids = |from: i64| from..from + 5_000;
            // The same rows come in consecutive steps, so that the end of one pulse meets the next.
            let frames = [
                ids(0),
                ids(5_000),
                0..0,
                ids(10_000 + 5_000 * step.cast_signed()),
            ];
            let frames = frames.map(|ids| of_each_kind(ids, at));
            if !framed {
                host.commit(frames.concat(), at).await.unwrap();
                continue;
            }
            let header = Header {
                at,
                after: Some(after),
                id: format!("step {step}"),
                ..Header::default()
            };
            // Each is prepared before the one that it follows is committed.
            let next = received(&host, &message(&header, &frames), 70_000)
                .await
                .unwrap();
            if let Some(previous) = ready.replace(next) {
                commit_received(&mut host, previous).await;
            }
        }
        if let Some(last) = ready {
            commit_received(&mut host, last).await;
            let last = Committed {
                at: 40,
                id: "step 3".into(),
            };
            assert_eq!(host.last().unwrap(), last);
            host.settle(40).await.unwrap();
            drop(host);
            host = Host::start(&client, config.clone()).await.unwrap();
            assert_eq!(host.last().unwrap(), last);
        }
        host.commit(vec![], 41).await.unwrap();
        assert_eq!(host.last().unwrap().id, "");
        host.settle(41).await.unwrap();
        let mut history = vec![];
        for output in config.outputs.values() {
            history.push(self::history(&client, output).await);
        }
        histories.push(history);
    }
    assert!(histories[0].iter().all(|history| history.len() >= 20_000));
    assert!(histories[0] == histories[1]);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn an_incomplete_commit_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (client, config) = kinds(dir.path(), "mem://").await;
    let host = Host::start(&client, config.clone()).await.unwrap();
    let header = Header {
        at: 10,
        after: Some(0),
        ..Header::default()
    };

    let small = message(&header, &[of_each_kind(0..2, 10), of_each_kind(2..3, 10)]);
    for size in [1, 3, 1_000] {
        received(&host, &small, size).await.unwrap().discard().await;
        for len in 0..small.len() {
            let result = received(&host, &small[..len], size).await;
            assert!(matches!(result, Err(HostError::InvalidEvent(_))), "{len}");
        }
        let longer = [&small[..], &[0]].concat();
        assert!(received(&host, &longer, size).await.is_err());
    }
    let mut wrong = small.clone();
    *wrong.last_mut().unwrap() += 1;
    assert!(received(&host, &wrong, 1_000).await.is_err());
    for own in [0, 1] {
        let mut events = of_each_kind(0..1, 10);
        events[0].at = Some(own);
        let result = received(&host, &message(&header, &[events]), 1_000).await;
        assert_eq!(result.is_err(), own == 0, "the last commit was at 0");
    }

    let mut extreme = of_each_kind(0..1, 10);
    extreme[1].diff = i64::MIN;
    assert!(
        received(&host, &message(&header, &[extreme]), 1_000)
            .await
            .is_err()
    );
    for after in [None, Some(0)] {
        let header = Header {
            at: MAX_TIME + 1,
            after,
            ..Header::default()
        };
        assert!(
            received(&host, &message(&header, &[]), 1_000)
                .await
                .is_err()
        );
    }
    let named = Header {
        id: "x".repeat(MAX_ID_BYTES + 1),
        ..header.clone()
    };
    assert!(received(&host, &message(&named, &[]), 1_000).await.is_err());
    // Names take more memory than their bytes, and these are as short as they can be.
    let names = [&uint(1_000_000)[..], &vec![0; 1_000_000], &[0]].concat();
    let len = u32::try_from(names.len()).unwrap().to_le_bytes();
    let body = [header.to_binary().unwrap(), len.to_vec(), names].concat();
    let error = received(&host, &body, 1 << 20).await.unwrap_err();
    assert!(error.to_string().contains("names"), "{error}");
    // Every event takes memory, however short it is.
    let name = "state".repeat(1_000);
    let mut frame = [&[1][..], &[136, 39], name.as_bytes(), &[128, 128, 128, 16]].concat();
    frame.resize(frame.len() + (5 << 25), 0);
    let len = u32::try_from(frame.len()).unwrap().to_le_bytes();
    let body = [header.to_binary().unwrap(), len.to_vec(), frame].concat();
    let result = received(&host, &body, 1 << 20).await;
    assert!(
        matches!(result, Err(HostError::Memory { alone: true })),
        "{result:?}"
    );

    // These are large enough to be stored before the end.
    let before = blobs(dir.path());
    let frames = [
        of_each_kind(0..40_000, 10),
        of_each_kind(40_000..80_000, 10),
    ];
    let large = message(&header, &frames);
    let complete = received(&host, &large, 1 << 20).await.unwrap();
    assert!(blobs(dir.path()) > before);
    complete.discard().await;
    assert_eq!(blobs(dir.path()), before);
    let result = received(&host, &large[..large.len() - 1], 1 << 20).await;
    assert!(result.is_err());
    assert_eq!(blobs(dir.path()), before);
}
