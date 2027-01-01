// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static org.junit.Assert.*;

import java.util.*;

class FakeHost implements Host {
  static final class Crash extends RuntimeException {}

  enum Failure {
    NONE,
    BEFORE,
    AFTER
  }

  Failure failure = Failure.NONE;
  long last;
  long since;
  int limit = Integer.MAX_VALUE;
  private final Map<Bytes, Map<Bytes, Event>> timers = new TreeMap<>();
  private final Set<Event> meta = new LinkedHashSet<>();
  private final Map<Bytes, Map<Bytes, Event>> state = new LinkedHashMap<>();
  private long previous = -1;
  private final Map<Bytes, Map<Bytes, Event>> prior = new HashMap<>();
  private final Map<Bytes, Map<Bytes, Event>> priorTimers = new TreeMap<>();
  private Set<Event> priorMeta;

  private Map<Bytes, Event> group(Bytes key, long at) {
    return at == previous && prior.containsKey(key)
        ? prior.get(key)
        : state.getOrDefault(key, Map.of());
  }

  int queries, keys, rows, keyedRows, writes;
  final Map<String, Integer> calls = new HashMap<>();

  void resetCounts() {
    queries = keys = rows = keyedRows = writes = 0;
    calls.clear();
  }

  final List<Event> output = new ArrayList<>();

  record Change(Bytes key, long time, long diff) {}

  record Batch(Long upper, Map<String, List<Change>> changes) {}

  private static final List<Column> COLUMNS = WindowSums.source("events").columns;

  static Change change(long id, String k, long v, long ts, long time, long diff) {
    return new Change(
        Ddir.encode(COLUMNS, org.apache.flink.types.Row.of(id, k, v, ts)), time, diff);
  }

  final List<Batch> cuts = new ArrayList<>();
  private Map<String, Object> installed;

  public long start(Map<String, Object> manifest) {
    if (installed == null) installed = manifest;
    if (!installed.equals(manifest)) throw new IllegalStateException("409 manifest");
    return last;
  }

  static Queries.Row found(Event e) {
    var value = e.val();
    if (e.input().equals("state")) value = list(new byte[] {0}).append(value.data);
    return parse(e.key(), value, e.input().equals("meta") ? Queries.META : Queries.KEY);
  }

  private static Queries.Row parse(Bytes key, Bytes val, String program) {
    return Queries.parse(new Wire.Reader(key.data), new Wire.Reader(val.data), program);
  }

  private static Bytes list(byte[] bytes) {
    var out = new Wire(1 + bytes.length);
    out.list(bytes);
    return out.finish();
  }

  public synchronized List<Queries.Row> query(Query query) throws HttpHost.Retry {
    assertTrue(query.at() == last || query.at() == previous);
    boolean old = query.at() == previous;
    var timers = old ? priorTimers : this.timers;
    queries++;
    var params = query.keys();
    if (!query.program().equals(Queries.TIMERS)) keys += params.size();
    calls.merge(query.program(), 1, Integer::sum);
    var result = new ArrayList<Queries.Row>();
    switch (query.program()) {
      case Queries.BUCKETS, Queries.TIMERS -> {
        assertEquals("flink_timer", query.index());
        if (query.program().equals(Queries.BUCKETS))
          timers.keySet().forEach(k -> result.add(parse(k, Wire.UNIT, Queries.BUCKETS)));
        else
          for (var key : params)
            timers
                .getOrDefault(key, Map.of())
                .keySet()
                .forEach(sub -> result.add(parse(key, list(sub.data), Queries.TIMERS)));
      }
      case Queries.META -> {
        assertEquals("flink_meta", query.index());
        (old ? priorMeta : meta).forEach(e -> result.add(found(e)));
      }
      case Queries.PREFETCH, Queries.KEY -> {
        assertEquals("flink_state", query.index());
        int max = query.program().equals(Queries.KEY) ? Integer.MAX_VALUE : 257;
        for (var key : params)
          group(key, query.at()).values().stream().limit(max).forEach(e -> result.add(found(e)));
      }
      case Queries.ENTRY -> {
        assertEquals("flink_entry", query.index());
        for (var key : params) {
          var row = parse(key, list(Bytes.EMPTY.data), Queries.ENTRY);
          var event = group(row.key().tuple(), query.at()).get(row.sub());
          if (event != null && !event.input().equals("state"))
            result.add(parse(key, list(found(event).value()), Queries.ENTRY));
        }
      }
      case Queries.SCAN -> {
        assertEquals("flink_state", query.index());
        var wanted = params.get(0);
        var view = new LinkedHashMap<>(state);
        if (old) view.putAll(prior);
        view.forEach(
            (key, group) -> {
              if (key.startsWith(wanted)) group.values().forEach(e -> result.add(found(e)));
            });
      }
      default -> throw new AssertionError(query.program());
    }
    rows += result.size();
    if (query.index().equals("flink_state") || query.program().equals(Queries.ENTRY))
      keyedRows += result.size();
    return result;
  }

  public long now() {
    return cuts.get(0).upper() - 1;
  }

  int partSize = 10000;
  boolean group, pipeline;
  int commits;
  final List<Event> history = new ArrayList<>();
  int snapshots;

  public Cursor follow(Collection<MzSource> sources, Long from, Long at) {
    var decoders = new HashMap<String, Input.Decoder>();
    for (var source : sources) decoders.put(source.name, new Input.Decoder(source, null));
    var lines = new ArrayList<Batch>();
    if (from == null) {
      long time = now();
      if (at != null && (at < since || at != time)) throw new IllegalStateException("410");
      var snapshot = cuts.get(0);
      var parts = new ArrayList<Batch>();
      snapshot
          .changes()
          .forEach(
              (name, rows) -> {
                for (int i = 0; i < rows.size(); i += partSize)
                  parts.add(
                      new Batch(
                          time,
                          Map.of(name, rows.subList(i, Math.min(i + partSize, rows.size())))));
              });
      Collections.shuffle(parts, new Random(++snapshots));
      lines.addAll(parts);
      lines.add(new Batch(time + 1, Map.of()));
      lines.addAll(cuts.subList(1, Math.min(cuts.size(), limit)));
    } else {
      if (from <= since) throw new IllegalStateException("410");
      cuts.stream().filter(c -> c.upper() > from).limit(limit).forEach(lines::add);
    }
    var it = lines.iterator();
    return new Cursor(decoders) {
      public void awaitInputOr(java.util.concurrent.CompletableFuture<?> commit) throws Exception {
        if (!pipeline || !it.hasNext()) super.awaitInputOr(commit);
      }

      public boolean ready() {
        return group && it.hasNext();
      }

      public Cut next() {
        if (!it.hasNext()) return null;
        var cut = it.next();
        var changes = new LinkedHashMap<String, List<Input>>();
        cut.changes()
            .forEach(
                (name, rows) -> {
                  var inputs = new ArrayList<Input>(rows.size());
                  changes.put(name, inputs);
                  var decoder = decoders.get(name);
                  assertNotNull(decoder);
                  for (var row : rows) {
                    assertTrue(row.time() < cut.upper() || (from == null && row.time() == now()));
                    if (from != null) assertTrue(row.time() >= from);
                    inputs.add(decoder.decode(row.time(), row.key(), row.diff()));
                  }
                });
        return new Cut(cut.upper(), changes);
      }

      public void close() {}
    };
  }

  public synchronized long commit(long after, long at, List<Event> events) {
    if (last != after) throw new IllegalStateException("409 after");
    assertTrue(at > last);
    if (failure == Failure.BEFORE) throw new Crash();
    previous = last;
    prior.clear();
    priorMeta = new LinkedHashSet<>(meta);
    priorTimers.clear();
    timers.forEach((k, v) -> priorTimers.put(k, new TreeMap<>(v)));
    var nextMeta = new LinkedHashSet<>(meta);
    var updates = new HashMap<Bytes, Map<Bytes, Event>>();
    var emitted = new ArrayList<Event>();
    for (var e : events) {
      assertTrue(e.at() > last && e.at() <= at);
      var positive = new Event(e.input(), e.key(), e.val(), 1, 0);
      if (e.input().equals("meta")) {
        if (e.diff() == 1) assertTrue(nextMeta.add(positive));
        else assertTrue(nextMeta.remove(positive));
      } else if (e.input().equals("state")
          || e.input().equals("entry")
          || e.input().equals("timer")) {
        writes++;
        Bytes sub = found(positive).sub();
        var group =
            updates.computeIfAbsent(
                e.key(), k -> new LinkedHashMap<>(state.getOrDefault(k, Map.of())));
        if (e.diff() == 1) assertNull(group.put(sub, positive));
        else assertEquals(positive, group.remove(sub));
      } else emitted.add(e);
    }
    for (var e : events)
      if (e.input().equals("timer")) {
        var row = found(e);
        var key = new Queries.Key(row.key().label(), new Bytes(row.value())).tuple();
        var bucket = timers.computeIfAbsent(key, k -> new TreeMap<>());
        if (e.diff() == 1) bucket.put(row.sub(), e);
        else bucket.remove(row.sub());
        if (bucket.isEmpty()) timers.remove(key);
      }
    updates.forEach(
        (key, group) -> {
          prior.put(key, state.getOrDefault(key, Map.of()));
          if (group.isEmpty()) state.remove(key);
          else state.put(key, group);
        });
    meta.clear();
    meta.addAll(nextMeta);
    output.addAll(emitted);
    commits++;
    history.addAll(events);
    last = at;
    if (failure == Failure.AFTER) throw new Crash();
    return at;
  }

  void add(long time, long id, long ts) {
    add("events", time, id, ts);
  }

  void add(String source, long time, long id, long ts) {
    cuts.add(new Batch(time + 1, Map.of(source, List.of(change(id, "a", 2, ts, time, 1)))));
  }

  void empty(long time) {
    cuts.add(new Batch(time + 1, Map.of()));
  }

  List<String> values(MzSink sink) {
    return output.stream()
        .filter(e -> e.input().equals(sink.name))
        .map(e -> Ddir.row(e.key(), sink.columns, null).toString())
        .toList();
  }

  void restart(Plan plan, boolean crash) throws Exception {
    restart(plan, crash, WorkerTest.OPTIONS);
  }

  void restart(Plan plan, boolean crash, Worker.Options options) throws Exception {
    limit = 1;
    var random = new Random(77);
    int attempts = 0;
    while (last + 1 < cuts.get(cuts.size() - 1).upper()) {
      assertTrue(++attempts < cuts.size() * 10);
      failure = crash ? Failure.values()[random.nextInt(3)] : Failure.NONE;
      try {
        Worker.run(plan, options, this);
      } catch (Crash expected) {
        assertNotEquals(Failure.NONE, failure);
      }
    }
  }
}
