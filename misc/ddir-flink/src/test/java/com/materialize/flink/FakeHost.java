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
  private final Set<Event> meta = new LinkedHashSet<>();
  private final Map<String, Map<String, Event>> state = new LinkedHashMap<>();
  int queries, keys, rows, keyedRows, writes;
  final Map<String, Integer> calls = new HashMap<>();

  void resetCounts() {
    queries = keys = rows = keyedRows = writes = 0;
    calls.clear();
  }

  final List<Event> output = new ArrayList<>();
  final List<Cut> cuts = new ArrayList<>();
  private Map<String, Object> installed;

  public long start(Map<String, Object> manifest) {
    if (installed == null) installed = manifest;
    if (!installed.equals(manifest)) throw new IllegalStateException("409 manifest");
    return last;
  }

  private Found found(Event e) {
    return new Found(e.key(), e.val(), e.diff());
  }

  public List<Found> query(Query query) throws HttpHost.Retry {
    assertEquals(last, query.at());
    queries++;
    var params = query.params().getOrDefault("wanted", List.of());
    keys += params.size();
    calls.merge(query.program(), 1, Integer::sum);
    var result = new ArrayList<Found>();
    switch (query.program()) {
      case Queries.META -> {
        assertEquals("flink_meta", query.inputs().get("index"));
        meta.forEach(e -> result.add(found(e)));
      }
      case Queries.PREFETCH, Queries.KEY -> {
        assertEquals("flink_state", query.inputs().get("index"));
        int max = query.program().equals(Queries.KEY) ? Integer.MAX_VALUE : 257;
        for (var pair : params)
          state.getOrDefault(pair.get(0), Map.of()).values().stream()
              .limit(max)
              .forEach(e -> result.add(found(e)));
      }
      case Queries.ENTRY -> {
        assertEquals("flink_entry", query.inputs().get("index"));
        for (var pair : params) {
          String key = pair.get(0);
          var row = Queries.parse(new Found(key, "list()", 1), true);
          var event = state.getOrDefault(row.key().tuple(), Map.of()).get(row.sub());
          if (event != null)
            result.add(new Found(key, Ddir.bytes(Queries.parse(found(event), false).value()), 1));
        }
      }
      case Queries.SCAN -> {
        assertEquals("flink_state", query.inputs().get("index"));
        var wanted = params.get(0).get(0);
        state.forEach(
            (key, group) -> {
              if (key.startsWith(wanted.substring(0, wanted.length() - 1) + ","))
                group.values().forEach(e -> result.add(found(e)));
            });
      }
      default -> throw new AssertionError(query.program());
    }
    rows += result.size();
    if (!query.program().equals(Queries.META)) keyedRows += result.size();
    return result;
  }

  public Cursor follow(Set<String> inputs, Long from) {
    if (from != null && from <= since) throw new IllegalStateException("410");
    if (from == null) {
      assertTrue(meta.isEmpty());
      var snapshot = cuts.get(0);
      for (var rows : snapshot.changes().values())
        for (var row : rows) {
          assertTrue(row.diff() > 0);
          assertEquals(snapshot.upper() - 1, row.time());
        }
    } else assertEquals(last + 1, from.longValue());
    var it = cuts.stream().filter(c -> from == null || c.upper() > from).limit(limit).iterator();
    return new Cursor() {
      public Cut next() {
        if (!it.hasNext()) return null;
        var cut = it.next();
        assertTrue(inputs.containsAll(cut.changes().keySet()));
        for (var rows : cut.changes().values())
          for (var row : rows) {
            assertTrue(row.time() < cut.upper());
            if (from != null) assertTrue(row.time() >= from);
          }
        return cut;
      }

      public void close() {}
    };
  }

  public long commit(long after, long at, List<Event> events) {
    if (last != after) throw new IllegalStateException("409 after");
    assertTrue(at > last);
    if (failure == Failure.BEFORE) throw new Crash();
    var nextMeta = new LinkedHashSet<>(meta);
    var updates = new HashMap<String, Map<String, Event>>();
    var emitted = new ArrayList<Event>();
    for (var e : events) {
      var positive = new Event(e.input(), e.key(), e.val(), 1);
      if (e.input().equals("meta")) {
        if (e.diff() == 1) assertTrue(nextMeta.add(e));
        else assertTrue(nextMeta.remove(positive));
      } else if (e.input().equals("state")) {
        writes++;
        String sub = Queries.parse(found(positive), false).sub();
        var group =
            updates.computeIfAbsent(
                e.key(), k -> new LinkedHashMap<>(state.getOrDefault(k, Map.of())));
        if (e.diff() == 1) assertNull(group.put(sub, e));
        else assertEquals(positive, group.remove(sub));
      } else emitted.add(e);
    }
    updates.forEach(
        (key, group) -> {
          if (group.isEmpty()) state.remove(key);
          else state.put(key, group);
        });
    meta.clear();
    meta.addAll(nextMeta);
    output.addAll(emitted);
    last = at;
    if (failure == Failure.AFTER) throw new Crash();
    return at;
  }

  void add(long time, long id, long ts) {
    add("events", time, id, ts);
  }

  void add(String source, long time, long id, long ts) {
    var row = "tuple(" + id + ",list(97),2," + ts + ")";
    cuts.add(new Cut(time + 1, Map.of(source, List.of(new Change(row, "tuple()", time, 1)))));
  }

  void empty(long time) {
    cuts.add(new Cut(time + 1, Map.of()));
  }

  List<String> values(MzSink sink) {
    return output.stream()
        .filter(e -> e.input().equals(sink.name))
        .map(e -> new Ddir(e.key()).row(sink.columns).toString())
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
