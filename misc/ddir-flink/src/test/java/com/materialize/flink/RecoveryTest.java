// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.WorkerTest.*;
import static org.junit.Assert.*;

import java.io.ByteArrayOutputStream;
import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

public class RecoveryTest {
  private static final List<Worker.Options> CACHES = List.of(OPTIONS, CacheTest.ZERO);

  private Host.Change change(long id, long ts, long diff) {
    return new Host.Change("tuple(" + id + ",list(97),2," + ts + ")", "tuple()", 1000, diff);
  }

  private FakeHost snapshot() {
    var host = new FakeHost();
    host.partSize = 1;
    host.cuts.add(
        new Host.Cut(
            1001L,
            Map.of(
                "events",
                List.of(
                    change(4, 3, 1),
                    change(2, 2, 2),
                    change(1, 2, 1),
                    change(3, 1, 1),
                    change(5, 4, -1),
                    change(2, 2, 1),
                    change(5, 4, 1),
                    change(4, 3, 1)))));
    host.add(1001, 6, 10);
    host.add(1002, 7, 20);
    host.add(1010, 8, 30);
    return host;
  }

  @Test
  public void sortedChunksSurviveLostReplies() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env).map(r -> Row.of(r.getField(0)), ONE).sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var reference = snapshot();
    Worker.run(plan, OPTIONS, reference);
    assertEquals(
        List.of(
            "+I[3]", "+I[1]", "+I[2]", "+I[2]", "+I[2]", "+I[4]", "+I[4]", "+I[6]", "+I[7]",
            "+I[8]"),
        reference.values(OUT));
    for (var options : CACHES) {
      var host = snapshot();
      host.failure = FakeHost.Failure.AFTER;
      for (int i = 0; i < 5; i++)
        assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host, 2));
      assertEquals(reference.values(OUT), host.values(OUT));
      assertEquals(4, host.snapshots);
      assertEquals(1010, host.last);
    }
  }

  @Test
  public void repeatedRowIsOwnedByOneChunk() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .map(
            row -> {
              var id = row.getField(0);
              row.setField(0, 99L);
              return Row.of(id);
            },
            ONE)
        .sinkTo(OUT);
    var host = new FakeHost();
    host.cuts.add(new Host.Cut(1001L, Map.of("events", List.of(change(7, 1, 5)))));
    Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host, 2);
    assertEquals(Collections.nCopies(5, "+I[7]"), host.values(OUT));
  }

  @Test
  public void periodicMarksWaitForLastChunk() throws Exception {
    var plan = Runner.capture(WindowSums.class.getName());
    for (var options : CACHES) {
      var host = new FakeHost();
      host.partSize = 1;
      host.cuts.add(
          new Host.Cut(
              1001L,
              Map.of(
                  "events",
                  List.of(
                      change(1, 1, 1), change(2, 2, 1), change(3, 3, 1), change(4, 15000, 1)))));
      host.empty(2000);
      var whole = new FakeHost();
      whole.cuts.addAll(host.cuts);
      Worker.run(plan, options, whole);
      host.failure = FakeHost.Failure.AFTER;
      for (int i = 0; i < 2; i++)
        assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host, 2));
      host.failure = FakeHost.Failure.NONE;
      Worker.run(plan, options, host);
      assertEquals(
          whole.output.stream().map(Host.Event::key).toList(),
          host.output.stream().map(Host.Event::key).toList());
    }
  }

  @Test
  public void marksStayBehindAllSnapshotRecords() throws Exception {
    var env = environment();
    timed(env, "events")
        .filter(r -> true)
        .keyBy(r -> 1, Types.INT)
        .process(new ReadMark(), ONE)
        .uid("read")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    for (var options : CACHES) {
      var host = snapshot();
      host.failure = FakeHost.Failure.AFTER;
      for (int i = 0; i < 4; i++)
        assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host, 2));
      assertEquals(Collections.nCopies(7, "+I[" + Long.MIN_VALUE + "]"), host.values(OUT));
      host.failure = FakeHost.Failure.NONE;
      Worker.run(plan, options, host);
      assertEquals("+I[3]", host.values(OUT).get(7));
    }
  }

  static class Far extends KeyedProcessFunction<Integer, Row, Row> {
    public void processElement(Row row, Context c, Collector<Row> out) {
      long id = (Long) row.getField(0);
      var timers = c.timerService();
      if (id == 3) {
        timers.deleteProcessingTimeTimer(10001);
        timers.deleteEventTimeTimer(10001);
        return;
      }
      if (id == 4) return;
      for (long t : List.of(10000L, 10001L, Long.MAX_VALUE)) {
        timers.registerProcessingTimeTimer(t);
        timers.registerEventTimeTimer(t);
        timers.registerProcessingTimeTimer(t);
        timers.registerEventTimeTimer(t);
      }
    }

    public void onTimer(long time, OnTimerContext c, Collector<Row> out) {
      out.collect(Row.of(time));
    }
  }

  private Plan timers() {
    var env = environment();
    timed(env, "events").keyBy(r -> 1, Types.INT).process(new Far(), ONE).uid("far").sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test
  public void unloadedTimersAcrossRestarts() throws Exception {
    var plan = timers();
    for (var options : CACHES) {
      var host = new FakeHost();
      for (int i = 1; i <= 3; i++) {
        host.add(i * 100, i, i);
        host.resetCounts();
        Worker.run(plan, options, host);
        assertFalse(host.calls.containsKey(Queries.TIMERS));
        assertEquals(i == 1 ? 6 : i == 2 ? 0 : 2, host.writes);
      }
      host.add(9999, 4, 9999);
      Worker.run(plan, options, host);
      assertTrue(host.output.isEmpty());
      host.add(10000, 4, 10000);
      Worker.run(plan, options, host);
      assertEquals(List.of("+I[10000]", "+I[10000]"), host.values(OUT));
      host.add(10002, 4, 10002);
      Worker.run(plan, options, host);
      assertEquals(2, host.output.size());
    }
  }

  @Test
  public void groupedTimersAndOutputTimes() throws Exception {
    var plan = timers();
    for (var options : CACHES) {
      var host = new FakeHost();
      host.empty(50);
      host.add(100, 1, 1);
      host.add(200, 2, 2);
      host.add(300, 3, 3);
      host.add(10000, 4, 10000);
      host.add(10002, 4, 10002);
      var reference = new FakeHost();
      reference.cuts.addAll(host.cuts);
      Worker.run(plan, options, reference);
      host.group = true;
      Worker.run(plan, options, host);
      assertEquals(2, host.commits);
      assertEquals(reference.output, host.output);
      assertEquals(reference.history, host.history);
    }
  }

  @Test
  public void broadcastChangesOneEntry() throws Exception {
    var env = environment();
    var rules = WindowSums.source("rules").stream(env).broadcast(RULES);
    WindowSums.source("events").stream(env)
        .keyBy(r -> (String) r.getField(1), Types.STRING)
        .connect(rules)
        .process(new Rules(), ONE)
        .uid("rules")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    for (var options : CACHES) {
      var host = new FakeHost();
      host.cuts.add(
          new Host.Cut(
              101L,
              Map.of(
                  "rules",
                  List.of(
                      new Host.Change("tuple(1,list(97),2,1)", "tuple()", 100, 1),
                      new Host.Change("tuple(2,list(98),2,2)", "tuple()", 100, 1)))));
      Worker.run(plan, options, host);
      host.history.clear();
      host.add("rules", 200, 3, 2);
      host.empty(300);
      Worker.run(plan, options, host);
      assertEquals(
          List.of(-1L, 1L),
          host.history.stream()
              .filter(
                  e ->
                      e.input().equals("meta")
                          && Queries.parse(new Host.Found(e.key(), e.val(), 1), Queries.META)
                              .key()
                              .name()
                              .equals("broadcast:rules"))
              .map(Host.Event::diff)
              .toList());
    }
  }

  @Test
  public void bloomHasNoFalseNegatives() {
    var filter = new Evictions();
    var prefix = new Queries.Prefix(1);
    for (int pass = 0; pass < 2; pass++)
      for (int i = 0; i < 100000; i++) {
        var key = new Queries.Key(prefix, new Bytes(StateRows.number(i)));
        if (pass == 0) filter.add(key);
        else assertFalse(filter.absent(key));
      }
  }

  @Test
  public void changedOrExpiredSnapshotIsFatal() throws Exception {
    var plan = Runner.capture(WindowSums.class.getName());
    var host = snapshot();
    host.failure = FakeHost.Failure.AFTER;
    assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, OPTIONS, host, 2));
    host.failure = FakeHost.Failure.NONE;
    host.cuts.set(0, new Host.Cut(1001L, Map.of("events", List.of(change(1, 1, 1)))));
    assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host, 2));
    host.since = 1001;
    assertEquals(
        "410",
        assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host, 2))
            .getMessage());
    assertEquals(1, host.commits);
    assertThrows(IllegalStateException.class, () -> Progress.read(StateRows.number(1), 1));
  }

  @Test
  public void groupedScansSeeTombstones() throws Exception {
    var env = environment();
    var rules = WindowSums.source("rules").stream(env).broadcast(RULES);
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .connect(rules)
        .process(new CacheTest.Apply(), ONE)
        .uid("apply")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    for (var options : CACHES) {
      var host = new FakeHost();
      host.add(100, 1, 1);
      Worker.run(plan, options, host);
      host.group = true;
      host.add(200, 1, 0);
      host.add(300, 2, 1);
      host.add("rules", 400, 3, 1);
      host.add(500, 2, 1);
      host.failure = FakeHost.Failure.AFTER;
      assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host));
      host.failure = FakeHost.Failure.NONE;
      Worker.run(plan, options, host);
      assertEquals(2, host.commits);
      assertEquals(List.of("+I[1]", "+I[102]"), host.values(OUT));
    }
  }

  @Test
  public void groupedPartialMapDoesNotReloadDeletedEntries() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new CacheTest.LargeMap(), ONE)
        .uid("large")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    for (var options : CACHES) {
      var host = new FakeHost();
      host.add(1, 1, 1);
      Worker.run(plan, options, host);
      host.group = true;
      for (int i = 2; i <= 6; i++) host.add(i, i, i);
      Worker.run(plan, options, host);
      assertEquals(2, host.commits);
      assertEquals(6, host.output.size());
    }
  }

  @Test
  public void oneQueryForSiblingStages() throws Exception {
    var env = environment();
    var events =
        WindowSums.source("events").stream(env).keyBy(r -> (Long) r.getField(0), Types.LONG);
    events.flatMap(new CacheTest.Count(), ONE).uid("one").sinkTo(OUT);
    events
        .flatMap(new CacheTest.Count(), ONE)
        .uid("two")
        .sinkTo(new MzSink("second", new Column("n", "bigint")));
    var plan = new Plan(env.getStreamGraph());
    var host = new FakeHost();
    host.add(1, 1, 1);
    Worker.run(plan, CacheTest.ZERO, host);
    host.resetCounts();
    host.add(2, 1, 2);
    Worker.run(plan, CacheTest.ZERO, host);
    assertEquals(Integer.valueOf(1), host.calls.get(Queries.PREFETCH));
    assertEquals(2, host.keyedRows);
  }

  @Test
  public void streamingCommit() throws Exception {
    var json = new ObjectMapper();
    var event =
        Ddir.event(new MzSink("quoted\"λ", new Column("n", "bigint")), Row.of(Long.MIN_VALUE))
            .timed(45);
    var state =
        new Queries.Row(
                new Queries.Key(new Queries.Prefix(1), Bytes.EMPTY),
                Bytes.EMPTY,
                new byte[] {0, 9, 10, 99, 100, -1})
            .event("entry", -1)
            .timed(44);
    var events = new ArrayList<>(Collections.nCopies(3000, event));
    events.add(state);
    var bytes = new ByteArrayOutputStream();
    int parts = 0;
    for (var chunk : new CommitBody(json, 42, 45, events)) {
      bytes.write(chunk);
      parts++;
    }
    assertTrue(parts > 1);
    var body = json.readTree(bytes.toByteArray());
    assertEquals(42, body.get("hold").longValue());
    assertEquals(42, body.get("after").longValue());
    assertEquals(45, body.get("at").longValue());
    assertEquals(events.size(), body.get("events").size());
    for (int i = 0; i < events.size(); i++) {
      var actual = body.get("events").get(i);
      var expected = events.get(i);
      assertEquals(expected.input(), actual.get("input").asText());
      assertEquals(expected.key(), actual.get("key").asText());
      assertEquals(expected.val(), actual.path("val").asText("tuple()"));
      assertEquals(expected.diff(), actual.path("diff").asLong(1));
      assertEquals(expected.at(), actual.path("at").asLong(body.get("at").longValue()));
    }
  }
}
