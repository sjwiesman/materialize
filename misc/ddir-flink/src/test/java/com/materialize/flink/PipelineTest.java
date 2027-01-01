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

import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.runtime.state.*;
import org.apache.flink.streaming.api.operators.TimerHeapInternalTimer;
import org.apache.flink.streaming.api.operators.TimerSerializer;
import org.junit.Test;

public class PipelineTest {
  private static final List<Worker.Options> CACHES =
      List.of(CacheTest.ZERO, new Worker.Options("public", "job", true, false, 1));

  static class Delayed extends FakeHost {
    final CountDownLatch reading = new CountDownLatch(1), writing = new CountDownLatch(1);
    final long target;
    final boolean appended;
    final Bytes probe;
    final Failure fault;
    volatile boolean armed = true;

    Delayed(long target, boolean appended, Failure fault, Bytes probe) {
      this.target = target;
      this.appended = appended;
      this.fault = fault;
      this.probe = probe;
      pipeline = true;
    }

    private void await(CountDownLatch latch) {
      try {
        assertTrue(latch.await(5, TimeUnit.SECONDS));
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
    }

    public long commit(long after, long at, List<Event> events) {
      if (at != target || !armed) return super.commit(after, at, events);
      if (appended) super.commit(after, at, events);
      writing.countDown();
      await(reading);
      armed = false;
      if (fault != Failure.NONE) throw new Crash();
      return appended ? at : super.commit(after, at, events);
    }

    public List<Queries.Row> query(Query query) throws HttpHost.Retry {
      boolean match =
          probe == null ? query.program().equals(Queries.TIMERS) : query.keys().contains(probe);
      if (!armed || !match) return super.query(query);
      await(writing);
      try {
        assertEquals(target - 1, query.at());
        assertEquals(appended ? target : target - 1, last);
        return super.query(query);
      } finally {
        reading.countDown();
      }
    }
  }

  private void model(FakeHost host, Plan plan, Worker.Options options) throws Exception {
    for (int i = 1; i <= 6; i++) {
      var changes = new ArrayList<FakeHost.Change>();
      int op =
          switch (i) {
            case 2, 4 -> 1;
            default -> 0;
          };
      changes.add(FakeHost.change(1, "a", op, i, i, 1));
      changes.add(FakeHost.change(1, "a", op == 1 ? 5 : 4, (i + 10) * 5, i, 1));
      changes.add(FakeHost.change(10 + i, "a", 2, 1000, i, 1));
      host.cuts.add(new FakeHost.Batch(i + 1L, Map.of("events", changes)));
    }
    host.limit = 1;
    Worker.run(plan, options, host);
    host.limit = Integer.MAX_VALUE;
    if (host instanceof Delayed delayed && delayed.fault != FakeHost.Failure.NONE) {
      assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host));
      assertEquals(delayed.appended ? delayed.target : delayed.target - 1, host.last);
    }
    Worker.run(plan, options, host);
    assertEquals(6, host.last);
  }

  @Test
  public void failedAndLostCommitsDiscardSpeculation() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .map(new ModelTest.Execute(), Types.ROW(Types.STRING))
        .uid("model")
        .sinkTo(new MzSink("out", new Column("result", "text")));
    var plan = new Plan(env.getStreamGraph());
    var reference = new FakeHost();
    model(reference, plan, OPTIONS);
    for (var options : CACHES)
      for (long target : List.of(2L, 3L, 4L, 5L)) {
        var probe =
            new Queries.Key(
                    new Queries.Prefix(1),
                    Bytes.grouped(
                        org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignToKeyGroup(
                            11L + target, 128),
                        StateRows.number(11 + target)))
                .tuple();
        for (boolean appended : List.of(false, true))
          for (boolean fail : List.of(false, true)) {
            var fault =
                !fail
                    ? FakeHost.Failure.NONE
                    : appended ? FakeHost.Failure.AFTER : FakeHost.Failure.BEFORE;
            var host = new Delayed(target, appended, fault, probe);
            model(host, plan, options);
            assertFalse(host.armed);
            assertEquals(reference.output, host.output);
            assertEquals(reference.history, host.history);
          }
      }
  }

  @Test
  public void mergedCutsSplitBetweenTimes() throws Exception {
    var env = environment();
    var out = new MzSink("out", new Column("result", "text"));
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .map(new ModelTest.Execute(), Types.ROW(Types.STRING))
        .uid("model")
        .sinkTo(out);
    var plan = new Plan(env.getStreamGraph());
    var single = new FakeHost();
    var merged = new FakeHost();
    single.empty(1);
    merged.empty(1);
    var all = new ArrayList<FakeHost.Change>();
    int id = 0;
    for (long time = 2; time <= 5; time++) {
      var changes = new ArrayList<FakeHost.Change>();
      // The third and fourth time only fill a part together.
      int rows = time == 3 ? 10 : Worker.GROUP_ROWS + 10;
      for (int i = 0; i < rows; i++, id++)
        changes.add(FakeHost.change(id % 5000, "a", 0, id, time, 1));
      single.cuts.add(new FakeHost.Batch(time + 1, Map.of("events", changes)));
      all.addAll(changes);
    }
    single.cuts.add(new FakeHost.Batch(8L, Map.of()));
    merged.cuts.add(new FakeHost.Batch(8L, Map.of("events", all)));
    Worker.run(plan, OPTIONS, single);
    Worker.run(plan, OPTIONS, merged);
    assertEquals(7, merged.last);
    assertEquals(single.values(out), merged.values(out));
    assertEquals("the snapshot and three parts", 4, merged.commits);
  }

  @Test
  public void partialMapLoadsOverPendingTombstones() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new CacheTest.LargeMap(), ONE)
        .uid("large")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var reference = new FakeHost();
    for (int i = 1; i <= 6; i++) reference.add(i, i, i);
    reference.restart(plan, false, CacheTest.ZERO);
    var key =
        new Queries.Key(
            new Queries.Prefix(1),
            Bytes.grouped(
                org.apache.flink.runtime.state.KeyGroupRangeAssignment.assignToKeyGroup(1, 128),
                new byte[] {0, 0, 0, 1}));
    Bytes probe = key.entry(new Bytes(new byte[] {0}).append(StateRows.number(297)));
    for (var options : CACHES)
      for (boolean appended : List.of(false, true)) {
        var host = new Delayed(2, appended, FakeHost.Failure.NONE, probe);
        host.cuts.addAll(reference.cuts);
        host.limit = 1;
        Worker.run(plan, options, host);
        host.limit = 6;
        Worker.run(plan, options, host);
        assertFalse(host.armed);
        assertEquals(reference.output, host.output);
        assertTrue(host.calls.containsKey(Queries.KEY));
      }
  }

  @Test
  public void timerCachePressureKeepsTheNextGroup() {
    var context = new InternalKeyContextImpl<Integer>(new KeyGroupRange(0, 0), 1);
    var queue = new TimerQueue<TimerHeapInternalTimer<Integer, VoidNamespace>>(context);
    var serializer =
        new TimerSerializer<>(IntSerializer.INSTANCE, VoidNamespaceSerializer.INSTANCE);
    var changes = new ArrayList<Host.Event>();
    try (var queries = new Queries(new FakeHost(), 0)) {
      for (int i = 0; i < 65536; i++)
        queue.add(new TimerHeapInternalTimer<>(10000, i, VoidNamespace.INSTANCE));
      queue.save("op", "timer", IntSerializer.INSTANCE, serializer, queries, changes);
      queue.submitted();
      queue.add(new TimerHeapInternalTimer<>(1000, 42, VoidNamespace.INSTANCE));
      queue.save("op", "timer", IntSerializer.INSTANCE, serializer, queries, changes);
      queue.committed();
      var due = new ArrayList<Object>();
      var reads = queries.new TimerReads();
      queue.due(1000, due, reads, queries.prefix("op", "timer"), serializer, null);
      reads.finish();
      assertEquals(List.of(42), due);
    }
  }

  @Test
  public void unloadedTimerDeletionDuringAppend() throws Exception {
    var env = environment();
    timed(env, "events")
        .keyBy(r -> 1, Types.INT)
        .process(new RecoveryTest.Far(), ONE)
        .uid("far")
        .sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    var reference = new FakeHost();
    reference.add(1, 1, 1);
    reference.add(2, 3, 2);
    reference.add(3, 1, 3);
    reference.add(4, 3, 4);
    reference.add(10002, 4, 10002);
    Worker.run(plan, OPTIONS, reference);
    assertEquals(List.of("+I[10000]", "+I[10000]"), reference.values(OUT));
    for (var options : CACHES)
      for (boolean appended : List.of(false, true)) {
        var fault = appended ? FakeHost.Failure.AFTER : FakeHost.Failure.BEFORE;
        var host = new Delayed(4, appended, fault, null);
        host.cuts.addAll(reference.cuts);
        assertThrows(FakeHost.Crash.class, () -> Worker.run(plan, options, host));
        Worker.run(plan, options, host);
        assertFalse(host.armed);
        assertEquals(reference.output, host.output);
        assertEquals(reference.history, host.history);
      }
  }
}
