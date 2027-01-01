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

import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.types.Row;
import org.junit.Test;

public class PackedStateTest {
  @Test
  public void packedBytesRoundTrip() {
    assertEquals(
        "list(1,0)",
        Ddir.packed(
            StateCache.encode(VoidNamespaceSerializer.INSTANCE, VoidNamespace.INSTANCE, false)));
    var random = new Random(947);
    for (int length = 0; length <= 40; length++) {
      byte[] data = new byte[length];
      for (int i = 0; i < 100; i++) {
        random.nextBytes(data);
        if (i == 0) Arrays.fill(data, (byte) 255);
        else Arrays.fill(data, 0, random.nextInt(length + 1), (byte) 0);
        var reader = new Ddir(Ddir.packed(data));
        assertArrayEquals(data, reader.packed());
        reader.end();
      }
    }
    assertEquals("list(0)", Ddir.packed(new byte[0]));
    assertEquals("list(8,0,1000000)", Ddir.packed(StateRows.number(1000000)));
    assertEquals("list(8,255,72057594037927935)", Ddir.packed(StateRows.number(-1)));
    for (String bad :
        List.of("list(1,256)", "list(2,-1)", "list(7,72057594037927936)", "list(8,1)", "list(0,0)"))
      assertThrows(IllegalArgumentException.class, () -> new Ddir(bad).packed());
  }

  @Test
  public void missingDictionaryDoesNotAllocateANewId() {
    var state = new StateRows();
    state.put(
        "op",
        "serializer",
        "keyed:v".getBytes(java.nio.charset.StandardCharsets.UTF_8),
        new byte[] {1});
    try (var queries = new Queries(new FakeHost(), 1)) {
      var error = assertThrows(IllegalStateException.class, () -> queries.restoreIds(state));
      assertTrue(error.getMessage().contains("Missing state ID"));
    }
  }

  static class Pair extends RichMapFunction<Row, Row> {
    transient ValueState<Long> first, second;

    public void open(OpenContext ctx) {
      first = getRuntimeContext().getState(new ValueStateDescriptor<>("first", Types.LONG));
      second = getRuntimeContext().getState(new ValueStateDescriptor<>("second", Types.LONG));
    }

    public Row map(Row row) throws Exception {
      first.update(first.value() == null ? 1 : first.value() + 1);
      second.update(second.value() == null ? 10 : second.value() + 10);
      return Row.of(100 * first.value() + second.value());
    }
  }

  private Plan pair(String uid) {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .map(new Pair(), ONE)
        .uid(uid)
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  private Map<String, Long> ids(FakeHost host) {
    var result = new HashMap<String, Long>();
    for (var e : host.history) {
      if (!e.input().equals("meta")) continue;
      var k = e.state().key();
      if (!k.name().startsWith("id:")) continue;
      assertEquals(1, e.diff());
      assertNull(
          result.put(k.uid() + "/" + k.name(), ByteBuffer.wrap(e.state().value()).getLong()));
    }
    assertEquals(result.size(), new HashSet<>(result.values()).size());
    return result;
  }

  @Test
  public void dictionaryCommitsAtomicallyAndRetainsRemovedOperators() throws Exception {
    for (var fault : List.of(FakeHost.Failure.BEFORE, FakeHost.Failure.AFTER)) {
      var host = new FakeHost();
      var options = new Worker.Options("public", "job", true, true, 0);
      host.add(1, 5, 1);
      host.failure = fault;
      assertThrows(FakeHost.Crash.class, () -> Worker.run(pair("a"), options, host));
      assertEquals(fault == FakeHost.Failure.BEFORE ? 0 : 2, ids(host).size());
      host.failure = FakeHost.Failure.NONE;
      Worker.run(pair("a"), options, host);
      var original = ids(host);
      assertEquals(Set.of(1L, 2L), new HashSet<>(original.values()));
      host.add(2, 5, 2);
      assertThrows(IllegalStateException.class, () -> Worker.run(pair("b"), OPTIONS, host));
      Worker.run(pair("b"), options, host);
      assertEquals(4, ids(host).size());
      host.add(3, 5, 3);
      Worker.run(pair("a"), options, host);
      host.add(4, 5, 4);
      Worker.run(pair("b"), options, host);
      assertEquals(4, ids(host).size());
      assertEquals(List.of("+I[110]", "+I[110]", "+I[220]", "+I[220]"), host.values(OUT));
      for (var e : host.history)
        if (e.input().equals("state")) {
          assertEquals("list(8,0,5)", Ddir.packed(e.state().key().bytes()));
          assertEquals(
              e.at() % 2 == 1, original.containsValue((long) e.state().key().label().id()));
          assertTrue(e.val().startsWith("list("));
        }
    }
  }

  @Test
  public void readDueQueuesConcurrently() throws Exception {
    var env = environment();
    var keyed =
        WindowSums.source("events").stream(env).keyBy(r -> (Long) r.getField(0), Types.LONG);
    keyed.process(new Alarm(), ONE).uid("a").sinkTo(OUT);
    keyed.process(new Alarm(), ONE).uid("b").sinkTo(new MzSink("other", new Column("t", "bigint")));
    var plan = new Plan(env.getStreamGraph());
    var reads = new CountDownLatch(2);
    var host =
        new FakeHost() {
          public List<Found> query(Query q) throws HttpHost.Retry {
            if (q.program().equals(Queries.TIMERS)) {
              reads.countDown();
              try {
                assertTrue(reads.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                throw new AssertionError(e);
              }
            }
            return super.query(q);
          }
        };
    host.add(950, 1, 1);
    host.empty(1050);
    host.restart(plan, false, CacheTest.ZERO);
    assertEquals(0, reads.getCount());
    assertEquals(2, host.output.size());
    assertEquals(List.of("+I[1050]"), host.values(OUT));
  }
}
