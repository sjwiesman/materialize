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
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.types.Row;
import org.junit.Test;

public class ModelTest {
  static class Model {
    Long value;
    final List<Long> list = new ArrayList<>();
    final SortedMap<Long, Long> map = new TreeMap<>();

    String apply(int op, long x) {
      long index = x % 5;
      switch (op) {
        case 0 -> value = x;
        case 1 -> value = null;
        case 2 -> list.add(x);
        case 3 -> list.clear();
        case 4 -> map.put(index, x);
        case 5 -> map.remove(index);
        case 6 -> map.clear();
        case 7 -> map.put(index, null);
        case 8 -> {
          map.remove(index);
          map.put(index, x);
        }
        case 9 -> {
          map.put(index, x);
          map.remove(index);
        }
      }
      return value + " " + list + " " + map;
    }
  }

  static class Execute extends RichMapFunction<Row, Row> {
    transient ValueState<Long> value;
    transient ListState<Long> list;
    transient MapState<Long, Long> map;

    public void open(OpenContext ctx) {
      var context = getRuntimeContext();
      value = context.getState(new ValueStateDescriptor<>("value", Types.LONG));
      list = context.getListState(new ListStateDescriptor<>("list", Types.LONG));
      map = context.getMapState(new MapStateDescriptor<>("map", Types.LONG, Types.LONG));
    }

    public Row map(Row row) throws Exception {
      long x = (Long) row.getField(3);
      long index = x % 5;
      switch (((Long) row.getField(2)).intValue()) {
        case 0 -> value.update(x);
        case 1 -> value.clear();
        case 2 -> list.add(x);
        case 3 -> list.clear();
        case 4 -> map.put(index, x);
        case 5 -> map.remove(index);
        case 6 -> map.clear();
        case 7 -> map.put(index, null);
        case 8 -> {
          map.remove(index);
          map.put(index, x);
        }
        case 9 -> {
          map.put(index, x);
          map.remove(index);
        }
      }
      var values = new ArrayList<Long>();
      if (list.get() != null) list.get().forEach(values::add);
      var entries = new TreeMap<Long, Long>();
      for (var e : map.entries()) entries.put(e.getKey(), e.getValue());
      assertEquals(entries.isEmpty(), map.isEmpty());
      assertEquals(entries.containsKey(index), map.contains(index));
      assertEquals(entries.get(index), map.get(index));
      return Row.of(value.value() + " " + values + " " + entries);
    }
  }

  @Test
  public void randomOperationsWithCrashes() throws Exception {
    var env = environment();
    var out = new MzSink("out", new Column("result", "text"));
    WindowSums.source("events").stream(env)
        .keyBy(r -> (Long) r.getField(0), Types.LONG)
        .map(new Execute(), Types.ROW(Types.STRING))
        .uid("model")
        .sinkTo(out);
    var plan = new Plan(env.getStreamGraph());
    var host = new FakeHost();
    host.pipeline = true;
    var rng = new Random(21);
    var model = new HashMap<Integer, Model>();
    var expected = new ArrayList<String>();
    int steps = 100;
    long sequence = 0;
    for (int step = 1; step <= steps; step++) {
      var changes = new ArrayList<Host.Change>();
      for (int j = 0; j < 30; j++) {
        int key = rng.nextInt(10);
        int op = rng.nextInt(11);
        sequence++;
        changes.add(
            new Host.Change(
                "tuple(" + key + ",list(97)," + op + "," + sequence + ")", "tuple()", step, 1));
        String value = model.computeIfAbsent(key, k -> new Model()).apply(op, sequence);
        expected.add(Row.of(value).toString());
      }
      host.cuts.add(new Host.Cut(step + 1L, Map.of("events", changes)));
    }
    for (int attempt = 0; host.last < steps; attempt++) {
      assertTrue(attempt < 200);
      host.limit = 1 + rng.nextInt(6);
      host.group = rng.nextBoolean();
      host.failure = FakeHost.Failure.values()[rng.nextInt(3)];
      long mb =
          switch (rng.nextInt(3)) {
            case 0 -> 0;
            case 1 -> 1;
            default -> Worker.DEFAULT_CACHE_MB;
          };
      try {
        Worker.run(plan, new Worker.Options("public", "job", true, false, mb), host);
      } catch (FakeHost.Crash e) {
        assertNotEquals(FakeHost.Failure.NONE, host.failure);
      }
    }
    assertEquals(expected, host.values(out));
  }
}
