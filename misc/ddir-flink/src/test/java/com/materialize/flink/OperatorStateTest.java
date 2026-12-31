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
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.types.Row;
import org.junit.Test;

public class OperatorStateTest {
  static class Lists extends RichMapFunction<Row, Row> implements CheckpointedFunction {
    transient ListState<Long> items, union;

    public void initializeState(FunctionInitializationContext context) throws Exception {
      var store = context.getOperatorStateStore();
      items = store.getListState(new ListStateDescriptor<>("items", Types.LONG));
      union = store.getUnionListState(new ListStateDescriptor<>("union", Types.LONG));
    }

    public void snapshotState(FunctionSnapshotContext context) {}

    public Row map(Row row) throws Exception {
      long id = (long) row.getField(0);
      for (var state : List.of(items, union)) {
        if (id == 1) state.addAll(List.of(1L, 2L, 3L));
        if (id == 2) state.update(List.of(1L, 9L, 3L));
        if (id == 3) {
          var values = new ArrayList<Long>();
          state.get().forEach(values::add);
          assertEquals(List.of(1L, 9L, 3L), values);
          state.clear();
        }
      }
      return Row.of(id);
    }
  }

  @Test
  public void listAndUnionDiffByPosition() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env).map(new Lists(), ONE).uid("lists").sinkTo(OUT);
    var plan = new Plan(env.getStreamGraph());
    for (var options : List.of(OPTIONS, CacheTest.ZERO)) {
      var host = new FakeHost();
      for (int step = 1; step <= 3; step++) {
        host.history.clear();
        host.add(step * 100, step, step);
        host.empty(step * 100 + 1);
        Worker.run(plan, options, host);
        var entries =
            host.history.stream()
                .filter(e -> e.input().equals("meta"))
                .filter(
                    e ->
                        Queries.parse(new Host.Found(e.key(), e.val(), 1), Queries.KEY)
                            .key()
                            .name()
                            .startsWith("list:"))
                .toList();
        assertEquals(step == 2 ? 4 : 6, entries.size());
        for (var e : entries) assertEquals(step * 100, e.at().longValue());
      }
    }
  }

  static class Listener extends Lists implements CheckpointListener {
    public void notifyCheckpointComplete(long id) {}
  }

  @Test
  public void rejectsListenersAtSubmission() {
    var env = environment();
    WindowSums.source("events").stream(env).map(new Listener(), ONE).uid("listener").sinkTo(OUT);
    var failure =
        assertThrows(IllegalArgumentException.class, () -> new Plan(env.getStreamGraph()));
    assertTrue(failure.getMessage(), failure.getMessage().contains("checkpoint listeners"));
  }
}
