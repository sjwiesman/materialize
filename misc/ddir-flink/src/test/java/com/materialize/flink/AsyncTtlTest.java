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

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.v2.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.junit.Test;

public class AsyncTtlTest {
  static class Previous extends KeyedProcessFunction<Integer, Row, Row> {
    private transient ValueState<Long> state;

    public void open(OpenContext context) {
      var d = new ValueStateDescriptor<>("previous", Types.LONG);
      d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMillis(100)).build());
      state = getRuntimeContext().getState(d);
    }

    public void processElement(Row row, Context ctx, Collector<Row> out) {
      Long old = state.value();
      out.collect(Row.of(old == null ? -1L : old));
      state.update((Long) row.getField(0));
    }
  }

  @Test
  public void rejectsAsyncTtlBeforeCommitting() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .enableAsyncState()
        .process(new Previous(), ONE)
        .uid("ttl")
        .sinkTo(OUT);
    var host = new FakeHost();
    host.add(1000, 1, 1);
    host.add(1050, 2, 2);
    host.add(2000, 3, 3);
    Throwable error =
        assertThrows(
            IllegalStateException.class,
            () -> Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host));
    while (error.getCause() != null) error = error.getCause();
    assertEquals("TTL is unsupported for async state ttl/previous", error.getMessage());
    assertEquals(0, host.commits);
  }
}
