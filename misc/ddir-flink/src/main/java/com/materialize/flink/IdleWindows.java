// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;

public final class IdleWindows {
  private static DataStream<Row> input(
      StreamExecutionEnvironment env, String name, Duration timeout) {
    return WindowSums.source(name).stream(env)
        .setParallelism(1)
        .assignTimestampsAndWatermarks(
            WatermarkStrategy.<Row>forMonotonousTimestamps()
                .withTimestampAssigner((row, t) -> (long) row.getField(3))
                .withIdleness(timeout))
        .setParallelism(1)
        .uid(name);
  }

  public static void main(String[] args) throws Exception {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    if (args.length != 2)
      throw new IllegalArgumentException("IdleWindows <parallelism> <idle-timeout-ms>");
    env.setParallelism(Integer.parseInt(args[0]));
    Duration timeout = Duration.ofMillis(Long.parseLong(args[1]));
    WindowSums.windows(
        input(env, "events", timeout)
            .union(input(env, "quiet", timeout))
            .keyBy(row -> (String) row.getField(1), Types.STRING));
    env.execute("Idle windows");
  }
}
