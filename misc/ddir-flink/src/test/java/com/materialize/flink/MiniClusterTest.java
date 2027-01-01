// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import org.junit.Test;

public class MiniClusterTest {
  @Test
  public void matchesLocalFlink() throws Exception {
    Comparison.compare(true);
  }

  @Test
  public void parallelWindowsAndBroadcast() throws Exception {
    for (int p : java.util.List.of(1, 2, 4)) {
      var env =
          org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
              .createLocalEnvironment(p);
      env.setParallelism(p);
      Comparison.results.clear();
      ParallelTest.pipeline(env.fromData(ParallelTest.values(), Comparison.T))
          .sinkTo(new Comparison.Collect());
      env.execute("parallel reference");
      org.junit.Assert.assertEquals(
          Comparison.results.stream().sorted().toList(), ParallelTest.run(p));
    }
  }
}
