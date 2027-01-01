// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.*;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies.FixedDelayRetryStrategyBuilder;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
import org.apache.flink.types.Row;

public final class AsyncLookups {
  static final MzSink ENRICHED =
      new MzSink(
          "enriched",
          new Column("id", "bigint"),
          new Column("k", "text"),
          new Column("answer", "bigint"));
  static final MzSink COUNTED =
      new MzSink(
          "counted",
          new Column("k", "text"),
          new Column("id", "bigint"),
          new Column("n", "bigint"));

  static final class Lookup extends RichAsyncFunction<Row, Row> {
    private final int median, maximum;
    private final double failureShare;
    private transient ScheduledExecutorService scheduler;
    private transient Set<Row> retrying;

    Lookup(int median, int maximum, double failureShare) {
      if (median < 0 || maximum < median || !(failureShare >= 0 && failureShare <= 1))
        throw new IllegalArgumentException(
            "Expected 0 <= median <= maximum and failure share in [0,1]");
      this.median = median;
      this.maximum = maximum;
      this.failureShare = failureShare;
    }

    public void open(OpenContext context) {
      scheduler = Executors.newSingleThreadScheduledExecutor();
      retrying = Collections.newSetFromMap(new IdentityHashMap<>());
    }

    public void asyncInvoke(Row row, ResultFuture<Row> result) {
      var random = ThreadLocalRandom.current();
      long delay =
          random.nextBoolean()
              ? random.nextLong(median + 1L)
              : random.nextLong(median, maximum + 1L);
      boolean fail = !retrying.remove(row) && random.nextDouble() < failureShare;
      if (fail) retrying.add(row);
      scheduler.schedule(
          () -> {
            if (fail)
              result.completeExceptionally(new RuntimeException("Simulated lookup failure"));
            else
              result.complete(
                  List.of(Row.of(row.getField(0), row.getField(1), 2 * (Long) row.getField(2))));
          },
          delay,
          TimeUnit.MILLISECONDS);
    }

    public void close() {
      if (scheduler != null) scheduler.shutdownNow();
    }
  }

  public static void main(String[] args) throws Exception {
    if (args.length != 5)
      throw new IllegalArgumentException(
          "parallelism ordered|unordered median-ms max-ms failure-share");
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(Integer.parseInt(args[0]));
    var events = WindowSums.source("events").stream(env);
    int maximum = Integer.parseInt(args[3]);
    var lookup = new Lookup(Integer.parseInt(args[2]), maximum, Double.parseDouble(args[4]));
    var retry =
        new FixedDelayRetryStrategyBuilder<Row>(1, 10)
            .ifException(RetryPredicates.HAS_EXCEPTION_PREDICATE)
            .build();
    long timeout = maximum * 2L + 10000;
    var enriched =
        switch (args[1]) {
          case "ordered" ->
              AsyncDataStream.orderedWaitWithRetry(
                  events, lookup, timeout, TimeUnit.MILLISECONDS, 100, retry);
          case "unordered" ->
              AsyncDataStream.unorderedWaitWithRetry(
                  events, lookup, timeout, TimeUnit.MILLISECONDS, 100, retry);
          default -> throw new IllegalArgumentException("Expected ordered or unordered");
        };
    enriched.returns(Types.ROW(Types.LONG, Types.STRING, Types.LONG)).uid("lookup");
    enriched.sinkTo(ENRICHED);
    enriched
        .keyBy(r -> (String) r.getField(1), Types.STRING)
        .map(new WindowSums.Count(), Types.ROW(Types.STRING, Types.LONG, Types.LONG))
        .uid("count")
        .sinkTo(COUNTED);
    env.execute("Async lookups");
  }
}
