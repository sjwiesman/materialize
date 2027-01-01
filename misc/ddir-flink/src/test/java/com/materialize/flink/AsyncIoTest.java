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
import java.util.concurrent.atomic.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.async.*;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies.FixedDelayRetryStrategyBuilder;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.Test;

public class AsyncIoTest {
  private static final Worker.Options READY =
      new Worker.Options("public", "job", true, false, 0, false);
  private static final Worker.Options DRAIN =
      new Worker.Options("public", "job", true, false, 0, true);

  private static Plan plan(
      int width, boolean ordered, AsyncFunction<Row, Row> function, int capacity, long timeout) {
    var env = environment();
    env.setParallelism(width);
    env.getConfig().enableObjectReuse();
    var events = WindowSums.source("events").stream(env);
    var out =
        ordered
            ? AsyncDataStream.orderedWait(
                events, function, timeout, TimeUnit.MILLISECONDS, capacity)
            : AsyncDataStream.unorderedWait(
                events, function, timeout, TimeUnit.MILLISECONDS, capacity);
    out.returns(ONE).uid("lookup").sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  private static final AsyncFunction<Row, Row> PENDING = (row, result) -> {};
  private static final AsyncFunction<Row, Row> IMMEDIATE =
      (row, result) -> result.complete(List.of(Row.of(row.getField(0))));

  @Test(timeout = 15000)
  public void restoredResultBeforeWiring() throws Exception {
    var host = new FakeHost();
    host.add(1000, 1, 10);
    Worker.run(plan(1, true, PENDING, 2, 60000), READY, host);
    assertEquals(1000, host.last);
    assertTrue(host.output.isEmpty());
    host.empty(2000);
    Worker.run(plan(1, true, IMMEDIATE, 2, 60000), DRAIN, host);
    assertEquals(List.of("+I[1]"), host.values(OUT));
    assertEquals(2000, host.output.get(0).at());
    host.empty(3000);
    Worker.run(plan(1, true, IMMEDIATE, 2, 60000), DRAIN, host);
    assertEquals(1, host.output.size());
  }

  @Test(timeout = 15000)
  public void exampleRetriesAndCounts() throws Exception {
    for (var order : List.of("ordered", "unordered")) {
      var host = new FakeHost();
      host.add(1000, 1, 1);
      host.add(2000, 2, 2);
      Worker.run(
          Runner.capture(AsyncLookups.class.getName(), "2", order, "0", "2", "1"), DRAIN, host);
      assertEquals(List.of("+I[1, a, 4]", "+I[2, a, 4]"), host.values(AsyncLookups.ENRICHED));
      assertEquals(List.of("+I[a, 1, 1]", "+I[a, 2, 2]"), host.values(AsyncLookups.COUNTED));
    }
  }

  private static FakeHost rows(int n) {
    var host = new FakeHost();
    var changes = new ArrayList<FakeHost.Change>();
    for (int i = 1; i <= n; i++) changes.add(FakeHost.change(i, "a", 2, i, 1000, 1));
    host.cuts.add(new FakeHost.Batch(1001L, Map.of("events", changes)));
    return host;
  }

  static class Reverse implements AsyncFunction<Row, Row> {
    private transient ResultFuture<Row> first;

    public void asyncInvoke(Row row, ResultFuture<Row> result) {
      if ((long) row.getField(0) == 1) first = result;
      else {
        result.complete(List.of(Row.of(2L)));
        first.complete(List.of(Row.of(1L)));
      }
    }
  }

  @Test(timeout = 10000)
  public void orderedAndUnordered() throws Exception {
    for (boolean ordered : List.of(true, false)) {
      var host = rows(2);
      Worker.run(plan(1, ordered, new Reverse(), 2, 5000), READY, host);
      assertEquals(
          ordered ? List.of("+I[1]", "+I[2]") : List.of("+I[2]", "+I[1]"), host.values(OUT));
    }
  }

  static class Fallback implements AsyncFunction<Row, Row> {
    private transient boolean full;

    public void asyncInvoke(Row row, ResultFuture<Row> result) {
      assertFalse(full);
      full = true;
    }

    public void timeout(Row row, ResultFuture<Row> result) {
      full = false;
      result.complete(List.of(Row.of(row.getField(0))));
    }
  }

  @Test(timeout = 10000)
  public void capacityWaitsForTimeoutOnLane() throws Exception {
    var host = rows(3);
    Worker.run(plan(1, true, new Fallback(), 1, 20), DRAIN, host);
    assertEquals(List.of("+I[1]", "+I[2]", "+I[3]"), host.values(OUT));
    var failed = rows(2);
    assertThrows(
        IllegalStateException.class,
        () -> Worker.run(plan(1, false, PENDING, 1, 20), READY, failed));
    assertEquals(0, failed.commits);
  }

  private static Plan marks(int width, boolean ordered, boolean pending) {
    var env = environment();
    env.setParallelism(width);
    var input = timed(env, "events");
    AsyncFunction<Row, Row> fn = pending ? PENDING : IMMEDIATE;
    var stream =
        ordered
            ? AsyncDataStream.orderedWait(input, fn, 60, TimeUnit.SECONDS, 50)
            : AsyncDataStream.unorderedWait(input, fn, 60, TimeUnit.SECONDS, 50);
    stream
        .returns(ONE)
        .uid("lookup")
        .keyBy(r -> 1, Types.INT)
        .process(new ReadMark(), ONE)
        .uid("marks")
        .sinkTo(OUT);
    return new Plan(env.getStreamGraph());
  }

  @Test(timeout = 15000)
  public void rescaleQueuesRecordsBeforeRestoredMarks() throws Exception {
    for (boolean ordered : List.of(true, false)) {
      var host = rows(8);
      Worker.run(marks(1, ordered, true), READY, host);
      host.empty(2000);
      Worker.run(marks(3, ordered, true), READY, host);
      host.empty(3000);
      Worker.run(marks(1, ordered, false), DRAIN, host);
      assertEquals(Collections.nCopies(8, "+I[" + Long.MIN_VALUE + "]"), host.values(OUT));
      host.add(4000, 9, 9);
      Worker.run(marks(1, ordered, false), DRAIN, host);
      assertEquals("+I[8]", host.values(OUT).get(8));
    }
  }

  @Test(timeout = 15000)
  public void unchangedWidthPreservesWatermarkFences() throws Exception {
    for (boolean ordered : List.of(true, false)) {
      var host = rows(3);
      Worker.run(marks(1, ordered, true), READY, host);
      host.empty(2000);
      Worker.run(marks(1, ordered, false), DRAIN, host);
      assertEquals(List.of("+I[" + Long.MIN_VALUE + "]", "+I[1]", "+I[2]"), host.values(OUT));
    }
  }

  @Test(timeout = 15000)
  public void crashesAcrossChunksAndRescale() throws Exception {
    for (boolean ordered : List.of(true, false)) {
      var host = rows(9);
      host.failure = FakeHost.Failure.AFTER;
      assertThrows(
          FakeHost.Crash.class,
          () -> Worker.run(plan(1, ordered, PENDING, 10, 60000), OPTIONS, host, 3));
      assertTrue(host.output.isEmpty());
      host.failure = FakeHost.Failure.BEFORE;
      assertThrows(
          FakeHost.Crash.class,
          () -> Worker.run(plan(2, ordered, IMMEDIATE, 1, 60000), DRAIN, host, 3));
      assertTrue(host.output.isEmpty());
      host.failure = FakeHost.Failure.AFTER;
      assertThrows(
          FakeHost.Crash.class,
          () -> Worker.run(plan(2, ordered, IMMEDIATE, 1, 60000), DRAIN, host, 3));
      host.failure = FakeHost.Failure.NONE;
      Worker.run(plan(1, ordered, IMMEDIATE, 1, 60000), DRAIN, host, 3);
      assertEquals(
          List.of("+I[1]", "+I[2]", "+I[3]", "+I[4]", "+I[5]", "+I[6]", "+I[7]", "+I[8]", "+I[9]"),
          host.values(OUT).stream().sorted().toList());
    }
  }

  @org.junit.Before
  public void resetCall() {
    Controlled.call = new CompletableFuture<>();
  }

  static class Controlled extends RichAsyncFunction<Row, Row> {
    static volatile CompletableFuture<ResultFuture<Row>> call = new CompletableFuture<>();
    static final AtomicInteger closes = new AtomicInteger();

    public void asyncInvoke(Row row, ResultFuture<Row> next) {
      call.complete(next);
    }

    public void close() {
      closes.incrementAndGet();
    }
  }

  @Test(timeout = 10000)
  public void idleTimeoutWakesBlockedReaderAndClosesFunction() throws Exception {
    var host =
        new FakeHost() {
          public Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout) {
            if (from == null) return super.follow(sources, from, at, layout);
            return new Cursor(Map.of()) {
              public void awaitInputOr(CompletableFuture<?> commit, CompletableFuture<?> failure)
                  throws Exception {
                failure.get(5, TimeUnit.SECONDS);
              }

              public Frame next() {
                throw new AssertionError("No input");
              }

              public void close() {}
            };
          }
        };
    host.add(1000, 1, 1);
    Worker.run(plan(1, true, PENDING, 1, 60000), READY, host);
    Controlled.closes.set(0);
    var error =
        assertThrows(
            IllegalStateException.class,
            () -> Worker.run(plan(1, true, new Controlled(), 1, 50), READY, host));
    Throwable cause = error;
    while (cause.getCause() != null) cause = cause.getCause();
    assertTrue(cause.toString(), cause instanceof TimeoutException);
    assertEquals(1, Controlled.closes.get());
    Controlled.call.get(5, TimeUnit.SECONDS).complete(List.of(Row.of(1L)));
    assertTrue(host.output.isEmpty());
  }

  @Test(timeout = 10000)
  public void externalFailureWakesFullQueue() throws Exception {

    var host = rows(2);
    var future =
        Controlled.call.thenAcceptAsync(
            result -> result.completeExceptionally(new IllegalArgumentException("bad lookup")));
    assertThrows(
        IllegalStateException.class,
        () -> Worker.run(plan(1, true, new Controlled(), 1, 60000), DRAIN, host));
    future.get();
    assertEquals(0, host.last);
  }

  static final OutputTag<Row> SIDE = new OutputTag<>("side", ONE);

  static class Split extends ProcessFunction<Row, Row> {
    public void processElement(Row row, Context context, Collector<Row> out) {
      context.output(SIDE, row);
    }
  }

  @Test(timeout = 10000)
  public void emptyCutPublishesIdleCompletionThroughTwoStages() throws Exception {
    var host =
        new FakeHost() {
          public long commit(CommitBody body) throws Exception {
            long at = super.commit(body);
            if (at == 1000) {
              assertTrue(output.isEmpty());
              Controlled.call.get(5, TimeUnit.SECONDS).complete(List.of(Row.of(1L)));
              throw new HttpHost.Retry(new java.io.IOException("lost reply"));
            }
            return at;
          }
        };
    host.add(1000, 1, 10);
    host.empty(2000);
    var env = environment();
    var first =
        AsyncDataStream.orderedWait(
                WindowSums.source("events").stream(env), new Controlled(), 60, TimeUnit.SECONDS, 1)
            .returns(ONE)
            .uid("first");
    AsyncDataStream.unorderedWait(first, IMMEDIATE, 60, TimeUnit.SECONDS, 1)
        .returns(ONE)
        .uid("second")
        .process(new Split(), ONE)
        .uid("split")
        .getSideOutput(SIDE)
        .sinkTo(OUT);
    Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host);
    assertEquals(List.of("+I[1]"), host.values(OUT));
    assertEquals(2000, host.output.get(0).at());
  }

  @Test(timeout = 10000)
  @SuppressWarnings("unchecked")
  public void retryBackoffCannotOutliveTimeout() throws Exception {
    var env = environment();
    var input = WindowSums.source("events").stream(env);
    var retry =
        new FixedDelayRetryStrategyBuilder<Row>(1, 60000)
            .ifResult(RetryPredicates.EMPTY_RESULT_PREDICATE)
            .build();
    AsyncDataStream.unorderedWaitWithRetry(
            input,
            new AsyncFunction<Row, Row>() {
              public void asyncInvoke(Row row, ResultFuture<Row> result) {
                result.complete(List.of());
              }

              public void timeout(Row row, ResultFuture<Row> result) {
                result.complete(List.of(Row.of(-1L)));
              }
            },
            50,
            TimeUnit.MILLISECONDS,
            1,
            retry)
        .returns(ONE)
        .uid("retry")
        .sinkTo(OUT);
    var host = rows(2);
    Worker.run(new Plan(env.getStreamGraph()), DRAIN, host);
    assertEquals(List.of("+I[-1]", "+I[-1]"), host.values(OUT));
  }

  @Test(timeout = 60000)
  public void matchesFlink() throws Exception {
    for (boolean ordered : List.of(true, false)) {
      var local = StreamExecutionEnvironment.createLocalEnvironment(1);
      var events = local.fromData(List.of(Row.of(1L), Row.of(2L)), ONE);
      var reference =
          ordered
              ? AsyncDataStream.orderedWait(events, new Reverse(), 10, TimeUnit.SECONDS, 2)
              : AsyncDataStream.unorderedWait(events, new Reverse(), 10, TimeUnit.SECONDS, 2);
      reference.returns(ONE).sinkTo(new Comparison.Collect());
      Comparison.results.clear();
      local.execute("async reference");
      var host = rows(2);
      Worker.run(plan(1, ordered, new Reverse(), 2, 5000), DRAIN, host);
      assertEquals(Comparison.results, host.values(OUT));
    }
  }

  // Send one checkpoint to the parent, then stall before the reply with the call still outstanding.
  public static void main(String[] args) throws Exception {
    var host =
        new FakeHost() {
          public long commit(CommitBody body) throws Exception {
            var frame = body.frames().get(0).get().get(0);
            System.out.println(
                frame.events() + " " + Base64.getEncoder().encodeToString(frame.message()));
            return new CompletableFuture<Long>().get(30, TimeUnit.SECONDS);
          }
        };
    host.add(1000, 1, 1);
    Worker.run(plan(1, true, new Controlled(), 1, 60000), READY, host);
  }

  @Test(timeout = 30000)
  public void killBeforeAcknowledgementWithOutstandingCall() throws Exception {
    var child =
        new ProcessBuilder(
                System.getProperty("java.home") + "/bin/java",
                "-cp",
                System.getProperty("java.class.path"),
                AsyncIoTest.class.getName())
            .redirectError(ProcessBuilder.Redirect.INHERIT)
            .start();
    var host = rows(1);
    try (var input = child.inputReader()) {
      var line = input.readLine().split(" ");
      var frame =
          new CommitBody.Frame(Base64.getDecoder().decode(line[1]), Integer.parseInt(line[0]));
      host.commit(
          new CommitBody(
              host.status(),
              new Host.Position(1000, "pending"),
              "worker",
              List.of(CompletableFuture.completedFuture(List.of(frame)))));
      assertTrue(host.output.isEmpty());
      assertTrue(child.isAlive());
    } finally {
      child.destroyForcibly();
      assertTrue(child.waitFor(5, TimeUnit.SECONDS));
    }
    host.empty(2000);
    Worker.run(plan(2, true, IMMEDIATE, 1, 60000), DRAIN, host);
    assertEquals(List.of("+I[1]"), host.values(OUT));
  }

  @Test(timeout = 10000)
  public void failedCommitWakesAdmissionInNextGroup() throws Exception {
    var host =
        new FakeHost() {
          public long commit(CommitBody body) throws Exception {
            if (body.attempt().at() != 2000) return super.commit(body);
            Controlled.call.get(5, TimeUnit.SECONDS);
            throw new HttpHost.Retry(new java.io.IOException("lost commit"));
          }
        };
    host.pipeline = true;
    host.empty(1000);
    host.empty(2000);
    host.cuts.add(
        new FakeHost.Batch(
            3001L, Map.of("events", List.of(FakeHost.change(1, "a", 2, 1, 3000, 2)))));
    assertThrows(
        HttpHost.Retry.class,
        () -> Worker.run(plan(1, true, new Controlled(), 1, 60000), READY, host));
    assertTrue(Controlled.call.isDone());
    assertEquals(1000, host.last);
  }
}
