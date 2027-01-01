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
import java.util.concurrent.atomic.*;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.streaming.api.operators.async.AsyncWaitOperator;
import org.apache.flink.streaming.api.operators.async.queue.StreamElementQueue;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.*;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.clock.SystemClock;
import org.apache.flink.util.function.ThrowingRunnable;

final class AsyncIo implements AutoCloseable {
  final CompletableFuture<Throwable> failure = new CompletableFuture<>();
  private final ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1);
  private final boolean drain;
  private volatile boolean closed;

  AsyncIo(boolean drain) {
    this.drain = drain;
    timers.setRemoveOnCancelPolicy(true);
  }

  void check() {
    Throwable cause = failure.getNow(null);
    if (cause != null) throw new IllegalStateException("Async stage failed", cause);
  }

  public void close() {
    closed = true;
    timers.shutdownNow();
  }

  final class Mailbox extends Channels implements MailboxExecutor, ProcessingTimeService {
    private final Executor lane;
    private final TypeSerializer<Object> serializer;
    private final List<StreamElement> buffered = new ArrayList<>();
    private final AtomicBoolean scheduled = new AtomicBoolean();
    private volatile boolean idle = true;
    private MailboxExecutor delegate;
    private StreamElementQueue<?> queue;
    private Set<?> delayed;
    private boolean pendingIdle;

    // Flink queues watermarks but passes statuses straight through. Excluding this channel
    // before the queue drains could make a pending result late.
    public void emitWatermarkStatus(WatermarkStatus status) {
      // A replay can complete with no output before the downstream links are wired.
      pendingIdle = status.isIdle() && (links.isEmpty() || !queue.isEmpty() || !buffered.isEmpty());
      if (!pendingIdle) super.emitWatermarkStatus(status);
    }

    @SuppressWarnings("unchecked")
    Mailbox(Executor lane, TypeSerializer<?> serializer) {
      this.lane = lane;
      this.serializer = (TypeSerializer<Object>) serializer.duplicate();
    }

    void fail(Throwable cause) {
      if (!closed) failure.complete(new IllegalStateException("Async function failed", cause));
    }

    Mailbox bind(MailboxExecutor executor) {
      delegate = executor;
      failure.thenRun(() -> executor.execute(() -> {}, "Wake blocked async admission"));
      return this;
    }

    void opened(AsyncWaitOperator<?, ?> operator) {
      queue = FlinkInternals.get(operator, "queue");
      delayed = FlinkInternals.get(operator, "inFlightDelayRetryHandlers");
      drainReady();
    }

    // Replay and idle mail may emit before links exist or while another stage owns the pipes.
    public void collect(StreamRecord<Object> record) {
      if (idle) buffered.add(record.copy(serializer.copy(record.getValue())));
      else super.collect(record);
    }

    public void emitWatermark(Watermark mark) {
      if (idle) buffered.add(mark);
      else super.emitWatermark(mark);
    }

    void begin() {
      idle = false;
      for (var item : buffered) {
        if (item.isRecord()) super.collect(item.asRecord());
        else super.emitWatermark(item.asWatermark());
      }
      buffered.clear();
      drainReady();
      if (pendingIdle) releaseIdle();
    }

    void finish() throws InterruptedException {
      drainReady();
      while (drain && !queue.isEmpty()) this.yield();
      if (pendingIdle) releaseIdle();
    }

    private void releaseIdle() {
      if (queue.isEmpty() && buffered.isEmpty()) {
        super.emitWatermarkStatus(WatermarkStatus.IDLE);
        pendingIdle = false;
      }
    }

    // An emission after downstream execution but before snapshot would lose the result.
    void saved() {
      idle = true;
      drainReady();
    }

    private void drainReady() {
      while (tryYield()) {}
      // Flink 2.4 retains timed-out retries here solely for endInput, which we never call.
      if (delayed != null) delayed.clear();
    }

    public void execute(
        MailOptions options,
        ThrowingRunnable<? extends Exception> mail,
        String description,
        Object... args) {
      if (closed || failure.isDone()) return;
      try {
        delegate.execute(options, mail, description, args);
        if (idle && scheduled.compareAndSet(false, true)) {
          lane.execute(
              () -> {
                scheduled.set(false);
                if (!idle || closed || failure.isDone()) return;
                try {
                  drainReady();
                } catch (Throwable e) {
                  failure.complete(e);
                }
              });
        }
      } catch (RejectedExecutionException e) {
        if (!closed) failure.complete(e);
      }
    }

    public void yield() throws InterruptedException {
      check();
      delegate.yield();
      check();
    }

    public boolean tryYield() {
      check();
      return delegate.tryYield();
    }

    public boolean shouldInterrupt() {
      return failure.isDone() || delegate.shouldInterrupt();
    }

    public SystemClock getClock() {
      return SystemClock.getInstance();
    }

    public ScheduledFuture<?> registerTimer(long time, ProcessingTimeCallback callback) {
      return timers.schedule(
          () -> execute(() -> callback.onProcessingTime(time), "Async timeout or retry"),
          time - getCurrentProcessingTime(),
          TimeUnit.MILLISECONDS);
    }

    public ScheduledFuture<?> scheduleAtFixedRate(
        ProcessingTimeCallback callback, long delay, long period) {
      throw new UnsupportedOperationException("Periodic async timer");
    }

    public ScheduledFuture<?> scheduleWithFixedDelay(
        ProcessingTimeCallback callback, long delay, long period) {
      throw new UnsupportedOperationException("Periodic async timer");
    }

    public CompletableFuture<Void> quiesce() {
      return CompletableFuture.completedFuture(null);
    }
  }
}
