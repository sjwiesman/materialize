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
import org.apache.flink.streaming.runtime.tasks.TimerService;
import org.apache.flink.util.clock.Clock;

final class StepClock extends Clock implements TimerService {
  private long now;
  private long sequence;
  private boolean stopped;
  private final PriorityQueue<Alarm> alarms = new PriorityQueue<>();

  StepClock(long now) {
    this.now = now;
  }

  public Clock getClock() {
    return this;
  }

  public long absoluteTimeMillis() {
    return now;
  }

  public long relativeTimeMillis() {
    return now;
  }

  public long relativeTimeNanos() {
    return TimeUnit.MILLISECONDS.toNanos(now);
  }

  private final class Alarm extends FutureTask<Void> implements ScheduledFuture<Void> {
    final long time;
    final ProcessingTimeCallback callback;
    final long index = sequence++;

    Alarm(long time, ProcessingTimeCallback callback) {
      super(
          () -> {
            callback.onProcessingTime(time);
            return null;
          });
      this.time = time;
      this.callback = callback;
    }

    public long getDelay(TimeUnit unit) {
      return unit.convert(time - now, TimeUnit.MILLISECONDS);
    }

    public int compareTo(Delayed other) {
      Alarm alarm = (Alarm) other;
      int cmp = Long.compare(time, alarm.time);
      return cmp == 0 ? Long.compare(index, alarm.index) : cmp;
    }
  }

  public ScheduledFuture<?> registerTimer(long time, ProcessingTimeCallback callback) {
    Alarm alarm = new Alarm(time, callback);
    alarms.add(alarm);
    return alarm;
  }

  long deadline(ProcessingTimeCallback callback) {
    return alarms.stream()
        .filter(a -> a.callback == callback && !a.isCancelled())
        .mapToLong(a -> a.time)
        .findFirst()
        .orElse(Long.MAX_VALUE);
  }

  void restoreDeadline(ProcessingTimeCallback callback, long time) {
    alarms.removeIf(a -> a.callback == callback);
    if (time != Long.MAX_VALUE) registerTimer(time, callback);
  }

  void advance(long time) throws Exception {
    if (time < now) throw new IllegalStateException("Processing time moved backwards");
    now = time;
    while (!alarms.isEmpty() && alarms.peek().time <= now) {
      Alarm next = alarms.remove();
      if (!next.isCancelled()) {
        next.run();
        next.get();
      }
    }
  }

  public ScheduledFuture<?> scheduleAtFixedRate(
      ProcessingTimeCallback callback, long delay, long period) {
    throw new UnsupportedOperationException("Periodic processing task");
  }

  public ScheduledFuture<?> scheduleWithFixedDelay(
      ProcessingTimeCallback callback, long delay, long period) {
    throw new UnsupportedOperationException("Periodic processing task");
  }

  public boolean isTerminated() {
    return stopped;
  }

  public void shutdownService() {
    stopped = true;
    alarms.clear();
  }

  public boolean shutdownServiceUninterruptible(long timeout) {
    shutdownService();
    return true;
  }

  public CompletableFuture<Void> quiesce() {
    shutdownService();
    return CompletableFuture.completedFuture(null);
  }
}
