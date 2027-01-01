// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.Serializable;
import java.nio.ByteBuffer;
import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.streaming.runtime.operators.TimestampsAndWatermarksOperator;
import org.apache.flink.util.InstantiationUtil;

final class GeneratorState {
  private final TimestampsAndWatermarksOperator<?> operator;
  private final String uid;
  private final WatermarksWithIdleness<?> wrapper;
  private final Object emitter;
  private final StepClock clock;

  // Flink's strategy decorators are package-private.
  private static final Class<?> ASSIGNER =
      WatermarkStrategy.noWatermarks().withTimestampAssigner((row, time) -> time).getClass();
  private static final Class<?> IDLENESS =
      WatermarkStrategy.noWatermarks().withIdleness(java.time.Duration.ofSeconds(1)).getClass();

  static boolean withIdleness(WatermarkStrategy<?> strategy) {
    while (strategy.getClass() == ASSIGNER) strategy = FlinkInternals.get(strategy, "baseStrategy");
    return strategy.getClass() == IDLENESS;
  }

  GeneratorState(
      TimestampsAndWatermarksOperator<?> operator, String uid, StateRows old, StepClock clock)
      throws Exception {
    this.operator = operator;
    this.uid = uid;
    this.clock = clock;
    WatermarkStrategy<?> strategy = FlinkInternals.get(operator, "watermarkStrategy");
    if (strategy.getAlignmentParameters().isEnabled())
      throw new IllegalArgumentException("Source throttling requires a watermark coordinator");
    emitter = FlinkInternals.get(operator, "wmOutput");
    Object outer = FlinkInternals.get(operator, "watermarkGenerator");
    wrapper = outer instanceof WatermarksWithIdleness<?> w ? w : null;
    if (wrapper != null && (long) FlinkInternals.get(operator, "watermarkInterval") <= 0)
      throw new IllegalArgumentException(
          "withIdleness requires a positive watermark interval on " + uid);
    var generator = generator();
    if (!(generator.getClass() == BoundedOutOfOrdernessWatermarks.class
        || generator.getClass() == AscendingTimestampsWatermarks.class
        || generator instanceof NoWatermarksGenerator
        || generator instanceof Serializable))
      throw new IllegalArgumentException(
          "Use built-in or serializable watermark generators on " + uid);
    if (generator instanceof Serializable) InstantiationUtil.serializeObject(generator);
    byte[] saved = old.get(uid, "generator");
    if (saved == null) return;
    if (!generator.getClass().getName().equals(new String(old.get(uid, "generator class"), UTF_8)))
      throw new IllegalStateException("Changed watermark generator for " + uid);
    // Opening a timestamp operator schedules a fresh interval, which can postpone the next tick
    // past a late record.
    clock.restoreDeadline(operator, ByteBuffer.wrap(old.get(uid, "deadline")).getLong());
    if (generator instanceof Serializable) {
      Object restored = InstantiationUtil.deserializeObject(saved, getClass().getClassLoader());
      if (restored.getClass() != generator.getClass())
        throw new IllegalStateException("Changed watermark generator for " + uid);
      if (wrapper == null)
        FlinkInternals.field(operator, "watermarkGenerator").set(operator, restored);
      else FlinkInternals.field(wrapper, "watermarks").set(wrapper, restored);
    } else if (!(generator instanceof NoWatermarksGenerator)) {
      FlinkInternals.field(generator, "maxTimestamp")
          .setLong(generator, ByteBuffer.wrap(saved).getLong());
    }
    byte[] idle = old.get(uid, "idleness");
    if (idle != null && wrapper == null)
      throw new IllegalStateException("Removed idleness on " + uid);
    if (idle != null && old.get(uid, "redistributed") == null) {
      var buf = ByteBuffer.wrap(idle);
      if (buf.get() != 1) throw new IllegalStateException("Unknown idleness version");
      Object timer = FlinkInternals.get(wrapper, "idlenessTimer");
      for (var field : COUNTERS) FlinkInternals.field(timer, field).setLong(timer, buf.getLong());
      FlinkInternals.field(wrapper, "isIdleNow").setBoolean(wrapper, buf.get() != 0);
      FlinkInternals.field(wrapper, "isActivityReported").setBoolean(wrapper, buf.get() != 0);
      FlinkInternals.field(emitter, "idle").setBoolean(emitter, buf.get() != 0);
    }
    FlinkInternals.field(emitter, "currentWatermark")
        .setLong(emitter, ByteBuffer.wrap(old.get(uid, "emitted")).getLong());
  }

  private static final String[] COUNTERS = {"counter", "lastCounter", "startOfInactivityNanos"};

  boolean idle() {
    return FlinkInternals.get(emitter, "idle");
  }

  boolean tracksIdle() {
    return wrapper != null;
  }

  private Object generator() {
    return wrapper == null
        ? FlinkInternals.get(operator, "watermarkGenerator")
        : FlinkInternals.get(wrapper, "watermarks");
  }

  long emitted() {
    return FlinkInternals.get(emitter, "currentWatermark");
  }

  void save(StateRows rows) throws Exception {
    if (wrapper != null) {
      var buf = ByteBuffer.allocate(28).put((byte) 1);
      Object timer = FlinkInternals.get(wrapper, "idlenessTimer");
      for (var field : COUNTERS) buf.putLong((long) FlinkInternals.get(timer, field));
      for (var field : new String[] {"isIdleNow", "isActivityReported"})
        buf.put((byte) ((boolean) FlinkInternals.get(wrapper, field) ? 1 : 0));
      buf.put((byte) (idle() ? 1 : 0));
      rows.put(uid, "idleness", buf.array());
    }
    Object generator = generator();
    if (generator instanceof Serializable) rows.put(uid, "custom generator", StateRows.number(1));
    rows.put(uid, "deadline", StateRows.number(clock.deadline(operator)));
    rows.put(uid, "generator class", generator.getClass().getName().getBytes(UTF_8));
    if (generator instanceof Serializable)
      rows.put(uid, "generator", InstantiationUtil.serializeObject(generator));
    else
      rows.put(
          uid,
          "generator",
          StateRows.number(
              generator instanceof NoWatermarksGenerator
                  ? Long.MIN_VALUE
                  : (long) FlinkInternals.get(generator, "maxTimestamp")));
    rows.put(uid, "emitted", StateRows.number(emitted()));
  }
}
