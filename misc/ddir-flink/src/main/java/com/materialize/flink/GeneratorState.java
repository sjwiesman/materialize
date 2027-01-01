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
  private final StepClock clock;

  GeneratorState(
      TimestampsAndWatermarksOperator<?> operator, String uid, StateRows old, StepClock clock)
      throws Exception {
    this.operator = operator;
    this.uid = uid;
    this.clock = clock;
    WatermarkStrategy<?> strategy = FlinkInternals.get(operator, "watermarkStrategy");
    if (strategy.getAlignmentParameters().isEnabled())
      throw new IllegalArgumentException("Source throttling requires a watermark coordinator");
    var generator = generator();
    if (!(generator.getClass() == BoundedOutOfOrdernessWatermarks.class
        || generator.getClass() == AscendingTimestampsWatermarks.class
        || generator instanceof Serializable))
      throw new IllegalArgumentException(
          "Use bounded, monotonic or serializable watermark generators on " + uid);
    if (generator instanceof Serializable) InstantiationUtil.serializeObject(generator);
    byte[] saved = old.get(uid, "generator");
    if (saved == null) return;
    if (!generator.getClass().getName().equals(new String(old.get(uid, "generator class"), UTF_8)))
      throw new IllegalStateException("Changed watermark generator for " + uid);
    // Opening a timestamp operator schedules a fresh interval, which can postpone the next tick
    // past a late record.
    clock.restoreDeadline(operator, ByteBuffer.wrap(old.get(uid, "deadline")).getLong());
    if (!(generator instanceof Serializable)) {
      FlinkInternals.field(generator, "maxTimestamp")
          .setLong(generator, ByteBuffer.wrap(saved).getLong());
    } else {
      Object restored = InstantiationUtil.deserializeObject(saved, getClass().getClassLoader());
      if (restored.getClass() != generator.getClass())
        throw new IllegalStateException("Changed watermark generator for " + uid);
      FlinkInternals.field(operator, "watermarkGenerator").set(operator, restored);
    }
    Object emitter = FlinkInternals.get(operator, "wmOutput");
    FlinkInternals.field(emitter, "currentWatermark")
        .setLong(emitter, ByteBuffer.wrap(old.get(uid, "emitted")).getLong());
  }

  private Object generator() {
    return FlinkInternals.get(operator, "watermarkGenerator");
  }

  long emitted() {
    return FlinkInternals.get(FlinkInternals.get(operator, "wmOutput"), "currentWatermark");
  }

  void save(StateRows rows) throws Exception {
    Object generator = generator();
    if (generator instanceof Serializable) rows.put(uid, "custom generator", StateRows.number(1));
    rows.put(uid, "deadline", StateRows.number(clock.deadline(operator)));
    rows.put(uid, "generator class", generator.getClass().getName().getBytes(UTF_8));
    rows.put(
        uid,
        "generator",
        !(generator instanceof Serializable)
            ? StateRows.number(FlinkInternals.get(generator, "maxTimestamp"))
            : InstantiationUtil.serializeObject(generator));
    rows.put(uid, "emitted", StateRows.number(emitted()));
  }
}
