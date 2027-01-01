// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.nio.ByteBuffer;
import java.util.*;
import org.apache.flink.api.common.eventtime.IndexedCombinedWatermarkStatus;
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.streaming.api.operators.*;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.io.PushingAsyncDataInput;
import org.apache.flink.streaming.runtime.streamrecord.*;
import org.apache.flink.streaming.runtime.watermarkstatus.*;

// Run the valves at enqueue time so timer reads see status-only advances before execution.
final class WatermarkInputs {
  private final Stage stage;
  private final Port[] ports;
  private final int[] port, channel;
  private final boolean[] idle;
  private final long[] marks;
  private final IndexedCombinedWatermarkStatus combined;
  private boolean restoring = true;

  WatermarkInputs(Stage stage, int[] port, long[] marks) {
    this.stage = stage;
    this.port = port;
    this.marks = marks;
    idle = new boolean[port.length];
    channel = new int[port.length];
    ports = new Port[Arrays.stream(port).max().orElseThrow()];
    combined = IndexedCombinedWatermarkStatus.forInputsCount(ports.length);
    int[] counts = new int[ports.length];
    for (int i = 0; i < port.length; i++) channel[i] = counts[port[i] - 1]++;
    for (int i = 0; i < ports.length; i++) ports[i] = new Port(i, counts[i]);
  }

  long watermark() {
    return combined.getCombinedWatermark();
  }

  boolean idle() {
    return combined.isIdle();
  }

  void mark(int i, Watermark wm) throws Exception {
    if (idle[i] || wm.getTimestamp() <= marks[i]) return;
    marks[i] = wm.getTimestamp();
    var p = ports[port[i] - 1];
    p.valve.inputWatermark(wm, channel[i], p);
  }

  void status(int i, WatermarkStatus status) throws Exception {
    idle[i] = status.isIdle();
    var p = ports[port[i] - 1];
    p.valve.inputWatermarkStatus(status, channel[i], p);
  }

  private final class Port implements PushingAsyncDataInput.DataOutput<Object> {
    final int index;
    final StatusWatermarkValve valve;
    long last = Long.MIN_VALUE;
    boolean inactive;

    Port(int index, int count) {
      this.index = index;
      valve = new StatusWatermarkValve(count);
    }

    public void emitWatermark(Watermark wm) {
      last = wm.getTimestamp();
      if (restoring) return;
      combined.updateWatermark(index, last);
      stage.enqueue(() -> stage.watermark(index + 1, wm));
    }

    public void emitWatermarkStatus(WatermarkStatus status) {
      inactive = status.isIdle();
      if (restoring) return;
      combined.updateStatus(index, inactive);
      stage.enqueue(() -> stage.status(index + 1, status));
    }

    public void emitRecord(StreamRecord<Object> record) {
      throw new UnsupportedOperationException();
    }

    public void emitLatencyMarker(LatencyMarker marker) {
      throw new UnsupportedOperationException();
    }

    public void emitWatermark(WatermarkEvent event) {
      throw new UnsupportedOperationException();
    }

    public void emitRecordAttributes(RecordAttributes attributes) {
      throw new UnsupportedOperationException();
    }
  }

  byte[] save() {
    var buf = ByteBuffer.allocate(10 + 8 * ports.length + idle.length);
    buf.put((byte) 1).put((byte) ports.length).putLong(watermark());
    for (var p : ports) buf.putLong(p.last);
    for (var b : idle) buf.put((byte) (b ? 1 : 0));
    return buf.array();
  }

  static byte[] rescale(List<byte[]> saved, int channels) {
    int count = saved.get(0)[1];
    var result = ByteBuffer.allocate(10 + 8 * count + channels);
    result.put((byte) 1).put((byte) count);
    for (int i = 0; i <= count; i++) {
      long minimum = Long.MAX_VALUE;
      for (var bytes : saved)
        minimum = Math.min(minimum, ByteBuffer.wrap(bytes).getLong(2 + 8 * i));
      result.putLong(minimum);
    }
    return result.array();
  }

  void restore(StateRows old, String uid, StreamOperator<?> operator, boolean replay)
      throws Exception {
    byte[] saved = old.get(uid, "valves");
    byte[] times = old.get(uid, "watermarks");
    boolean reset = old.get(uid, "reset valves") != null;
    if (times != null && times.length != marks.length * 8)
      throw new IllegalStateException("Changed input channels for " + uid);
    var raw = times == null ? null : ByteBuffer.wrap(times).asLongBuffer();
    long floor = Long.MIN_VALUE;
    if (saved != null) {
      var buf = ByteBuffer.wrap(saved);
      if (buf.get() != 1
          || buf.get() != ports.length
          || buf.remaining() != 8 * (1 + ports.length) + idle.length)
        throw new IllegalStateException("Incompatible input valve state for " + uid);
      floor = buf.getLong();
      long[] last = new long[ports.length];
      for (int i = 0; i < last.length; i++) last[i] = buf.getLong();
      // New channels start aligned at the saved port minimum. Higher marks can
      // advance timers, so deliver them through the normal queue after restore.
      for (int i = 0; i < marks.length; i++)
        mark(i, new Watermark(reset ? last[port[i] - 1] : raw.get(i)));
      restoreStatuses(buf, last);
    } else if (raw != null) {
      for (int i = 0; i < marks.length; i++) mark(i, new Watermark(raw.get(i)));
    }
    restoreOperator(operator, replay, floor);
    restoring = false;
    if (reset) for (int i = 0; i < marks.length; i++) mark(i, new Watermark(raw.get(i)));
  }

  private void restoreStatuses(ByteBuffer buf, long[] last) throws Exception {
    for (int i = 0; i < idle.length; i++) if (buf.get() != 0) status(i, WatermarkStatus.IDLE);
    // A channel reactivated behind the last output stays excluded until it catches up.
    for (int i = 0; i < idle.length; i++) {
      var p = ports[port[i] - 1];
      if (!idle[i] && marks[i] < last[p.index]) {
        status(i, WatermarkStatus.IDLE);
        FlinkInternals.field(p.valve, "lastOutputWatermark").setLong(p.valve, last[p.index]);
        status(i, WatermarkStatus.ACTIVE);
      }
    }
    for (var p : ports) {
      p.last = last[p.index];
      FlinkInternals.field(p.valve, "lastOutputWatermark").setLong(p.valve, p.last);
    }
  }

  private void restoreOperator(StreamOperator<?> operator, boolean replay, long floor)
      throws Exception {
    for (var p : ports) {
      combined.updateWatermark(p.index, p.last);
      if (replay && p.last > Long.MIN_VALUE) stage.watermark(p.index + 1, new Watermark(p.last));
    }
    for (var p : ports)
      if (p.inactive) {
        combined.updateStatus(p.index, true);
        stage.status(p.index + 1, WatermarkStatus.IDLE);
      }
    if (floor > watermark()) {
      // Both ports can be active again while one is behind the combined watermark.
      setFloor(combined, floor);
      setFloor(FlinkInternals.get(operator, "combinedWatermark"), floor);
      ((AbstractStreamOperator<?>) operator).processWatermark(new Watermark(floor));
    }
  }

  private static void setFloor(IndexedCombinedWatermarkStatus status, long time) throws Exception {
    Object state = FlinkInternals.get(status, "combinedWatermarkStatus");
    FlinkInternals.field(state, "combinedWatermark").setLong(state, time);
  }
}
