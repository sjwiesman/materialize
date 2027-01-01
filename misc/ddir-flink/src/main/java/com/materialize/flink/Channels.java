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
import org.apache.flink.runtime.event.WatermarkEvent;
import org.apache.flink.streaming.api.operators.Output;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.*;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.OutputTag;

class Channels implements Output<StreamRecord<Object>> {
  interface Target {
    void record(StreamRecord<?> record) throws Exception;

    void watermark(Watermark mark) throws Exception;

    void status(WatermarkStatus status) throws Exception;
  }

  record Link(OutputTag<?> tag, Target target) {}

  final List<Link> links = new ArrayList<>();

  public void collect(StreamRecord<Object> record) {
    collect(null, record);
  }

  public <X> void collect(OutputTag<X> tag, StreamRecord<X> record) {
    try {
      for (var link : links) if (Objects.equals(link.tag, tag)) link.target.record(record);
    } catch (Exception e) {
      throw new IllegalStateException("Record delivery failed", e);
    }
  }

  boolean holding;

  public void emitWatermark(Watermark mark) {
    if (holding) return;
    try {
      for (var link : links) link.target.watermark(mark);
    } catch (Exception e) {
      throw new IllegalStateException("Watermark delivery failed", e);
    }
  }

  public void emitWatermarkStatus(WatermarkStatus s) {
    if (holding) return;
    try {
      for (var link : links) link.target.status(s);
    } catch (Exception e) {
      throw new IllegalStateException("Status delivery failed", e);
    }
  }

  public void emitLatencyMarker(LatencyMarker marker) {}

  public void emitRecordAttributes(RecordAttributes a) {}

  public void emitWatermark(WatermarkEvent w) {
    throw new UnsupportedOperationException("Generalized watermarks");
  }

  public void close() {}
}
