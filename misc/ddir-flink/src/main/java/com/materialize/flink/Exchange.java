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
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.api.graph.*;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.partitioner.*;
import org.apache.flink.streaming.runtime.streamrecord.*;
import org.apache.flink.streaming.runtime.watermarkstatus.WatermarkStatus;
import org.apache.flink.util.InstantiationUtil;

@SuppressWarnings({"unchecked", "rawtypes"})
final class Exchange implements Channels.Target {
  record Channel(int edge, int producer, int width) {
    static byte[] layout(Channel[] channels) {
      var buffer = ByteBuffer.allocate(12 * channels.length);
      for (var channel : channels)
        buffer.putInt(channel.edge).putInt(channel.producer).putInt(channel.width);
      return buffer.array();
    }

    static Channel read(ByteBuffer buffer) {
      return new Channel(buffer.getInt(), buffer.getInt(), buffer.getInt());
    }
  }

  // Local delivery can start state prefetch immediately. Cross-thread pipes drain after the
  // barrier.
  static final class Pipe {
    final Channel channel;
    final boolean local;
    final List<StreamElement> pending = new ArrayList<>();
    Channels.Target target;

    Pipe(Channel channel, boolean local) {
      this.channel = channel;
      this.local = local;
    }

    void send(StreamElement item) throws Exception {
      if (!local) pending.add(item);
      else deliver(item);
    }

    private void deliver(StreamElement item) throws Exception {
      if (item.isRecord()) target.record(item.asRecord());
      else if (item.isWatermarkStatus()) target.status(item.asWatermarkStatus());
      else target.watermark(item.asWatermark());
    }

    void drain() throws Exception {
      for (var item : pending) deliver(item);
      pending.clear();
    }
  }

  private final StreamPartitioner partitioner;
  private final TypeSerializer serializer;
  private final SerializationDelegate<StreamRecord<?>> delegate = new SerializationDelegate<>(null);
  private final List<Pipe> channels = new ArrayList<>();
  private final boolean owned;

  Exchange(
      StreamEdge edge,
      StreamNode target,
      int index,
      int producer,
      int producers,
      boolean owned,
      List<List<Pipe>> inputs)
      throws Exception {
    this.owned = owned;
    int port = edge.getTypeNumber() == 2 ? 1 : 0;
    serializer = target.getTypeSerializersIn()[port].duplicate();
    partitioner = InstantiationUtil.clone(edge.getPartitioner());
    if (partitioner instanceof ConfigurableStreamPartitioner configurable)
      configurable.configure(Plan.max(target));
    int consumers = target.getParallelism();
    int first = 0, end = consumers;
    if (partitioner.isPointwise()) {
      if (producers >= consumers) {
        first = (int) ((long) producer * consumers / producers);
        end = first + 1;
      } else {
        first = (int) (((long) producer * consumers + producers - 1) / producers);
        end = (int) (((long) (producer + 1) * consumers + producers - 1) / producers);
      }
    }
    for (int i = first; i < end; i++) {
      Pipe pipe = new Pipe(new Channel(index, producer, producers), producer == i);
      channels.add(pipe);
      inputs.get(i).add(pipe);
    }
    partitioner.setup(channels.size());
  }

  private void send(Pipe pipe, StreamRecord record) throws Exception {
    pipe.send(
        owned && !partitioner.isBroadcast()
            ? record
            : record.copy(serializer.copy(record.getValue())));
  }

  public void record(StreamRecord<?> record) throws Exception {
    if (partitioner.isBroadcast()) {
      for (var pipe : channels) send(pipe, record);
    } else {
      delegate.setInstance(record);
      send(channels.get(partitioner.selectChannel(delegate)), record);
    }
  }

  public void status(WatermarkStatus status) throws Exception {
    for (var channel : channels) channel.send(status);
  }

  public void watermark(Watermark mark) throws Exception {
    for (var channel : channels) channel.send(mark);
  }
}
