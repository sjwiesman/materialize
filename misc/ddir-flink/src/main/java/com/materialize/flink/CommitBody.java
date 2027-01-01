// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.nio.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

record CommitBody(
    Host.Position after,
    Host.Position attempt,
    String holder,
    List<CompletableFuture<List<Frame>>> frames)
    implements Iterable<byte[]> {
  record Frame(byte[] message, int events) {}

  private static ByteBuffer buffer(int size) {
    return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
  }

  private byte[] header() {
    var out = new Wire(160);
    out.uint(attempt.at());
    out.some(after.at());
    out.text(after.id());
    out.text(attempt.id());
    out.uint(0);
    out.some(after.at());
    out.text(holder);
    return out.message();
  }

  private static final int MAX_NAMES = 4096;

  static List<Frame> encode(long after, long at, List<Host.Event> events) {
    var frames = new ArrayList<Frame>();
    var names = new LinkedHashMap<String, Integer>();
    int start = 0;
    for (int i = 0; i < events.size(); i++) {
      String name = events.get(i).input();
      if (names.size() == MAX_NAMES && !names.containsKey(name)) {
        frames.add(encode(after, at, events.subList(start, i), names));
        start = i;
        names.clear();
      }
      names.putIfAbsent(name, names.size());
    }
    frames.add(encode(after, at, events.subList(start, events.size()), names));
    return frames;
  }

  private static Frame encode(
      long after, long at, List<Host.Event> events, Map<String, Integer> names) {
    var out = new Wire(Math.max(256, Math.multiplyExact(16, events.size())));
    out.uint(names.size());
    names.keySet().forEach(out::text);
    out.uint(events.size());
    for (var e : events) {
      if (e.at() <= after || e.at() > at)
        throw new IllegalArgumentException("Event outside commit interval");
      out.uint(names.get(e.input()));
      out.uint(e.at() == at ? 0 : Math.incrementExact(at - e.at()));
      out.integer(e.diff());
      out.bytes(e.key().data);
      out.bytes(e.val().data);
    }
    return new Frame(out.message(), events.size());
  }

  public Iterator<byte[]> iterator() {
    return new Iterator<>() {
      final Iterator<CompletableFuture<List<Frame>>> lanes = frames.iterator();
      Iterator<Frame> current = Collections.emptyIterator();
      boolean started, finished;
      int sent;
      long count;

      public boolean hasNext() {
        return !finished;
      }

      public byte[] next() {
        if (finished) throw new NoSuchElementException();
        if (!started) {
          started = true;
          return header();
        }
        while (!current.hasNext() && lanes.hasNext()) current = lanes.next().join().iterator();
        if (!current.hasNext()) {
          finished = true;
          return buffer(16).putInt(0).putInt(sent).putLong(count).array();
        }
        Frame frame = current.next();
        sent++;
        count = Math.addExact(count, frame.events);
        return frame.message;
      }
    };
  }
}
