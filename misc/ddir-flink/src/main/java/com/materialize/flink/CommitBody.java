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

record CommitBody(long after, long at, List<Host.Event> events) implements Iterable<byte[]> {
  public Iterator<byte[]> iterator() {
    return new Iterator<>() {
      final Wire buffer = new Wire(65536);
      final Map<String, Integer> names = new TreeMap<>();
      int index = -1;

      public boolean hasNext() {
        return index < events.size();
      }

      private void header() {
        buffer.uint(at);
        buffer.some(after);
        buffer.uint(0);
        buffer.some(after);
        for (var event : events) names.put(event.input(), 0);
        buffer.uint(names.size());
        int id = 0;
        for (var entry : names.entrySet()) {
          entry.setValue(id++);
          buffer.text(entry.getKey());
        }
        buffer.uint(events.size());
      }

      private void event(Host.Event e) {
        if (e.at() > at) throw new IllegalArgumentException("Event after commit");
        buffer.uint(names.get(e.input()));
        buffer.uint(e.at() == at ? 0 : Math.addExact(at - e.at(), 1));
        buffer.integer(e.diff());
        buffer.bytes(e.key().data);
        buffer.bytes(e.val().data);
      }

      public byte[] next() {
        if (!hasNext()) throw new NoSuchElementException();
        buffer.reset();
        if (index < 0) {
          header();
          index = 0;
        }
        while (index < events.size() && buffer.size() < 65536) event(events.get(index++));
        return buffer.toByteArray();
      }
    };
  }
}
