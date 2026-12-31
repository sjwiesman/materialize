// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import java.io.*;
import java.util.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

record CommitBody(ObjectMapper json, long after, long at, List<Host.Event> events)
    implements Iterable<byte[]> {
  public Iterator<byte[]> iterator() {
    return new Iterator<>() {
      final Wire buffer = new Wire(65536);
      final Map<String, byte[]> labels = new HashMap<>();
      int index;

      public boolean hasNext() {
        return index >= 0;
      }

      private byte[] label(String name) {
        try {
          return json.writeValueAsBytes(name);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }

      private void event(Host.Event e) {
        buffer.ascii("{\"input\":");
        buffer.writeBytes(labels.computeIfAbsent(e.input(), this::label));
        buffer.ascii(",\"key\":\"");
        var row = e.state();
        if (row == null) {
          buffer.writeBytes(e.sink().data);
        } else {
          buffer.ascii(row.key().prefix());
          buffer.write(',');
          buffer.list(row.key().bytes());
          buffer.ascii(")\",\"val\":\"tuple(");
          buffer.list(row.sub().data);
          buffer.write(',');
          buffer.list(row.value());
          buffer.write(')');
        }
        buffer.write('"');
        if (e.diff() != 1) {
          buffer.ascii(",\"diff\":");
          buffer.number(e.diff());
        }
        if (e.at() != at) {
          buffer.ascii(",\"at\":");
          buffer.number(e.at());
        }
        buffer.write('}');
      }

      public byte[] next() {
        if (!hasNext()) throw new NoSuchElementException();
        buffer.reset();
        if (index == 0) {
          buffer.ascii("{\"after\":");
          buffer.number(after);
          buffer.ascii(",\"hold\":");
          buffer.number(after);
          buffer.ascii(",\"at\":");
          buffer.number(at);
          buffer.ascii(",\"events\":[");
        }
        while (index < events.size() && buffer.size() < 65536) {
          if (index > 0) buffer.write(',');
          event(events.get(index++));
        }
        if (index == events.size()) {
          buffer.ascii("]}");
          index = -1;
        }
        return buffer.toByteArray();
      }
    };
  }
}
