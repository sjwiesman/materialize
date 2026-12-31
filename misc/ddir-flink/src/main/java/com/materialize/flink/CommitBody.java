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
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

record CommitBody(ObjectMapper json, long after, long at, List<Host.Event> events)
    implements Iterable<byte[]> {
  public Iterator<byte[]> iterator() {
    return new Iterator<>() {
      final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      JsonGenerator writer;
      int index;

      public boolean hasNext() {
        return writer == null || !writer.isClosed();
      }

      public byte[] next() {
        if (!hasNext()) throw new NoSuchElementException();
        try {
          buffer.reset();
          if (writer == null) {
            writer = json.createGenerator(buffer);
            writer.writeStartObject();
            writer.writeNumberField("after", after);
            writer.writeNumberField("at", at);
            writer.writeArrayFieldStart("events");
          }
          while (index < events.size() && buffer.size() < 65536)
            writer.writeObject(events.get(index++));
          if (index == events.size()) {
            writer.writeEndArray();
            writer.writeEndObject();
            writer.close();
          } else writer.flush();
          return buffer.toByteArray();
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    };
  }
}
