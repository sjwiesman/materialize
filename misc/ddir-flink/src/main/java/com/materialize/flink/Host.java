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
import java.util.concurrent.CompletableFuture;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonFormat;

interface Host {
  record Event(String input, Bytes sink, Queries.Row state, long diff, long at) {
    Event timed(long time) {
      return new Event(input, sink, state, diff, time);
    }

    long estimate() {
      if (state == null) return 96L + sink.data.length;
      long names =
          state.key().label().meta() == null
              ? 0
              : 12L * (state.key().uid().length() + state.key().name().length());
      return 128L
          + names
          + 3L * (state.key().bytes().length + state.sub().data.length + state.value().length);
    }

    String key() {
      return state == null
          ? new String(sink.data, java.nio.charset.StandardCharsets.US_ASCII)
          : state.key().tuple();
    }

    String val() {
      return state == null ? "tuple()" : state.valueText(input);
    }
  }

  @JsonFormat(shape = JsonFormat.Shape.ARRAY)
  record Found(String key, String val, long diff) {}

  record Query(String program, String index, List<String> keys, long at) {}

  record Change(String key, String val, long time, long diff) {}

  record Cut(Long upper, Map<String, List<Change>> changes) {}

  interface Cursor extends AutoCloseable {
    default boolean ready() {
      return false;
    }

    default void awaitInputOr(CompletableFuture<?> commit) throws Exception {
      commit.handle((result, error) -> null).get();
    }

    Cut next() throws Exception;

    void close() throws Exception;
  }

  long start(Map<String, Object> manifest) throws Exception;

  List<Found> query(Query query) throws Exception;

  long now() throws Exception;

  Cursor follow(Set<String> inputs, Long from, Long at) throws Exception;

  long commit(long after, long at, List<Event> events) throws Exception;
}
