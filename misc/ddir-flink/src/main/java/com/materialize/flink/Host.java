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

interface Host {
  record Event(String input, Bytes key, Bytes val, long diff, long at) {
    Event timed(long time) {
      return new Event(input, key, val, diff, time);
    }

    long estimate() {
      return 128L + key.data.length + val.data.length;
    }
  }

  record Query(String program, String index, List<Bytes> keys, long at) {}

  record Cut(Long upper, Map<String, List<Input>> changes) {}

  abstract class Cursor implements AutoCloseable {
    final Map<String, Input.Decoder> decoders;

    Cursor(Map<String, Input.Decoder> decoders) {
      this.decoders = decoders;
    }

    public boolean ready() {
      return false;
    }

    public void awaitInputOr(CompletableFuture<?> commit) throws Exception {
      commit.handle((result, error) -> null).get();
    }

    abstract Cut next() throws Exception;

    public abstract void close() throws Exception;
  }

  long start(Map<String, Object> manifest) throws Exception;

  List<Queries.Row> query(Query query) throws Exception;

  long now() throws Exception;

  Cursor follow(Collection<MzSource> sources, Long from, Long at) throws Exception;

  long commit(long after, long at, List<Event> events) throws Exception;
}
