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

  record Position(long at, String id) {}

  // Prefixes follow the same sorted input names as /changes, even on snapshot resume.
  record Layout(int frames, List<Integer> by) {
    static Layout of(int frames, Collection<MzSource> sources) {
      if (sources.stream().noneMatch(s -> s.by > 0)) return new Layout(frames, List.of());
      var prefixes =
          sources.stream()
              .sorted(Comparator.comparing(s -> s.name))
              .map(s -> s.by == 0 ? s.columns.size() : s.by)
              .toList();
      return new Layout(frames, prefixes);
    }

    public Layout {
      by = List.copyOf(by);
      if (frames < 1 || by.stream().anyMatch(n -> n <= 0))
        throw new IllegalArgumentException("Invalid frame layout");
    }
  }

  interface Frame {
    Cut decode() throws Exception;
  }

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

    public void awaitInputOr(CompletableFuture<?> commit, CompletableFuture<?> failure)
        throws Exception {
      if (commit != null) awaitInputOr(CompletableFuture.anyOf(commit, failure));
    }

    abstract Frame next() throws Exception;

    public abstract void close() throws Exception;
  }

  Position start(Map<String, Object> manifest) throws Exception;

  List<Queries.Row> query(Query query) throws Exception;

  long now() throws Exception;

  Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout) throws Exception;

  Position status() throws Exception;

  void hold(long at, String holder) throws Exception;

  long commit(CommitBody body) throws Exception;
}
