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

interface Host {
  record Event(String input, String key, String val, long diff, Long at) {
    Event(String input, String key, String val, long diff) {
      this(input, key, val, diff, null);
    }

    Event timed(long time) {
      return new Event(input, key, val, diff, time);
    }
  }

  record Found(String key, String val, long diff) {}

  record Query(
      String program,
      Map<String, String> inputs,
      Map<String, List<List<String>>> params,
      long at) {}

  record Change(String key, String val, long time, long diff) {}

  record Cut(Long upper, Map<String, List<Change>> changes) {}

  interface Cursor extends AutoCloseable {
    default boolean ready() {
      return false;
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
