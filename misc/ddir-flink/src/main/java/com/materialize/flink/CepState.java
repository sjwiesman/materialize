// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static org.apache.flink.cep.configuration.CEPCacheOptions.*;

import java.lang.reflect.*;
import java.util.List;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.cep.nfa.sharedbuffer.SharedBuffer;
import org.apache.flink.cep.operator.CepOperator;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.operators.StreamTaskStateInitializer;

final class CepState {
  private Throwable failure;

  static void configure(Configuration job, Configuration config) {
    for (var option :
        List.of(CEP_SHARED_BUFFER_EVENT_CACHE_SLOTS, CEP_SHARED_BUFFER_ENTRY_CACHE_SLOTS))
      config.set(option, job.get(option));
  }

  void initialize(CepOperator<?, ?, ?> operator, StreamTaskStateInitializer initializer)
      throws Exception {
    SharedBuffer<?> buffer;
    try {
      operator.initializeState(initializer);
    } finally {
      // The statistics timer owns a non-daemon thread. Initialization can fail
      // after allocating it, and a throwing user close skips Flink's cancellation.
      buffer = FlinkInternals.get(operator, "partialMatches");
      if (buffer != null) buffer.releaseCacheStatisticsTimer();
    }
    guard(buffer, "eventsBuffer");
    guard(buffer, "entries");
  }

  // Flink's SIZE eviction listeners log and swallow MapState.put failures.
  // Remember the first failure even if CEP continues producing matches.
  private void guard(SharedBuffer<?> buffer, String name) throws Exception {
    var field = FlinkInternals.field(buffer, name);
    var state = field.get(buffer);
    field.set(
        buffer,
        Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {MapState.class},
            (proxy, method, args) -> {
              try {
                return method.invoke(state, args);
              } catch (Throwable e) {
                Throwable cause = e instanceof InvocationTargetException ? e.getCause() : e;
                if (failure == null) failure = cause;
                throw cause;
              }
            }));
  }

  void check() {
    if (failure != null) throw new IllegalStateException("CEP shared buffer state failed", failure);
  }
}
