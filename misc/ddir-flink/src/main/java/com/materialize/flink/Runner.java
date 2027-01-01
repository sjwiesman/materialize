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
import org.apache.flink.configuration.*;
import org.apache.flink.core.execution.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamGraph;

public final class Runner implements PipelineExecutorFactory {
  // Stop execute() before it waits on a JobClient. Runner owns the captured graph's lifetime.
  private static final ThreadLocal<StreamGraph> captured = new ThreadLocal<>();

  public String getName() {
    return "materialize";
  }

  public boolean isCompatibleWith(Configuration c) {
    return getName().equals(c.get(DeploymentOptions.TARGET));
  }

  public PipelineExecutor getExecutor(Configuration c) {
    return (pipeline, config, loader) -> {
      captured.set((StreamGraph) pipeline);
      return CompletableFuture.failedFuture(new Captured());
    };
  }

  private static final class Captured extends Exception {}

  private static final class Context extends StreamExecutionEnvironment {
    static void install() {
      initializeContextEnvironment(
          config -> {
            var c = new Configuration(config);
            c.set(DeploymentOptions.TARGET, "materialize");
            var env = new StreamExecutionEnvironment(c);
            env.setParallelism(1);
            return env;
          });
    }

    static void remove() {
      resetContextEnvironment();
    }
  }

  static Plan capture(String main, String... args) throws Exception {
    captured.remove();
    Context.install();
    try {
      Class.forName(main).getMethod("main", String[].class).invoke(null, (Object) args);
    } catch (java.lang.reflect.InvocationTargetException e) {
      Throwable cause = e;
      while (cause != null && !(cause instanceof Captured)) cause = cause.getCause();
      if (cause == null) throw e;
    } finally {
      Context.remove();
    }
    var graph = captured.get();
    captured.remove();
    if (graph == null) throw new IllegalArgumentException("Expected env.execute() in " + main);
    return new Plan(graph);
  }

  public static void main(String[] args) throws Exception {
    String schema = "public", job = "job";
    boolean existing = true, allowRemoved = false, asyncDrain = false;
    long cacheMb = Worker.DEFAULT_CACHE_MB;
    int i = 0;
    while (i < args.length && args[i].startsWith("--")) {
      switch (args[i++]) {
        case "--schema" -> schema = args[i++];
        case "--cache-mb" -> cacheMb = Long.parseLong(args[i++]);
        case "--async-drain" -> asyncDrain = true;
        case "--job" -> job = args[i++];
        case "--new-only" -> existing = false;
        case "--allow-removed" -> allowRemoved = true;
        default -> throw new IllegalArgumentException("Unknown option " + args[i - 1]);
      }
    }
    if (i == args.length) throw new IllegalArgumentException("Expected job main class");
    var plan = capture(args[i], Arrays.copyOfRange(args, i + 1, args.length));
    var options = new Worker.Options(schema, job, existing, allowRemoved, cacheMb, asyncDrain);
    try (var host =
        new HttpHost(
            System.getenv("MZ_DDIR_RUNTIME_URL"), System.getenv("MZ_DDIR_RUNTIME_TOKEN"))) {
      while (true) {
        try {
          Worker.run(plan, options, host);
          return;
        } catch (HttpHost.Retry e) {
          System.err.println("Recovering from " + e.getCause());
          Thread.sleep(1000);
        }
      }
    }
  }
}
