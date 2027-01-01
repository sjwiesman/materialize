// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.*;

import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

public class HttpHostTest {
  @Test
  public void fatalExitDoesNotWaitForUnfinishedRequest() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var received = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    server.createContext(
        "/hold",
        exchange -> {
          try (exchange) {
            exchange.getRequestBody().readAllBytes();
            received.countDown();
            release.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    server.start();
    var executor = Executors.newFixedThreadPool(2);
    try {
      var fatal = new IllegalStateException("fatal worker failure");
      var runner =
          executor.submit(
              () -> {
                try (var host =
                    new HttpHost("http://127.0.0.1:" + server.getAddress().getPort(), "test")) {
                  executor.submit(
                      () -> {
                        host.hold(1, "worker");
                        return null;
                      });
                  assertTrue(received.await(5, TimeUnit.SECONDS));
                  throw fatal;
                }
              });
      var failure = assertThrows(ExecutionException.class, () -> runner.get(7, TimeUnit.SECONDS));
      assertSame(fatal, failure.getCause());
    } finally {
      release.countDown();
      executor.shutdownNow();
      server.stop(0);
    }
  }

  @Test
  public void streamedRequestAndStatusCodes() throws Exception {
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var requests = new LinkedBlockingQueue<String>();
    var bytes = new LinkedBlockingQueue<byte[]>();
    var code = new AtomicInteger(200);
    var header = new CountDownLatch(1);
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            var uri = exchange.getRequestURI();
            requests.add(exchange.getRequestMethod() + " " + uri);
            var body = exchange.getRequestBody();
            if (uri.getPath().equals("/events")) {
              var in = new DataInputStream(body);
              int length = Integer.reverseBytes(in.readInt());
              var message = new byte[length];
              // readNBytes can wait for the next HTTP chunk after filling the buffer.
              in.readFully(message);
              bytes.add(message);
              header.countDown();
            }
            bytes.add(body.readAllBytes());
            byte[] result =
                switch (uri.getPath()) {
                  case "/inputs" ->
                      "{\"a\":{\"columns\":[{\"name\":\"x\",\"nullable\":true},{\"name\":\"y\",\"nullable\":true}]},\"s\":{\"columns\":[{\"name\":\"id\",\"nullable\":false}]}}"
                          .getBytes(UTF_8);
                  case "/changes" -> HexFormat.of().parseHex("03000000012a0003000000012a00");
                  case "/status" ->
                      code.get() == 202
                          ? "{}".getBytes(UTF_8)
                          : "{\"running\":{\"upper\":40,\"committed\":{\"at\":41,\"id\":\"prev\"}}}"
                              .getBytes(UTF_8);
                  default -> "{\"committed\":42}".getBytes(UTF_8);
                };
            exchange.sendResponseHeaders(code.get(), result.length);
            exchange.getResponseBody().write(result);
          }
        });
    server.start();
    var executor = Executors.newSingleThreadExecutor();
    var frame = new CompletableFuture<List<CommitBody.Frame>>();
    try (var host = new HttpHost("http://127.0.0.1:" + server.getAddress().getPort(), "test")) {
      var after = host.status();
      assertEquals(new Host.Position(41, "prev"), after);
      assertEquals("GET /status", requests.remove());
      bytes.remove();
      host.hold(41, "worker");
      assertEquals("POST /hold", requests.remove());
      var json = new ObjectMapper();
      assertEquals(
          json.readTree("{\"at\":41,\"holder\":\"worker\"}"), json.readTree(bytes.remove()));
      var source = new MzSource("s", new Column("id", "bigint")).by(1);
      var whole = new MzSource("a", new Column("x", "text"), new Column("y", "bigint"));
      var sources = List.of(source, whole);
      assertTrue(Host.Layout.of(2, List.of(whole)).by().isEmpty());
      try (var cursor = host.follow(sources, 42L, null, Host.Layout.of(2, sources))) {
        assertEquals(42L, (long) cursor.next().decode().upper());
        assertEquals(42L, (long) cursor.next().decode().upper());
      }
      assertEquals("GET /inputs", requests.remove());
      bytes.remove();
      assertEquals("GET /changes?inputs=a%2Cs&frames=2&by=2,1&from=42", requests.remove());
      bytes.remove();
      var body = new CommitBody(after, new Host.Position(42, "next"), "worker", List.of(frame));
      var sent = executor.submit(() -> host.commit(body));
      try {
        assertTrue(header.await(5, TimeUnit.SECONDS));
        assertFalse(sent.isDone());
      } finally {
        frame.complete(CommitBody.encode(41, 42, List.of()));
      }
      assertEquals(42L, (long) sent.get(5, TimeUnit.SECONDS));
      assertEquals("POST /events", requests.remove());
      var in = new Wire.Reader(bytes.remove());
      assertEquals(42, in.uint());
      assertTrue(in.flag());
      assertEquals(41, in.uint());
      assertEquals("prev", in.text());
      assertEquals("next", in.text());
      assertEquals(0, in.uint());
      assertTrue(in.flag());
      assertEquals(41, in.uint());
      assertEquals("worker", in.text());
      in.end();
      assertArrayEquals(
          HexFormat.of().parseHex("02000000000000000000010000000000000000000000"), bytes.remove());
      code.set(202);
      var pending = executor.submit(host::status);
      try {
        var failure =
            assertThrows(ExecutionException.class, () -> pending.get(2, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof HttpHost.Retry);
      } finally {
        pending.cancel(true);
      }
      for (int status : List.of(409, 429, 413, 422)) {
        code.set(status);
        if (status == 409 || status == 429)
          assertThrows(HttpHost.Retry.class, () -> host.commit(body));
        else assertThrows(IllegalStateException.class, () -> host.commit(body));
      }
    } finally {
      executor.shutdownNow();
      server.stop(0);
    }
  }
}
