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

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*;

final class HttpHost implements Host, AutoCloseable {
  static final class Retry extends IOException {
    Retry(IOException cause) {
      super(cause);
    }
  }

  private final ObjectMapper json = new ObjectMapper();
  private final HttpClient client =
      HttpClient.newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(10))
          .build();
  private final String url, token;

  HttpHost(String url, String token) {
    this.url = Objects.requireNonNull(url, "MZ_DDIR_RUNTIME_URL").replaceFirst("/$", "");
    this.token = Objects.requireNonNull(token, "MZ_DDIR_RUNTIME_TOKEN");
  }

  public void close() throws Exception {
    // close() can wait forever for a stalled exchange. We compile against Java 17,
    // and the container's JDK provides shutdownNow() starting in Java 21.
    if (Runtime.version().feature() >= 21) HttpClient.class.getMethod("shutdownNow").invoke(client);
  }

  private HttpRequest.Builder request(String path) {
    return HttpRequest.newBuilder(URI.create(url + path))
        .header("Authorization", "Bearer " + token)
        .header(
            "Content-Type",
            path.equals("/events") || path.equals("/query")
                ? "application/octet-stream"
                : "application/json");
  }

  private <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
      throws Exception {
    try {
      return client.send(request, handler);
    } catch (IOException e) {
      throw new Retry(e);
    }
  }

  private void check(int code, String body) throws Retry {
    if (code >= 500 || code == 429) throw new Retry(new IOException("Host " + code + " " + body));
    if (code / 100 != 2) throw new IllegalStateException("Host " + code + " " + body);
  }

  // Pulling the next frame on the HTTP thread can block the header behind its encoder.
  private static HttpRequest.BodyPublisher events(CommitBody commit) {
    return HttpRequest.BodyPublishers.fromPublisher(
        subscriber -> {
          var publisher = new SubmissionPublisher<ByteBuffer>(ForkJoinPool.commonPool(), 1);
          publisher.subscribe(subscriber);
          CompletableFuture.runAsync(
              () -> {
                try {
                  for (var message : commit) {
                    if (!publisher.hasSubscribers()) break;
                    publisher.submit(ByteBuffer.wrap(message));
                  }
                  publisher.close();
                } catch (Throwable e) {
                  publisher.closeExceptionally(e);
                }
              });
        });
  }

  private String call(String method, String path, Object body) throws Exception {
    var content =
        body instanceof CommitBody commit
            ? events(commit)
            : body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body));
    var response =
        send(
            request(path).timeout(Duration.ofMinutes(2)).method(method, content).build(),
            HttpResponse.BodyHandlers.ofString(UTF_8));
    if ((response.statusCode() == 409 || response.statusCode() == 410)
        && (path.equals("/events") || path.equals("/hold")))
      throw new Retry(new IOException("Commit conflict or expired hold: " + response.statusCode()));
    if (response.statusCode() == 409 && path.equals("/program"))
      throw new IllegalStateException(
          "Incompatible manifest. Binary state requires a fresh runtime");
    check(response.statusCode(), response.body());
    return response.body();
  }

  private JsonNode responseTree(String body) throws Retry {
    try {
      return json.readTree(body);
    } catch (IOException e) {
      throw new Retry(e);
    }
  }

  public Position start(Map<String, Object> manifest) throws Exception {
    call("PUT", "/program", manifest);
    return status();
  }

  public Position status() throws Exception {
    // Bound the entire response, including a host that stops after sending headers.
    var pending =
        client.sendAsync(
            request("/status").GET().build(), HttpResponse.BodyHandlers.ofString(UTF_8));
    HttpResponse<String> response;
    try {
      response = pending.get(10, TimeUnit.SECONDS);
    } catch (ExecutionException | TimeoutException e) {
      throw new Retry(new IOException("Unable to determine commit position", e));
    } finally {
      pending.cancel(true);
    }
    check(response.statusCode(), response.body());
    var running = responseTree(response.body()).path("running");
    var upper = running.path("upper");
    if (upper.isNull()) throw new IllegalStateException("Host finished");
    if (!upper.isIntegralNumber() || upper.longValue() <= 0)
      throw new Retry(new IOException("Host not ready"));
    var last = running.required("committed");
    if (last.isNull()) return new Position(upper.longValue() - 1, "");
    if (!last.path("at").isIntegralNumber() || !last.path("id").isTextual())
      throw new IllegalStateException("Invalid commit position");
    return new Position(last.get("at").longValue(), last.get("id").textValue());
  }

  public void hold(long at, String holder) throws Exception {
    call("POST", "/hold", Map.of("at", at, "holder", holder));
  }

  static byte[] encode(Query query) {
    var out = new Wire(512 + query.keys().size() * 16);
    out.text(query.program());
    out.uint(1);
    out.text("index");
    out.text(query.index());
    if (query.keys().isEmpty()) out.uint(0);
    else {
      out.uint(1);
      out.text("wanted");
      out.uint(query.keys().size());
      for (var key : query.keys()) {
        out.bytes(key.data);
        out.bytes(Wire.UNIT.data);
      }
    }
    out.some(query.at());
    return out.toByteArray();
  }

  public List<Queries.Row> query(Query query) throws Exception {
    var body = HttpRequest.BodyPublishers.ofByteArray(encode(query));
    long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
    while (true) {
      long remaining = deadline - System.nanoTime();
      if (remaining <= 0) throw new Retry(new IOException("Query still pending at " + query.at()));
      var response =
          send(
              request("/query").timeout(Duration.ofNanos(remaining)).POST(body).build(),
              HttpResponse.BodyHandlers.ofByteArray());
      int code = response.statusCode();
      if (code == 425) {
        Thread.sleep(5);
        continue;
      }
      if (code == 410 || code == 429) throw new Retry(new IOException("Query " + code));
      if (code != 200) check(code, new String(response.body(), UTF_8));
      return decode(response.body(), query);
    }
  }

  static List<Queries.Row> decode(byte[] bytes, Query query) {
    var in = new Wire.Reader(bytes);
    if (in.uint() != query.at()) throw new IllegalStateException("Wrong query time");
    if (in.count() != 1 || !in.text().equals("found"))
      throw new IllegalStateException("Expected one query result named found");
    int n = in.count();
    var rows = new ArrayList<Queries.Row>(n);
    for (int i = 0; i < n; i++) {
      long diff = in.integer();
      if (diff != 1) throw new IllegalStateException("Invalid state multiplicity " + diff);
      rows.add(Queries.parse(in.section(), in.section(), query.program()));
    }
    in.end();
    return rows;
  }

  public long now() throws Exception {
    return responseTree(call("GET", "/now", null)).required("now").longValue();
  }

  static Map<String, Input.Decoder> decoders(Collection<MzSource> sources, JsonNode inputs) {
    var decoders = new TreeMap<String, Input.Decoder>();
    for (var source : sources) {
      // A non-nullable column has no sum lane. Projection preserves its nullability.
      var schema = new HashMap<String, Boolean>();
      for (var column : inputs.required(source.name).required("columns")) {
        var flag = column.required("nullable");
        if (!flag.isBoolean())
          throw new IllegalStateException("Invalid nullability for " + source.name);
        schema.put(column.required("name").asText(), flag.booleanValue());
      }
      boolean[] nullable = new boolean[source.columns.size()];
      for (int i = 0; i < nullable.length; i++) {
        String name = source.columns.get(i).name();
        if (!schema.containsKey(name))
          throw new IllegalStateException("Missing input column " + name);
        nullable[i] = schema.get(name);
      }
      decoders.put(source.name, new Input.Decoder(source, nullable));
    }
    return decoders;
  }

  static Frame frame(DataInputStream reader, Map<String, Input.Decoder> decoders) throws Retry {
    byte[] body;
    try {
      int n = Integer.reverseBytes(reader.readInt());
      if (n < 0) throw new IllegalArgumentException("Change frame exceeds Java array size");
      body = new byte[n];
      reader.readFully(body);
    } catch (IOException e) {
      throw new Retry(e);
    }
    return () -> decodeFrame(body, decoders);
  }

  static Cut decodeFrame(byte[] body, Map<String, Input.Decoder> decoders) {
    var in = new Wire.Reader(body);
    Long upper = in.flag() ? in.uint() : null;
    long base = upper == null ? 0 : upper;
    var changes = new LinkedHashMap<String, List<Input>>();
    for (int collections = in.count(); collections > 0; collections--) {
      String name = in.text();
      var decoder = decoders.get(name);
      if (decoder == null) throw new IllegalStateException("Unknown input " + name);
      int count = in.count();
      var rows = new ArrayList<Input>(count);
      if (changes.put(name, rows) != null)
        throw new IllegalArgumentException("Duplicate input " + name);
      for (int i = 0; i < count; i++) {
        long time = base + in.integer();
        long diff = in.integer();
        var key = new Bytes(in.bytes());
        var val = in.section();
        val.unit();
        val.end();
        rows.add(decoder.decode(time, key, diff));
      }
    }
    in.end();
    return new Cut(upper, changes);
  }

  public Cursor follow(Collection<MzSource> sources, Long from, Long at, Layout layout)
      throws Exception {
    var decoders = decoders(sources, responseTree(call("GET", "/inputs", null)));
    String path =
        "/changes?inputs="
            + URLEncoder.encode(String.join(",", decoders.keySet()), UTF_8)
            + "&frames="
            + layout.frames()
            + (layout.by().isEmpty()
                ? ""
                : "&by="
                    + layout.by().stream()
                        .map(String::valueOf)
                        .collect(java.util.stream.Collectors.joining(",")))
            + (from != null ? "&from=" + from : "&parts=true" + (at == null ? "" : "&at=" + at));
    var response = send(request(path).GET().build(), HttpResponse.BodyHandlers.ofInputStream());
    if (response.statusCode() == 425) {
      response.body().close();
      throw new Retry(new IOException("Snapshot not complete"));
    }
    if (response.statusCode() != 200) {
      try (var body = response.body()) {
        check(response.statusCode(), new String(body.readAllBytes(), UTF_8));
      }
    }
    var reader = new DataInputStream(new BufferedInputStream(response.body()));
    return new Cursor(decoders) {
      private final ExecutorService readerThread = Executors.newSingleThreadExecutor();
      private CompletableFuture<Frame> pending = readAhead();

      private CompletableFuture<Frame> readAhead() {
        return CompletableFuture.supplyAsync(
            () -> {
              try {
                return frame(reader, decoders);
              } catch (IOException e) {
                throw new CompletionException(e);
              }
            },
            readerThread);
      }

      public void awaitInputOr(CompletableFuture<?> commit) throws Exception {
        CompletableFuture.anyOf(pending, commit).handle((r, e) -> null).get();
      }

      public void awaitInputOr(CompletableFuture<?> commit, CompletableFuture<?> failure)
          throws Exception {
        var ready =
            commit == null
                ? CompletableFuture.anyOf(pending, failure)
                : CompletableFuture.anyOf(pending, commit, failure);
        ready.handle((v, e) -> null).get();
      }

      public boolean ready() {
        return pending.isDone();
      }

      public Frame next() throws Exception {
        try {
          Frame cut = pending.get();
          pending = readAhead();
          return cut;
        } catch (ExecutionException e) {
          if (e.getCause() instanceof Exception cause) throw cause;
          throw e;
        }
      }

      public void close() throws IOException {
        readerThread.shutdownNow();
        try {
          response.body().close();
        } finally {
          org.apache.flink.util.ExecutorUtils.gracefulShutdown(5, TimeUnit.SECONDS, readerThread);
        }
      }
    };
  }

  public long commit(CommitBody body) throws Exception {
    String response = call("POST", "/events", body);
    try {
      var result = json.readTree(response);
      if (result == null || !result.path("committed").isIntegralNumber())
        throw new IOException("Missing commit position");
      return result.get("committed").longValue();
    } catch (IOException e) {
      throw new Retry(e);
    }
  }
}
