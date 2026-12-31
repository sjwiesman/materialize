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
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.*;

final class HttpHost implements Host {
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

  private HttpRequest.Builder request(String path) {
    return HttpRequest.newBuilder(URI.create(url + path))
        .header("Authorization", "Bearer " + token)
        .header("Content-Type", "application/json");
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
    if (code >= 500) throw new Retry(new IOException("Host " + code + " " + body));
    if (code / 100 != 2) throw new IllegalStateException("Host " + code + " " + body);
  }

  private String call(String method, String path, Object body) throws Exception {
    var content =
        body instanceof CommitBody commit
            ? HttpRequest.BodyPublishers.ofByteArrays(commit)
            : body == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(body));
    var response =
        send(
            request(path).timeout(Duration.ofMinutes(2)).method(method, content).build(),
            HttpResponse.BodyHandlers.ofString(UTF_8));
    if ((response.statusCode() == 409 || response.statusCode() == 410) && path.equals("/events"))
      throw new Retry(new IOException("Commit conflict or expired hold: " + response.statusCode()));
    if (response.statusCode() == 409 && path.equals("/program"))
      throw new IllegalStateException(
          "Incompatible manifest. Check --state-table or install the split state layout in a fresh"
              + " runtime");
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

  public long start(Map<String, Object> manifest) throws Exception {
    call("PUT", "/program", manifest);
    while (true) {
      var upper = responseTree(call("GET", "/status", null)).at("/running/upper");
      if (upper.isNull()) throw new IllegalStateException("Host finished");
      if (upper.isIntegralNumber() && upper.longValue() > 0) return upper.longValue() - 1;
      Thread.sleep(200);
    }
  }

  byte[] encode(Query query) throws IOException {
    var out = new Wire(512 + query.keys().size() * 128);
    out.ascii("{\"program\":");
    out.writeBytes(json.writeValueAsBytes(query.program()));
    out.ascii(",\"inputs\":{\"index\":");
    out.writeBytes(json.writeValueAsBytes(query.index()));
    out.ascii("},\"at\":");
    out.number(query.at());
    out.ascii(",\"params\":{");
    if (!query.keys().isEmpty()) {
      out.ascii("\"wanted\":[");
      for (int i = 0; i < query.keys().size(); i++) {
        if (i != 0) out.write(',');
        out.ascii("[\"");
        out.ascii(query.keys().get(i));
        out.ascii("\",\"tuple()\"]");
      }
      out.write(']');
    }
    out.ascii("}}");
    return out.toByteArray();
  }

  public List<Found> query(Query query) throws Exception {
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
      try {
        return decode(json, response.body(), query.at());
      } catch (IOException e) {
        throw new Retry(e);
      }
    }
  }

  private record Answer(Long at, Map<String, List<Found>> outputs) {}

  static List<Found> decode(ObjectMapper mapper, byte[] bytes, long at) throws IOException {
    var answer = mapper.readValue(bytes, Answer.class);
    if (answer.at() == null || answer.at() != at)
      throw new IllegalStateException("Wrong query time");
    var rows = answer.outputs().get("found");
    if (rows == null) throw new IllegalStateException("Missing query result");
    return rows;
  }

  public long now() throws Exception {
    return responseTree(call("GET", "/now", null)).required("now").longValue();
  }

  public Cursor follow(Set<String> inputs, Long from, Long at) throws Exception {
    String path =
        "/changes?inputs="
            + URLEncoder.encode(String.join(",", inputs), UTF_8)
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
    var reader = new BufferedReader(new InputStreamReader(response.body(), UTF_8));
    return new Cursor() {
      private final ExecutorService readerThread = Executors.newSingleThreadExecutor();
      private CompletableFuture<Cut> pending = readAhead();

      private CompletableFuture<Cut> readAhead() {
        return CompletableFuture.supplyAsync(
            () -> {
              try {
                return read();
              } catch (IOException e) {
                throw new CompletionException(e);
              }
            },
            readerThread);
      }

      public void awaitInputOr(CompletableFuture<?> commit) throws Exception {
        CompletableFuture.anyOf(pending, commit).handle((r, e) -> null).get();
      }

      public boolean ready() {
        return pending.isDone();
      }

      public Cut next() throws Exception {
        try {
          Cut cut = pending.get();
          pending = readAhead();
          return cut;
        } catch (ExecutionException e) {
          if (e.getCause() instanceof Exception cause) throw cause;
          throw e;
        }
      }

      private Cut read() throws IOException {
        String line;
        try {
          line = reader.readLine();
        } catch (IOException e) {
          throw new Retry(e);
        }
        if (line == null) throw new Retry(new EOFException("Change stream ended"));
        try {
          return json.readValue(line, Cut.class);
        } catch (
            org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.io.JsonEOFException e) {
          throw new Retry(e);
        }
      }

      public void close() throws IOException {
        readerThread.shutdownNow();
        response.body().close();
      }
    };
  }

  public long commit(long after, long at, List<Event> events) throws Exception {
    var body = new CommitBody(json, after, at, events);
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
