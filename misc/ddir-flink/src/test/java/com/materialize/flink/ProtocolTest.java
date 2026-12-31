// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.WorkerTest.*;
import static org.junit.Assert.*;

import java.util.*;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.types.Row;
import org.junit.Test;

public class ProtocolTest {
  @Test
  public void wireFormat() throws Exception {
    var mapper = new ObjectMapper();
    var plan = Runner.capture(WindowSums.class.getName());
    var manifest = mapper.readTree(mapper.writeValueAsBytes(plan.manifest("derived", true)));
    assertTrue(
        mapper
            .valueToTree(plan.manifest("derived", false))
            .at("/outputs/derived/flink_state")
            .isMissingNode());
    assertEquals("keep", manifest.at("/events/entry").asText());
    assertEquals("events", manifest.get("clock").asText());
    assertEquals("append", manifest.at("/events/running").asText());
    assertEquals("keep", manifest.at("/events/state").asText());
    assertEquals("bytea", manifest.at("/outputs/derived/flink_state/3/1").asText());
    assertEquals("ts", manifest.at("/inputs/events/3/0").asText());
    var cut =
        mapper.readValue(
            """
            {"upper":42,"changes":{"events":[{"key":"tuple(1,list(97),2,0)","val":"tuple()","time":41,"diff":1}]}}
            """,
            Host.Cut.class);
    assertEquals(41, cut.changes().get("events").get(0).time());
    assertEquals("keep", manifest.at("/events/meta").asText());
    assertEquals("subkey", manifest.at("/outputs/derived/flink_state/3/0").asText());
    assertEquals(4, manifest.get("queries").size());
    var event =
        new Queries.Row(
                new Queries.Key("uid", "v", new Bytes(new byte[] {-1})),
                new Bytes(new byte[] {1}),
                new byte[] {0, 2})
            .event("state", 1);
    assertEquals("tuple(list(117,105,100),list(118),list(255))", event.key());
    assertEquals("tuple(list(1),list(0,2))", event.val());
    var http = new HttpHost("http://localhost", "token");
    for (var keys : List.of(List.<String>of(), List.of(event.key(), event.key()))) {
      var query = new Host.Query(Queries.PREFETCH, "flink_state", keys, 41);
      var body = mapper.readTree(http.encode(query));
      assertEquals(41, body.get("at").asLong());
      assertEquals(query.program(), body.get("program").asText());
      assertEquals(query.index(), body.at("/inputs/index").asText());
      if (keys.isEmpty()) assertTrue(body.get("params").isEmpty());
      else
        assertEquals(
            mapper.valueToTree(keys.stream().map(k -> List.of(k, "tuple()")).toList()),
            body.at("/params/wanted"));
    }
    var answer =
        mapper.readTree(
            mapper.writeValueAsBytes(
                Map.of(
                    "at",
                    41,
                    "outputs",
                    Map.of("found", List.of(List.of(event.key(), event.val(), event.diff()))))));
    assertThrows(
        IllegalStateException.class,
        () -> HttpHost.decode(mapper, mapper.writeValueAsBytes(answer), 42));
    var row =
        Queries.parse(
            HttpHost.decode(mapper, mapper.writeValueAsBytes(answer), 41).get(0), Queries.KEY);
    assertEquals(event, row.event("state", 1));
  }

  @Test
  public void bootstrapBeforeInstallAndRepeatedProgress() throws Exception {
    var host = new FakeHost();
    host.last = 100;
    host.add(90, 1, 50);
    host.empty(100);
    host.empty(120);
    var plan = Runner.capture(WindowSums.class.getName());
    Worker.run(plan, OPTIONS, host);
    assertEquals(120, host.last);
    assertEquals(1, host.output.size());
  }

  @Test
  public void nullableTypesAndSignedRows() {
    var sink =
        new MzSink(
            "typed",
            new Column("a", "integer"),
            new Column("b", "text"),
            new Column("c", "bytea"),
            new Column("d", "boolean"),
            new Column("e", "double precision"),
            new Column("f", "bigint"),
            new Column("g", "text"));
    var r = Row.of(-2, "λ", new byte[] {0, -1}, true, 1.25, Long.MAX_VALUE, null);
    r.setKind(org.apache.flink.types.RowKind.UPDATE_BEFORE);
    var event = Ddir.event(sink, r);
    assertEquals(-1, event.diff());
    r.setKind(org.apache.flink.types.RowKind.INSERT);
    assertEquals(r, new Ddir(event.key()).row(sink.columns));
  }

  @Test
  public void retractionsAndOrder() throws Exception {
    for (boolean deletes : new boolean[] {true, false}) {
      var env = environment();
      var source = WindowSums.source("events");
      if (deletes) source.withDeletes();
      source.stream(env).map(r -> Row.ofKind(r.getKind(), r.getField(0)), ONE).sinkTo(OUT);
      var host = new FakeHost();
      host.empty(100);
      host.cuts.add(
          new Host.Cut(
              201L,
              Map.of(
                  "events",
                  List.of(
                      new Host.Change("tuple(1,list(65),0,4)", "tuple()", 200, 2),
                      new Host.Change("tuple(2,list(65),0,3)", "tuple()", 200, -1)))));
      var plan = new Plan(env.getStreamGraph());
      if (deletes) {
        Worker.run(plan, OPTIONS, host);
        assertEquals(List.of("+I[2]", "+I[1]", "+I[1]"), host.values(OUT));
        assertEquals(List.of(-1L, 1L, 1L), host.output.stream().map(Host.Event::diff).toList());
      } else {
        assertThrows(IllegalStateException.class, () -> Worker.run(plan, OPTIONS, host));
        assertEquals(100, host.last);
        assertTrue(host.output.isEmpty());
      }
    }
  }

  @Test
  public void missingUidIsRejected() {
    var env = environment();
    WindowSums.source("events").stream(env)
        .keyBy(r -> 1, Types.INT)
        .map(new Expiring(false), ONE)
        .sinkTo(OUT);
    assertTrue(
        assertThrows(IllegalArgumentException.class, () -> new Plan(env.getStreamGraph()))
            .getMessage()
            .contains("uid"));
  }

  @Test
  public void wrongCommitTimeIsFatal() throws Exception {
    var env = environment();
    WindowSums.source("events").stream(env).map(r -> Row.of(r.getField(0)), ONE).sinkTo(OUT);
    var host =
        new FakeHost() {
          public long commit(long after, long at, List<Host.Event> events) {
            return at + 1;
          }
        };
    host.add(100, 1, 10);
    assertThrows(
        IllegalStateException.class,
        () -> Worker.run(new Plan(env.getStreamGraph()), OPTIONS, host));
  }
}
