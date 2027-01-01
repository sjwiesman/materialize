// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static org.junit.Assert.*;

import java.io.*;
import java.util.*;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.types.Row;
import org.junit.Test;

public class WireTest {
  private static byte[] hex(String value) {
    return HexFormat.of().parseHex(value);
  }

  private static Wire.Reader reader(String value) {
    return new Wire.Reader(hex(value));
  }

  @Test
  public void wideKeysSplitAtTheQueryBodyLimit() {
    var batches = new ArrayList<Integer>();
    var host =
        new FakeHost() {
          public List<Queries.Row> query(Query q) {
            assertEquals(42, q.at());
            assertTrue(q.keys().size() * 65536L < (64 << 20));
            batches.add(q.keys().size());
            return List.of();
          }
        };
    try (var queries = new Queries(host, 42)) {
      queries.read(Queries.PREFETCH, Collections.nCopies(1024, new Bytes(new byte[65536])));
    }
    assertEquals(2, batches.size());
    assertEquals(1024, batches.stream().mapToInt(Integer::intValue).sum());
  }

  @Test
  public void manySinksSplitAtTheFrameNameLimit() throws Exception {
    var events = new ArrayList<Host.Event>();
    for (int i = 0; i < 4097; i++)
      events.add(new Host.Event("sink" + i, Bytes.EMPTY, Wire.UNIT, 1, 1));
    var body =
        new CommitBody(
            new Host.Position(0, ""),
            new Host.Position(1, "next"),
            "worker",
            List.of(
                java.util.concurrent.CompletableFuture.completedFuture(
                    CommitBody.encode(0, 1, events))));
    var it = body.iterator();
    it.next();
    assertEquals(4096, FakeHost.message(it.next()).count());
    assertEquals(1, FakeHost.message(it.next()).count());
    var host = new FakeHost();
    host.commit(body);
    assertEquals(events, host.output);
  }

  @Test
  public void primitives() {
    var out = new Wire(1);
    out.integer(Long.MIN_VALUE);
    out.integer(Long.MAX_VALUE);
    out.list(new byte[0]);
    out.list(new byte[] {0, -1});
    assertArrayEquals(hex("ffffffffffffffffff01feffffffffffffffff01000500ff"), out.toByteArray());
    var in = new Wire.Reader(out.toByteArray());
    assertEquals(Long.MIN_VALUE, in.integer());
    assertEquals(Long.MAX_VALUE, in.integer());
    assertArrayEquals(new byte[0], in.list());
    assertArrayEquals(new byte[] {0, -1}, in.list());
    in.end();
    var random = new Random(403);
    for (int i = 0; i < 1000; i++) {
      long n = random.nextLong();
      out.reset();
      out.integer(n);
      var r = new Wire.Reader(out.toByteArray());
      assertEquals(n, r.integer());
      r.end();
    }
  }

  @Test
  public void columns() {
    var columns =
        List.of(
            new Column("s", "text"),
            new Column("x", "bytea"),
            new Column("d", "double precision"),
            new Column("b", "boolean"),
            new Column("i", "integer"),
            new Column("n", "bigint"));
    var nan = Row.of("λ", new byte[] {-1}, Double.NaN, true, -1, null);
    assertArrayEquals(
        hex("0105cebb0103ff01000000000000f87f010201010000"), Ddir.encode(columns, nan).data);
    for (var row :
        List.of(
            Row.of("", new byte[0], -0.0, false, Integer.MIN_VALUE, Long.MIN_VALUE),
            Row.of(
                "🪶λ",
                new byte[] {0, -1},
                Double.POSITIVE_INFINITY,
                true,
                Integer.MAX_VALUE,
                Long.MAX_VALUE),
            Row.of(null, null, null, null, null, null),
            nan)) {
      Bytes key = Ddir.encode(columns, row);
      assertEquals(row, Ddir.row(key, columns, null));
    }
  }

  private static final Queries.Row ENTRY =
      new Queries.Row(
          new Queries.Key(new Queries.Prefix(9), new Bytes(new byte[] {-1})),
          new Bytes(new byte[] {1}),
          new byte[] {0, 2});
  private static final String ANSWER = "290105666f756e640102031203ff050301050002";
  private static final String FRAME = "19000000012a01066576656e7473010102090102010361010401000100";

  @Test
  public void eventsAndQuery() {
    var event = ENTRY.event("entry", 1);
    assertArrayEquals(hex("1203ff"), event.key().data);
    assertArrayEquals(hex("0301050002"), event.val().data);
    var events = List.of(ENTRY.event("entry", -1).timed(44), event.timed(45));
    var parts =
        new CommitBody(
                new Host.Position(42, "a"),
                new Host.Position(45, "b"),
                "h",
                List.of(
                    java.util.concurrent.CompletableFuture.completedFuture(
                        CommitBody.encode(42, 45, events))))
            .iterator();
    assertArrayEquals(hex("0c0000002d012a0161016200012a0168"), parts.next());
    assertArrayEquals(
        hex("220000000105656e74727902000201031203ff050301050002000002031203ff050301050002"),
        parts.next());
    assertArrayEquals(hex("00000000010000000200000000000000"), parts.next());
    assertFalse(parts.hasNext());
    assertArrayEquals(
        hex("01700105696e6465780169010677616e74656401031203ff01000129"),
        HttpHost.encode(new Host.Query("p", "i", List.of(event.key()), 41)));
    assertArrayEquals(
        hex("01700105696e6465780169000129"),
        HttpHost.encode(new Host.Query("p", "i", List.of(), 41)));
    var query = new Host.Query(Queries.KEY, "flink_state", List.of(event.key()), 41);
    assertEquals(List.of(ENTRY), HttpHost.decode(hex(ANSWER), query));
    assertThrows(
        IllegalStateException.class,
        () ->
            HttpHost.decode(
                hex(ANSWER), new Host.Query(Queries.KEY, "flink_state", List.of(), 42)));
    assertThrows(
        IllegalStateException.class,
        () -> HttpHost.decode(hex(ANSWER.replace("640102", "640101")), query));
    for (int n = 0; n < hex(ANSWER).length; n++) {
      byte[] partial = Arrays.copyOf(hex(ANSWER), n);
      assertThrows(IllegalArgumentException.class, () -> HttpHost.decode(partial, query));
    }
    assertThrows(IllegalArgumentException.class, () -> HttpHost.decode(hex(ANSWER + "00"), query));
  }

  @Test
  public void stateShapes() {
    var key = ENTRY.key();
    assertEquals(
        ENTRY,
        Queries.parse(
            new Wire.Reader(key.entry(ENTRY.sub()).data), reader("050002"), Queries.ENTRY));
    assertEquals(
        new Queries.Row(key, Bytes.EMPTY, new byte[] {0, 2}),
        Queries.parse(reader("1203ff"), reader("050002"), Queries.TIMERS));
    assertEquals(
        new Queries.Row(key, Bytes.EMPTY, new byte[0]),
        Queries.parse(reader("1203ff"), reader("00"), Queries.BUCKETS));
    var meta =
        new Queries.Row(new Queries.Key("雪", "op", Bytes.EMPTY), Bytes.EMPTY, new byte[] {-1});
    assertEquals(meta, FakeHost.found(meta.event("meta", 1)));
    assertArrayEquals(hex("12"), key.label().encodedId().data);
    var scalar = new Queries.Row(key, new Bytes(new byte[] {0}), new byte[0]);
    assertEquals(scalar, FakeHost.found(scalar.event("state", 1)));
  }

  private static DataInputStream stream(byte[] data) {
    return new DataInputStream(new ByteArrayInputStream(data));
  }

  @Test
  public void changes() throws Exception {
    var source = WindowSums.source("events");
    var decoders = Map.of("events", new Input.Decoder(source, null));
    var stream = stream(hex(FRAME + "020000000000"));
    var cut = HttpHost.frame(stream, decoders).decode();
    assertEquals(42L, (long) cut.upper());
    assertEquals(1, cut.changes().size());
    var row = cut.changes().get("events").get(0);
    assertEquals(41, row.time());
    assertEquals(1, row.diff());
    assertEquals(Row.of(1L, "a", 2L, 0L), row.row());
    assertNull(HttpHost.frame(stream, decoders).decode().upper());
    for (int n = 0; n < hex(FRAME).length; n++) {
      var truncated = stream(Arrays.copyOf(hex(FRAME), n));
      assertThrows(HttpHost.Retry.class, () -> HttpHost.frame(truncated, decoders));
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpHost.frame(stream(hex("03000000000000")), decoders).decode());
  }

  @Test
  public void projectedNullabilitySurvivesSpill() throws Exception {
    var schema =
        new ObjectMapper()
            .readTree(
                """
                {"events":{"columns":[{"name":"v","nullable":true},{"name":"k","nullable":false},
                {"name":"ts","nullable":true},{"name":"id","nullable":false}]}}
                """);
    var decoders = HttpHost.decoders(List.of(WindowSums.source("events")), schema);
    String emptyPart = "0b000000012a01066576656e747300";
    String oneRow = "17000000012a01066576656e747301000207020361000001000100";
    String end = "03000000012b00";
    var stream = stream(hex(emptyPart + oneRow + end));
    try (var cursor =
            new Host.Cursor(decoders) {
              public Host.Frame next() throws Exception {
                return HttpHost.frame(stream, decoders);
              }

              public void close() {}
            };
        var snapshot = new Snapshot(cursor, 1)) {
      snapshot.add(cursor.next().decode());
      snapshot.add(cursor.next().decode());
      snapshot.finish(cursor.next().decode().upper() - 1);
      assertEquals(1, snapshot.total);
      assertEquals(Row.of(1L, "a", null, 0L), snapshot.take(1, false).get(0).row());
    }
  }

  @Test
  public void invalidValues() {
    for (var bad :
        List.of("", "80", "8000", "ff00", "80808080808080808002", "ffffffffffffffffffff00"))
      assertThrows(IllegalArgumentException.class, () -> reader(bad).uint());
    for (var bad : List.of("01", "0200", "0400fe03", "05ff", "8000", "ffffffffffffffffff01"))
      assertThrows(IllegalArgumentException.class, () -> reader(bad).list());
    assertThrows(IllegalArgumentException.class, () -> reader("03ff").string());
    assertThrows(IllegalArgumentException.class, () -> reader("02").flag());
    assertThrows(IllegalArgumentException.class, () -> reader("01").unit());
    assertThrows(IllegalArgumentException.class, () -> reader("00000000000000").floating());
  }

  @Test
  public void headerPrecedesEncodingAndEventTimesAreChecked() {
    var pending = new java.util.concurrent.CompletableFuture<List<CommitBody.Frame>>();
    var body =
        new CommitBody(
            new Host.Position(42, "a"), new Host.Position(45, "b"), "h", List.of(pending));
    var parts = body.iterator();
    assertArrayEquals(hex("0c0000002d012a0161016200012a0168"), parts.next());
    assertFalse(pending.isDone());
    pending.complete(CommitBody.encode(42, 45, List.of()));
    assertArrayEquals(hex("020000000000"), parts.next());
    assertArrayEquals(hex("00000000010000000000000000000000"), parts.next());
    for (long time : List.of(41L, 42L, 46L))
      assertThrows(
          IllegalArgumentException.class,
          () -> CommitBody.encode(42, 45, List.of(ENTRY.event("entry", 1).timed(time))));
  }

  @Test
  public void frameHashVectors() {
    var keys = List.of("", "00", "61", "6b6579");
    int[] expected = {936, 722, 510, 810};
    for (int i = 0; i < keys.size(); i++) {
      var row = new FakeHost.Change(new Bytes(hex(keys.get(i))), 0, 1);
      assertEquals(
          expected[i],
          FakeHost.frame(row, WindowSums.source("events"), new Host.Layout(1000, List.of()), 0));
    }
  }
}
