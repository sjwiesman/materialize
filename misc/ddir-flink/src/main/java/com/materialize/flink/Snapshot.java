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
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;

final class Snapshot implements AutoCloseable {
  private final Plan plan;
  private final int runSize;
  private final List<Input> buffer = new ArrayList<>();
  private final List<Run> runs = new ArrayList<>();
  private Run result;
  long time, total;

  Snapshot(Plan plan, int runSize) {
    this.plan = plan;
    this.runSize = runSize;
  }

  void read(Host.Cursor cursor) throws Exception {
    Long at = null;
    while (true) {
      var cut = cursor.next();
      if (cut == null || cut.upper() == null) throw new IOException("Incomplete snapshot");
      if (cut.changes().isEmpty()) {
        time = cut.upper() - 1;
        if (at != null && time != at) throw new IOException("Snapshot changed time");
        break;
      }
      if (at == null) at = cut.upper();
      if (!at.equals(cut.upper())) throw new IOException("Missing end of snapshot");
      time = at;
      for (var part : cut.changes().entrySet()) {
        for (var change : part.getValue()) {
          if (change.time() != time) throw new IOException("Wrong snapshot time");
          buffer.add(Input.decode(plan, time, part.getKey(), change.key(), change.diff()));
          if (buffer.size() >= runSize) spill();
        }
      }
    }
    if (!buffer.isEmpty()) spill();
    while (runs.size() > 1) merge();
    if (!runs.isEmpty()) {
      result = runs.get(0);
      if (result.negative) throw new IOException("Negative snapshot multiplicity");
      total = result.total;
      result.rewind();
    }
  }

  private void spill() throws IOException {
    buffer.sort(Input.ORDER);
    var run = new Run(0);
    runs.add(run);
    for (var row : buffer) run.write(row);
    run.finish();
    buffer.clear();
    while (runs.size() > 1 && runs.get(runs.size() - 1).level == runs.get(runs.size() - 2).level)
      merge();
  }

  private void merge() throws IOException {
    int i = runs.size() - 2;
    var a = runs.get(i);
    var b = runs.get(i + 1);
    var out = new Run(a.level + 1);
    runs.add(out);
    a.rewind();
    b.rewind();
    while (a.head != null || b.head != null) {
      var first =
          b.head == null || (a.head != null && Input.ORDER.compare(a.head, b.head) <= 0) ? a : b;
      out.write(first.head);
      first.advance();
    }
    out.finish();
    a.close();
    b.close();
    runs.subList(i, i + 2).clear();
  }

  List<Input> take(long count, boolean skip) throws IOException {
    List<Input> rows = new ArrayList<>();
    while (count > 0) {
      var head = result.head;
      if (head.diff() <= 0) throw new IOException("Nonpositive snapshot multiplicity");
      long n = Math.min(head.diff(), count);
      if (!skip) rows.add(withDiff(head, n));
      count -= n;
      if (n == head.diff()) result.advance();
      else result.head = Input.decode(plan, time, head.name(), head.key(), head.diff() - n);
    }
    return rows;
  }

  private Input withDiff(Input row, long diff) {
    return new Input(time, row.name(), row.row(), row.order(), row.key(), diff);
  }

  private final class Run implements AutoCloseable {
    final int level;
    final FileChannel file;
    final DataOutputStream out;
    DataInputStream in;
    Input head;
    long total;
    boolean negative;

    Run(int level) throws IOException {
      this.level = level;
      // DELETE_ON_CLOSE unlinks the open file immediately on Unix, including for a killed worker.
      var path = Files.createTempFile("ddir-snapshot-", ".run");
      file =
          FileChannel.open(
              path,
              StandardOpenOption.READ,
              StandardOpenOption.WRITE,
              StandardOpenOption.DELETE_ON_CLOSE);
      out =
          new DataOutputStream(
              new BufferedOutputStream(java.nio.channels.Channels.newOutputStream(file)));
    }

    void write(Input next) throws IOException {
      if (head != null && Input.ORDER.compare(head, next) == 0) {
        head = withDiff(head, Math.addExact(head.diff(), next.diff()));
      } else {
        flush();
        head = next;
      }
    }

    void flush() throws IOException {
      if (head == null || head.diff() == 0) return;
      if (head.diff() < 0) negative = true;
      total = Math.addExact(total, head.diff());
      out.writeLong(head.diff());
      out.writeUTF(head.name());
      byte[] key = head.key().getBytes(UTF_8);
      out.writeInt(key.length);
      out.write(key);
    }

    void finish() throws IOException {
      flush();
      out.writeLong(0);
      out.flush();
    }

    void rewind() throws IOException {
      file.position(0);
      in =
          new DataInputStream(
              new BufferedInputStream(java.nio.channels.Channels.newInputStream(file)));
      advance();
    }

    void advance() throws IOException {
      long diff = in.readLong();
      if (diff == 0) {
        head = null;
        return;
      }
      String name = in.readUTF();
      byte[] key = new byte[in.readInt()];
      in.readFully(key);
      head = Input.decode(plan, time, name, new String(key, UTF_8), diff);
    }

    public void close() throws IOException {
      file.close();
    }
  }

  public void close() throws IOException {
    for (var run : runs) run.close();
  }
}
