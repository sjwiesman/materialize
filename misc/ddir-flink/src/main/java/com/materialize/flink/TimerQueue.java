// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file at the root of this repository.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

package com.materialize.flink;

import static com.materialize.flink.Queries.*;
import static com.materialize.flink.StateCache.*;

import java.util.*;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.heap.*;
import org.apache.flink.streaming.api.operators.InternalTimer;

final class TimerQueue<
        T extends HeapPriorityQueueElement & PriorityComparable<? super T> & Keyed<?>>
    extends HeapPriorityQueueSet<T> {
  static final class Factory extends HeapPriorityQueueSetFactory {
    private final InternalKeyContext<?> context;

    Factory(InternalKeyContext<?> context) {
      super(context.getKeyGroupRange(), context.getNumberOfKeyGroups(), 128);
      this.context = context;
    }

    public <E extends HeapPriorityQueueElement & PriorityComparable<? super E> & Keyed<?>>
        HeapPriorityQueueSet<E> create(String name, TypeSerializer<E> serializer) {
      return new TimerQueue<E>(context);
    }
  }

  private final Map<T, Integer> changes = new LinkedHashMap<>();

  TimerQueue(InternalKeyContext<?> context) {
    super(
        PriorityComparator.forPriorityComparableObjects(),
        KeyExtractorFunction.forKeyedObjects(),
        128,
        context.getKeyGroupRange(),
        context.getNumberOfKeyGroups());
  }

  void restore(T timer) {
    super.add(timer);
  }

  private void change(T timer, int diff) {
    changes.merge(timer, diff, (a, b) -> a + b == 0 ? null : a + b);
  }

  public boolean add(T timer) {
    int before = size();
    boolean head = super.add(timer);
    if (size() != before) change(timer, 1);
    return head;
  }

  public boolean remove(T timer) {
    int before = size();
    boolean head = super.remove(timer);
    if (size() != before) change(timer, -1);
    return head;
  }

  public T poll() {
    T timer = super.poll();
    if (timer != null) change(timer, -1);
    return timer;
  }

  public void clear() {
    while (!isEmpty()) poll();
  }

  // Flink's heap is one-based. Descendants cannot be due before their parent.
  void due(int index, long time, Collection<Object> keys) {
    if (index > size()) return;
    var timer = (InternalTimer<?, ?>) queue[index];
    if (timer.getTimestamp() > time) return;
    keys.add(timer.getKey());
    due(index * 2, time, keys);
    due(index * 2 + 1, time, keys);
  }

  void save(
      String uid,
      String label,
      TypeSerializer<?> keys,
      TypeSerializer<?> serializer,
      List<Host.Event> events) {
    changes.forEach(
        (timer, diff) -> {
          var key = new Key(uid, label, hex(encode(keys, timer.getKey(), false)));
          var sub = hex(encode(serializer, timer, false));
          events.add(new Row(key, sub, new byte[0]).event("meta", diff));
        });
    changes.clear();
  }
}
