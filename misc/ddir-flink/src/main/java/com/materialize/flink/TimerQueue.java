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
import java.util.concurrent.ScheduledFuture;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.*;
import org.apache.flink.runtime.state.heap.*;
import org.apache.flink.streaming.api.operators.InternalTimer;
import org.apache.flink.streaming.api.operators.InternalTimerServiceImpl;
import org.apache.flink.streaming.runtime.tasks.ProcessingTimeService;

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

  private final Map<T, Boolean> edits = new LinkedHashMap<>();
  private static final int KNOWN = 65536;
  // Whether timers in unloaded buckets exist after the last step. A later step need not ask again.
  private final Map<T, Boolean> known = new HashMap<>();
  private final Set<T> dirty = new HashSet<>();
  private final Set<T> unknown = new HashSet<>();
  private NavigableMap<Long, Set<Integer>> buckets = new TreeMap<>();
  private final int groups;
  private long through = Long.MIN_VALUE;
  private long cleaned = Long.MIN_VALUE;

  TimerQueue(InternalKeyContext<?> context) {
    super(
        PriorityComparator.forPriorityComparableObjects(),
        KeyExtractorFunction.forKeyedObjects(),
        128,
        context.getKeyGroupRange(),
        context.getNumberOfKeyGroups());
    groups = context.getNumberOfKeyGroups();
  }

  void restore(NavigableMap<Long, Set<Integer>> buckets) {
    this.buckets = buckets;
  }

  private int group(T timer) {
    return KeyGroupRangeAssignment.assignToKeyGroup(timer.getKey(), groups);
  }

  private long bucket(T timer) {
    return Math.floorDiv(((InternalTimer<?, ?>) timer).getTimestamp(), 1000);
  }

  // Loaded timers report actual changes, which cancel in pairs. In an unloaded bucket
  // only the last intent matters, and an existing bucket needs an exact lookup at save.
  private void edit(T timer, boolean present) {
    if (bucket(timer) > through && buckets.containsKey(bucket(timer))) unknown.add(timer);
    if (unknown.contains(timer)) edits.put(timer, present);
    else if (bucket(timer) > through) {
      if (present) edits.put(timer, true);
      else edits.remove(timer);
    } else if (edits.put(timer, present) != null) edits.remove(timer);
  }

  public boolean add(T timer) {
    int before = size();
    boolean head = bucket(timer) <= through && super.add(timer);
    if (size() != before || bucket(timer) > through) edit(timer, true);
    return head;
  }

  public boolean remove(T timer) {
    int before = size();
    boolean head = bucket(timer) <= through && super.remove(timer);
    if (size() != before || bucket(timer) > through) edit(timer, false);
    return head;
  }

  public T poll() {
    T timer = super.poll();
    if (timer != null) edit(timer, false);
    return timer;
  }

  public void clear() {
    while (!isEmpty()) poll();
  }

  @SuppressWarnings("unchecked")
  void due(
      long time,
      Collection<Object> keys,
      Queries.TimerReads reads,
      Prefix prefix,
      TypeSerializer<?> serializer,
      Object operator) {
    T previous = peek();
    long end = Math.floorDiv(time, 1000);
    if (end > through) {
      var wanted = new ArrayList<Bytes>();
      buckets
          .subMap(through, false, end, true)
          .forEach(
              (second, owners) -> {
                for (int group : owners)
                  wanted.add(
                      new Key(prefix, Bytes.grouped(group, StateRows.number(second))).tuple());
              });
      reads.read(
          wanted,
          row -> {
            T timer = (T) decode(serializer, row.value(), false);
            if (edits.getOrDefault(timer, known.getOrDefault(timer, true))) super.add(timer);
          });
    }
    reads.then(
        () -> {
          if (end > through) {
            // Earlier logical steps in this commit are not in the arrangement yet.
            known.forEach(
                (timer, present) -> {
                  if (present
                      && !edits.containsKey(timer)
                      && bucket(timer) > through
                      && bucket(timer) <= end) super.add(timer);
                });
            edits.forEach(
                (timer, present) -> {
                  if (present && bucket(timer) > through && bucket(timer) <= end) super.add(timer);
                });
            buckets.headMap(end, true).clear();
            through = end;
          }
          if (operator != null && previous != peek() && peek() != null) wake(operator);
          collect(1, time, keys);
        });
  }

  // Flink arms a processing-time callback only when registration changes the heap head.
  private void wake(Object operator) {
    Object manager = FlinkInternals.get(operator, "timeServiceManager");
    Map<String, Object> services = FlinkInternals.get(manager, "timerServices");
    for (Object service : services.values()) {
      if (FlinkInternals.get(service, "processingTimeTimersQueue") != this) continue;
      try {
        var callback =
            InternalTimerServiceImpl.class.getDeclaredMethod("onProcessingTime", long.class);
        callback.setAccessible(true);
        ScheduledFuture<?> old = FlinkInternals.get(service, "nextTimer");
        if (old != null) old.cancel(false);
        ProcessingTimeService clock = FlinkInternals.get(service, "processingTimeService");
        long time = ((InternalTimer<?, ?>) peek()).getTimestamp();
        var alarm = clock.registerTimer(time, t -> callback.invoke(service, t));
        FlinkInternals.field(service, "nextTimer").set(service, alarm);
        return;
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }
    throw new IllegalStateException("Missing processing timer service");
  }

  private void collect(int index, long time, Collection<Object> keys) {
    if (index > size()) return;
    var timer = (InternalTimer<?, ?>) queue[index];
    if (timer.getTimestamp() > time) return;
    keys.add(timer.getKey());
    collect(index * 2, time, keys);
    collect(index * 2 + 1, time, keys);
  }

  void submitted() {
    dirty.clear();
  }

  void committed() {
    // A read at the new base still needs the next group's unacknowledged intents.
    if (known.size() > KNOWN) known.keySet().retainAll(dirty);
    if (through > cleaned) known.keySet().removeIf(timer -> bucket(timer) <= through);
    cleaned = through;
  }

  void save(
      String uid,
      String label,
      TypeSerializer<?> keys,
      TypeSerializer<?> serializer,
      Queries queries,
      List<Host.Event> events) {
    if (edits.isEmpty()) return;
    var wanted = new ArrayList<Bytes>();
    var rows = new LinkedHashMap<Bytes, Row>();
    var additions = new HashSet<Bytes>();
    var prefix = queries.prefix(uid, label);
    edits.forEach(
        (timer, present) -> {
          var key =
              new Key(prefix, Bytes.grouped(group(timer), encode(keys, timer.getKey(), false)));
          var sub = new Bytes(encode(serializer, timer, false));
          var row =
              new Row(key, sub, Bytes.grouped(group(timer), StateRows.number(bucket(timer))).data);
          if (!unknown.contains(timer) || known.containsKey(timer)) {
            if (!unknown.contains(timer) || !Objects.equals(known.get(timer), present))
              events.add(row.event("timer", present ? 1 : -1));
            return;
          }
          Bytes id = key.entry(sub);
          rows.put(id, row);
          if (present) additions.add(id);
          wanted.add(id);
        });
    Set<Bytes> stored = new HashSet<>();
    for (int i = 0; i < wanted.size(); i += 2048) {
      for (var row : queries.read(ENTRY, wanted.subList(i, Math.min(i + 2048, wanted.size()))))
        stored.add(row.key().entry(row.sub()));
    }
    rows.forEach(
        (id, row) -> {
          boolean add = additions.contains(id);
          if (add != stored.contains(id)) events.add(row.event("timer", add ? 1 : -1));
        });
    edits.forEach(
        (timer, present) -> {
          if (bucket(timer) > through) {
            dirty.add(timer);
            known.put(timer, present);
            if (present)
              buckets.computeIfAbsent(bucket(timer), k -> new TreeSet<>()).add(group(timer));
          }
        });
    edits.clear();
    unknown.clear();
  }
}
