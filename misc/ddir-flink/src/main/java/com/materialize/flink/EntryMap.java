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

import com.materialize.flink.StateCache.*;
import java.util.*;
import org.apache.flink.api.common.typeutils.base.MapSerializer;

final class EntryMap extends AbstractMap<Object, Object> {
  private final Bucket bucket;
  private final String namespace;
  private final MapSerializer<?, ?> serializer;

  EntryMap(Bucket bucket, String namespace, MapSerializer<?, ?> serializer) {
    this.bucket = bucket;
    this.namespace = namespace;
    this.serializer = serializer;
  }

  private Cell cell(Object key) {
    return entry(namespace + hex(encode(serializer.getKeySerializer(), key, false)));
  }

  private Cell entry(String sub) {
    return bucket.cell(sub, serializer.getValueSerializer(), true);
  }

  public Object get(Object key) {
    return cell(key).value;
  }

  public boolean containsKey(Object key) {
    return cell(key).present;
  }

  public Object put(Object key, Object value) {
    return cell(key).set(value, true);
  }

  public Object remove(Object key) {
    return cell(key).set(null, false);
  }

  public boolean isEmpty() {
    if (bucket.namespace(namespace).stream().anyMatch(c -> c.present)) return false;
    bucket.fill();
    return bucket.namespace(namespace).stream().noneMatch(c -> c.present);
  }

  public Set<Entry<Object, Object>> entrySet() {
    return new AbstractSet<>() {
      public int size() {
        bucket.fill();
        return (int) bucket.namespace(namespace).stream().filter(c -> c.present).count();
      }

      public Iterator<Entry<Object, Object>> iterator() {
        bucket.fill();
        var it = bucket.namespace(namespace).stream().filter(c -> c.present).toList().iterator();
        return new Iterator<>() {
          Cell current;

          public boolean hasNext() {
            return it.hasNext();
          }

          public Entry<Object, Object> next() {
            Cell c = entry(it.next().sub);
            current = c;
            Object key =
                decode(
                    serializer.getKeySerializer(),
                    unhex(c.sub.substring(namespace.length())),
                    false);
            return new SimpleEntry<>(key, c.value) {
              public Object setValue(Object value) {
                super.setValue(value);
                return c.set(value, true);
              }
            };
          }

          public void remove() {
            if (current == null) throw new IllegalStateException();
            current.set(null, false);
            current = null;
          }
        };
      }
    };
  }
}
