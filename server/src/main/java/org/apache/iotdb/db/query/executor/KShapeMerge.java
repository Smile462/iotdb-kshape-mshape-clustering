/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.query.executor;

import org.apache.iotdb.tsfile.file.metadata.statistics.Statistics;
import org.apache.iotdb.tsfile.read.common.BatchData;
import org.apache.iotdb.tsfile.read.reader.IBatchReader;

import java.io.IOException;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

/** Query-local K-Shape state. Seed selection never moves or modifies a physical unit. */
final class KShapeMerge {
  final double[][] centers;
  final double[][][] matrices;
  final int[] counts;
  private final int k;
  private final int length;
  private final MetadataTiming timing;
  private int size;

  KShapeMerge(int k, int length, MetadataTiming timing) {
    this.k = k;
    this.length = length;
    this.timing = timing;
    centers = new double[k][];
    matrices = new double[k][][];
    counts = new int[k];
  }

  private static boolean usable(double[] center) {
    double norm = MathUtils._norm(center);
    return Double.isFinite(norm) && norm > 1e-12;
  }

  // A nonempty sum of outer products has positive trace, including after Page correction.
  private static boolean hasShape(double[][] matrix) {
    double trace = 0;
    for (int i = 0; i < matrix.length; i++) trace += matrix[i][i];
    return Double.isFinite(trace) && trace > 0;
  }

  private void take(Statistics unit, int c) {
    centers[size] = unit.centroids[c].clone();
    matrices[size] = new double[length][];
    for (int i = 0; i < length; i++) matrices[size][i] = unit.sumMatrices[c][i].clone();
    counts[size++] = MathUtils.clusterMemberNum(unit.idx, c);
  }

  private BitSet initialize(List<Statistics> units) {
    BitSet candidates = new BitSet();
    int best = 0, most = 0;
    for (int i = 0; i < units.size() && most < k; i++) {
      Statistics unit = units.get(i);
      int valid = 0;
      for (int c = 0; c < k; c++) {
        if (MathUtils.clusterMemberNum(unit.idx, c) > 0
            && usable(unit.centroids[c])
            && hasShape(unit.sumMatrices[c])) {
          candidates.set(i * k + c);
          valid++;
        }
      }
      if (valid > most) {
        most = valid;
        best = i;
      }
    }

    BitSet used = new BitSet();
    for (int c = 0; c < k; c++) {
      int id = best * k + c;
      if (!candidates.get(id)) continue;
      take(units.get(best), c);
      used.set(id);
      candidates.clear(id);
    }
    if (size == k || candidates.isEmpty()) return used;

    // All units are incomplete. Break max-min SBD ties by unit order, then local label.
    double[] distances = new double[candidates.length()];
    Arrays.fill(distances, Double.POSITIVE_INFINITY);
    int compared = 0;
    while (size < k && !candidates.isEmpty()) {
      long start = System.nanoTime();
      int farthest = -1;
      for (int id = candidates.nextSetBit(0); id >= 0; id = candidates.nextSetBit(id + 1)) {
        double[] candidate = units.get(id / k).centroids[id % k];
        for (int j = compared; j < size; j++)
          distances[id] = Math.min(distances[id], MathUtils._sbd(candidate, centers[j]));
        if (farthest < 0 || distances[id] > distances[farthest]) farthest = id;
      }
      timing.matchedSince(start);
      compared = size;
      take(units.get(farthest / k), farthest % k);
      used.set(farthest);
      candidates.clear(farthest);
    }
    return used;
  }

  private int nearest(double[] value) throws IOException {
    long start = System.nanoTime();
    int best = -1;
    double distance = Double.POSITIVE_INFINITY;
    for (int c = 0; c < k; c++) {
      double d = MathUtils._sbd(value, centers[c]);
      if (d < distance) {
        best = c;
        distance = d;
      }
    }
    timing.matchedSince(start);
    if (best < 0) throw new IOException("No finite K-Shape match");
    return best;
  }

  private void addLocal(Statistics unit, int c) throws IOException {
    int n = MathUtils.clusterMemberNum(unit.idx, c);
    if (n == 0) return;
    int target = nearest(unit.centroids[c]);
    for (int u = 0; u < length; u++) {
      for (int v = 0; v < length; v++)
        matrices[target][u][v] += unit.sumMatrices[c][u][v];
      centers[target][u] =
          (centers[target][u] * counts[target] + unit.centroids[c][u] * n) / (counts[target] + n);
    }
    counts[target] += n;
  }

  private void addWindow(double[] value) throws IOException {
    int target;
    if (size < k) {
      target = size++;
      centers[target] = value;
      matrices[target] = new double[length][length];
    } else {
      target = nearest(value);
    }
    for (int u = 0; u < length; u++)
      for (int v = 0; v < length; v++) matrices[target][u][v] += value[u] * value[v];
    counts[target]++;
  }

  private double[] boundary(List<Statistics> units, int i, boolean page) {
    if (!page) return JournalSelection.boundarySequence(units, i, length);
    double[] head = units.get(i).headExtraPoints;
    for (double point : head) {
      if (point == 0) continue;
      double[] value = new double[length];
      double[] tail = units.get(i - 1).tailExtraPoints;
      for (int j = 0; j < length; j++) value[j] = head[j] + tail[j];
      return value;
    }
    return null;
  }

  /** False means even the reconstructed windows could not provide k seeds. */
  boolean merge(List<Statistics> units, OverlapStatistics.Selection overlap, boolean page)
      throws IOException {
    BitSet used = initialize(units);
    BitSet usedWindows = new BitSet();
    if (size < k) {
      int end = overlap == null ? units.size() : overlap.sequences.size();
      for (int i = overlap == null ? 1 : 0; i < end && size < k; i++) {
        double[] raw = overlap == null ? boundary(units, i, page) : overlap.sequences.get(i);
        if (raw == null) continue;
        double[] value = MathUtils._zscore(raw);
        if (!usable(value)) continue;
        addWindow(value);
        usedWindows.set(i);
      }
      if (size < k) return false;
    }

    for (int i = 0; i < units.size(); i++) {
      for (int c = 0; c < k; c++) {
        if (!used.get(i * k + c)) addLocal(units.get(i), c);
      }
      // The boundary belongs to the original pair even if this unit supplied the seeds.
      if (overlap == null && i > 0 && !usedWindows.get(i)) {
        double[] raw = boundary(units, i, page);
        if (raw != null) addWindow(MathUtils._zscore(raw));
      }
    }
    if (!usedWindows.isEmpty() && overlap != null) {
      OverlapStatistics.Selection remaining = new OverlapStatistics.Selection();
      for (int i = 0; i < overlap.sequences.size(); i++)
        if (!usedWindows.get(i)) remaining.sequences.add(overlap.sequences.get(i));
      overlap = remaining;
    }
    OverlapStatistics.mergeK(overlap, centers, matrices, counts, timing);
    return true;
  }

  // Replace the entire partial merge. Mixing raw observations into the retained summaries
  // would count the same members twice. Carry at most one aligned window across batches.
  long rebuild(IBatchReader reader, long from, long to) throws IOException {
    size = 0;
    Arrays.fill(counts, 0);
    long points = 0, start = 0;
    int filled = 0, constants = 0;
    double[] row = new double[length];
    while (reader.hasNextBatch()) {
      BatchData batch = reader.nextBatch();
      while (batch.hasCurrent()) {
        long t = batch.currentTime();
        if (t >= from && t <= to) {
          points++;
          if (Math.floorMod(t, length) == 0) {
            start = t;
            filled = 0;
          } else if (filled == 0 || t != start + filled) {
            filled = 0;
            batch.next();
            continue;
          }
          double observation = ((Number) batch.currentValue()).doubleValue();
          if (!Double.isFinite(observation))
            throw new IOException("Nonfinite K-Shape observation at time " + t);
          row[filled++] = observation;
          if (filled == length) {
            double[] value = MathUtils._zscore(row);
            if (usable(value)) addWindow(value);
            else constants++;
            filled = 0;
          }
        }
        batch.next();
      }
    }
    if (size < k)
      throw new IOException("K-Shape needs " + k + " complete nonconstant windows, found " + size);
    // Zero vectors tie at the first center and add no outer product.
    counts[0] += constants;
    return points;
  }

  void validate() throws IOException {
    for (int c = 0; c < k; c++)
      if (counts[c] <= 0 || !hasShape(matrices[c]))
        throw new IOException("Cannot extract K-Shape center from empty cluster " + c);
  }
}
