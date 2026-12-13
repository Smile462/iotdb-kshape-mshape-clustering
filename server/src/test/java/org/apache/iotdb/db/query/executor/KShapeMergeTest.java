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

import org.apache.iotdb.tsfile.common.conf.TSFileDescriptor;
import org.apache.iotdb.tsfile.file.metadata.enums.TSDataType;
import org.apache.iotdb.tsfile.file.metadata.statistics.DoubleStatistics;
import org.apache.iotdb.tsfile.file.metadata.statistics.Statistics;
import org.apache.iotdb.tsfile.read.common.BatchData;
import org.apache.iotdb.tsfile.read.reader.IBatchReader;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.junit.Assert.*;

public class KShapeMergeTest {
  private static final double[] A = {1, -1, 1, -1, 1, -1, 1, -1};
  private static final double[] B = {1, 1, 1, 1, -1, -1, -1, -1};
  private static final double[] C = {1, 1, -1, -1, 1, 1, -1, -1};
  private static final double[] D = {1, 1, 1, -1, -1, -1, 1, -1};
  private static final double[] E = {-1, 1, -1, 1, 1, -1, -1, 1};
  private static final int L = A.length;

  // Statistics caches these dimensions at first use. Share the Page fixtures' configuration
  // even when this class runs first. Each synthetic unit overrides its own arrays below.
  private static int previousK, previousL;

  @BeforeClass
  public static void configure() {
    previousK = TSFileDescriptor.getInstance().getConfig().getClusterNum();
    previousL = TSFileDescriptor.getInstance().getConfig().getSeqLength();
    TSFileDescriptor.getInstance().getConfig().setClusterNum(3);
    TSFileDescriptor.getInstance().getConfig().setSeqLength(16);
  }

  @AfterClass
  public static void restore() {
    TSFileDescriptor.getInstance().getConfig().setClusterNum(previousK);
    TSFileDescriptor.getInstance().getConfig().setSeqLength(previousL);
  }

  private Statistics unit(int[] labels, double[]... shapes) {
    Statistics unit = new DoubleStatistics();
    unit.idx = labels;
    unit.headExtraPoints = new double[L];
    unit.tailExtraPoints = new double[L];
    unit.centroids = new double[shapes.length][L];
    unit.sumMatrices = new double[shapes.length][L][L];
    for (int c = 0; c < shapes.length; c++) {
      if (shapes[c] == null) continue;
      int n = MathUtils.clusterMemberNum(labels, c);
      unit.centroids[c] = shapes[c].clone();
      for (int i = 0; i < L; i++)
        for (int j = 0; j < L; j++)
          unit.sumMatrices[c][i][j] = n * shapes[c][i] * shapes[c][j];
    }
    return unit;
  }

  private KShapeMerge merge(
      List<Statistics> units, OverlapStatistics.Selection overlap, boolean page) throws Exception {
    MetadataTiming timing = new MetadataTiming(1000000000);
    timing.startMerge();
    KShapeMerge merge = new KShapeMerge(units.get(0).centroids.length, L, timing);
    assertTrue(merge.merge(units, overlap, page));
    merge.validate();
    timing.endMerge();
    assertTrue(timing.fields(7, 42).contains("\"selection_seconds\":1.0,"));
    assertTrue(timing.fields(7, 42).contains("\"total_time_cost_seconds\":0.042"));
    return merge;
  }

  @Test
  public void completeFirstUnitKeepsOrderAndWeightedUpdateWithoutAliasing() throws Exception {
    Statistics first = unit(new int[] {0, 1, 1}, B, A);
    double[] changed = A.clone();
    changed[0] += 0.125;
    Statistics next = unit(new int[] {Integer.MIN_VALUE, 3, 0}, changed, null);
    KShapeMerge m = merge(Arrays.asList(first, next), null, false);
    assertArrayEquals(new int[] {1, 5}, m.counts);
    assertArrayEquals(B, m.centers[0], 0);
    assertEquals((2 * A[0] + 3 * changed[0]) / 5, m.centers[1][0], 0);
    assertEquals(2 + 3 * changed[0] * changed[0], m.matrices[1][0][0], 0);
    assertArrayEquals(A, first.centroids[1], 0);
    assertEquals(2, first.sumMatrices[1][0][0], 0);
  }

  @Test
  public void oneRetainedMemberDoesNotDisableFourTargets() throws Exception {
    Statistics cropped = unit(new int[] {-1, -1, 3, -1}, null, null, null, C, null);
    Statistics full = unit(new int[] {0, 1, 2, 3, 4}, A, B, C, D, E);
    Statistics later = unit(new int[] {0, 1, 2, 3, 4}, E, D, C, B, A);
    for (boolean page : new boolean[] {true, false}) {
      KShapeMerge m =
          merge(Arrays.asList(cropped, full, later), new OverlapStatistics.Selection(), page);
      assertArrayEquals(new int[] {2, 2, 3, 2, 2}, m.counts);
      assertArrayEquals(A, m.centers[0], 0);
      for (int c = 0; c < 5; c++) assertEquals(m.counts[c], m.matrices[c][0][0], 0);
    }
  }

  @Test
  public void boundaryBeforeLaterSeedIsMergedExactlyOnce() throws Exception {
    Statistics left = unit(new int[] {0, 0, 0, -1}, A, null);
    Statistics seed = unit(new int[] {Integer.MIN_VALUE, 1, 2}, A, B);
    left.setStartTime(0);
    left.setEndTime(27);
    seed.setStartTime(28);
    seed.setEndTime(55);
    System.arraycopy(B, 0, left.tailExtraPoints, 0, 4);
    System.arraycopy(B, 4, seed.headExtraPoints, 4, 4);
    List<Statistics> ordered = Arrays.asList(left, seed);
    for (boolean page : new boolean[] {true, false}) {
      KShapeMerge m = merge(ordered, null, page);
      assertArrayEquals(new int[] {4, 3}, m.counts);
      assertSame(left, ordered.get(0));
      assertSame(seed, ordered.get(1));
    }
  }

  @Test
  public void incompleteUnitsUseMostPopulatedThenFarthestWithNoDuplicates() throws Exception {
    Statistics near = unit(new int[] {0, 0}, B, null, null);
    Statistics best = unit(new int[] {Integer.MIN_VALUE, 1, 0, 3}, A, null, B);
    Statistics far = unit(new int[] {1, 1}, null, C, null);
    KShapeMerge m = merge(Arrays.asList(near, best, far), new OverlapStatistics.Selection(), false);
    assertArrayEquals(new int[] {1, 5, 2}, m.counts);
    assertArrayEquals(C, m.centers[2], 0);
    assertEquals(2, m.matrices[2][0][0], 0);
  }

  @Test
  public void reconstructedSeedsRemainSingleContributions() throws Exception {
    Statistics only = unit(new int[] {-1, 1}, null, B);
    OverlapStatistics.Selection overlap = new OverlapStatistics.Selection();
    overlap.sequences.add(A);
    overlap.sequences.add(B);
    KShapeMerge m = merge(Collections.singletonList(only), overlap, true);
    assertArrayEquals(new int[] {2, 1}, m.counts);
    assertEquals(2, overlap.sequences.size());
    assertEquals(7.0 / 8, m.matrices[1][0][0], 1e-12);
    Statistics left = unit(new int[] {0}, B, null);
    Statistics right = unit(new int[] {-1}, null, null);
    right.headExtraPoints = A.clone();
    assertArrayEquals(new int[] {1, 1}, merge(Arrays.asList(left, right), null, true).counts);
  }

  @Test
  public void zeroMatricesCannotSeedEvenWithPositiveCounts() throws Exception {
    Statistics bad = unit(new int[] {0, 1}, A, B);
    bad.sumMatrices[1] = new double[L][L];
    Statistics full = unit(new int[] {0, 1}, B, A);
    KShapeMerge m = merge(Arrays.asList(bad, full), new OverlapStatistics.Selection(), true);
    assertArrayEquals(B, m.centers[0], 0);
    assertArrayEquals(new int[] {2, 2}, m.counts);
  }

  private IBatchReader reader(BatchData... batches) {
    Iterator<BatchData> it = Arrays.asList(batches).iterator();
    return new IBatchReader() {
      @Override
      public boolean hasNextBatch() {
        return it.hasNext();
      }

      @Override
      public BatchData nextBatch() {
        return it.next();
      }

      @Override
      public void close() {}
    };
  }

  private BatchData batch(int first, int end) {
    BatchData result = new BatchData(TSDataType.DOUBLE);
    for (int i = first; i < end; i++) result.putDouble(i, (i / L % 2 == 0 ? A : B)[i % L]);
    result.flip();
    return result;
  }

  @Test
  public void rawRebuildReplacesPartialCountsAndRejectsHolesAndPartialWindows() throws Exception {
    KShapeMerge m = new KShapeMerge(2, L, new MetadataTiming(0));
    Statistics s = unit(new int[] {0, 0, 0, 0}, A, null);
    assertFalse(m.merge(Collections.singletonList(s), null, false));
    // [8,15] spans two batches. [16,23] lacks t=18. [24,31] is complete.
    IBatchReader data = reader(batch(0, 11), batch(11, 18), batch(19, 40));
    assertEquals(33, m.rebuild(data, 3, 36));
    m.validate();
    assertArrayEquals(new int[] {1, 1}, m.counts);
    assertArrayEquals(MathUtils._zscore(B), m.centers[0], 0);
  }

  @Test
  public void onlyReconstructedWindowsCanSupplyAllSeeds() throws Exception {
    Statistics empty = unit(new int[] {-1, -1}, null, null);
    OverlapStatistics.Selection overlap = new OverlapStatistics.Selection();
    overlap.sequences.add(A);
    overlap.sequences.add(B);
    overlap.sequences.add(A);
    KShapeMerge m = merge(Collections.singletonList(empty), overlap, false);
    assertArrayEquals(new int[] {2, 1}, m.counts);
    assertArrayEquals(MathUtils._zscore(A), m.centers[0], 0);
    assertArrayEquals(MathUtils._zscore(B), m.centers[1], 0);
  }

  @Test
  public void insufficientRealWindowsFailBeforeShapeExtraction() throws Exception {
    KShapeMerge m = new KShapeMerge(2, L, new MetadataTiming(0));
    try {
      m.rebuild(reader(batch(0, L)), 0, L - 1);
      fail("Should not invent an empty shape");
    } catch (IOException expected) {
      assertTrue(expected.getMessage().contains("found 1"));
    }
  }
}
