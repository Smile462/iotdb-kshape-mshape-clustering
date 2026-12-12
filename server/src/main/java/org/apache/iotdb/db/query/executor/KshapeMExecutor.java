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

import org.apache.iotdb.db.engine.querycontext.QueryDataSource;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.exception.query.QueryProcessException;
import org.apache.iotdb.db.metadata.path.MeasurementPath;
import org.apache.iotdb.db.metadata.path.PartialPath;
import org.apache.iotdb.db.qp.physical.crud.AggregationPlan;
import org.apache.iotdb.db.query.context.QueryContext;
import org.apache.iotdb.db.query.control.QueryResourceManager;
import org.apache.iotdb.db.query.dataset.ListDataSet;
import org.apache.iotdb.db.query.reader.chunk.MemChunkLoader;
import org.apache.iotdb.db.query.reader.series.IAggregateReader;
import org.apache.iotdb.db.query.reader.series.SeriesAggregateReader;
import org.apache.iotdb.db.query.reader.series.SeriesReader;
import org.apache.iotdb.tsfile.common.conf.TSFileConfig;
import org.apache.iotdb.tsfile.common.conf.TSFileDescriptor;
import org.apache.iotdb.tsfile.file.metadata.ChunkMetadata;
import org.apache.iotdb.tsfile.file.metadata.enums.TSDataType;
import org.apache.iotdb.tsfile.file.metadata.statistics.Statistics;
import org.apache.iotdb.tsfile.read.common.BatchData;
import org.apache.iotdb.tsfile.read.common.Chunk;
import org.apache.iotdb.tsfile.read.common.IBatchDataIterator;
import org.apache.iotdb.tsfile.read.common.RowRecord;
import org.apache.iotdb.tsfile.read.controller.IChunkLoader;
import org.apache.iotdb.tsfile.read.expression.IExpression;
import org.apache.iotdb.tsfile.read.expression.impl.GlobalTimeExpression;
import org.apache.iotdb.tsfile.read.filter.basic.Filter;
import org.apache.iotdb.tsfile.read.query.dataset.QueryDataSet;
import org.apache.iotdb.tsfile.read.reader.IChunkReader;
import org.apache.iotdb.tsfile.read.reader.chunk.ChunkReader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.function.Predicate;

public class KshapeMExecutor {
  private static final Logger logger = LoggerFactory.getLogger(AggregationExecutor.class);

  private List<PartialPath> selectedSeries;
  protected List<TSDataType> dataTypes;
  protected List<String> aggregations;
  protected Map<String, String> parameters;
  protected IExpression expression;
  protected boolean ascending;
  protected QueryContext context;

  private long journalRequestStart;
  private int k, l;
  private double sample_rate = 0.2;

  protected KshapeMExecutor(QueryContext context, AggregationPlan aggregationPlan) {
    this.selectedSeries = new ArrayList<>();
    aggregationPlan
        .getDeduplicatedPaths()
        .forEach(k -> selectedSeries.add(((MeasurementPath) k).transformToExactPath()));
    this.dataTypes = aggregationPlan.getDeduplicatedDataTypes();
    this.parameters = aggregationPlan.getParameters().get(0);
    this.expression = aggregationPlan.getExpression();
    this.ascending = aggregationPlan.isAscending();
    this.context = context;
  }

  public QueryDataSet execute(AggregationPlan aggregationPlan)
      throws StorageEngineException, IOException, QueryProcessException {
    journalRequestStart = System.nanoTime();
    Filter timeFilter = null;
    if (expression != null) {
      timeFilter = ((GlobalTimeExpression) expression).getFilter();
    }
    PartialPath seriesPath;
    if (selectedSeries.size() == 1) {
      seriesPath = selectedSeries.get(0);
      if (aggregationPlan.getParameters().get(0).containsKey("level")) {
        if (aggregationPlan.getParameters().get(0).get("level").equals("page"))
          return executePageKshapeM(
              seriesPath,
              aggregationPlan.getAllMeasurementsInDevice(seriesPath.getDevice()),
              context,
              timeFilter);
        else if (aggregationPlan.getParameters().get(0).get("level").equals("chunk"))
          return executeKshapeM(
              seriesPath,
              aggregationPlan.getAllMeasurementsInDevice(seriesPath.getDevice()),
              context,
              timeFilter);
      } else {
        return executePageKshapeM(
            seriesPath,
            aggregationPlan.getAllMeasurementsInDevice(seriesPath.getDevice()),
            context,
            timeFilter);
      }
    } else {
      throw new IOException();
    }
    return null;
  }

  protected QueryDataSet executePageKshapeM(
      PartialPath seriesPath, Set<String> measurements, QueryContext context, Filter timeFilter)
      throws QueryProcessException, StorageEngineException, IOException {
    long totalStartTime = System.currentTimeMillis();
    PageSafety pageSafety = new PageSafety(parameters);
    TSFileConfig tsFileConfig = TSFileDescriptor.getInstance().getConfig();

    k = tsFileConfig.getClusterNum();
    l = tsFileConfig.getSeqLength();
    System.out.println(
        "k: " + k + ", l: " + l + ", cur_page_size: " + tsFileConfig.getMaxNumberOfPointsInPage());
    TSDataType tsDataType = dataTypes.get(0);
    // construct series reader without value filter
    QueryDataSource queryDataSource =
        QueryResourceManager.getInstance().getQueryDataSource(seriesPath, context, null, ascending);

    // manually update time filter
    int startTimeBound = MathUtils.extractTimeBound(timeFilter)[0];
    int endTimeBound = MathUtils.extractTimeBound(timeFilter)[1];

    IAggregateReader seriesReader =
        new SeriesAggregateReader(
            seriesPath, measurements, tsDataType, context, queryDataSource, null, null, null, true);

    int cnt = 0, curIndex = 0;
    List<Statistics> statisticsList = new ArrayList<>();
    List<Boolean> ifUnseq = new ArrayList<>();

    long splitTimeCost = 0, mergeTimeCost = 0, startTime;

    OverlapStatistics.Selection overlap =
        OverlapStatistics.select(
            seriesPath,
            measurements,
            tsDataType,
            context,
            queryDataSource,
            parameters,
            startTimeBound,
            endTimeBound,
            l,
            (batch, statistics, start, end, next) ->
                updateByIter(batch.getBatchDataIterator(), statistics, start, end, next));
    if (overlap != null) {
      statisticsList.addAll(overlap.units);
      for (int i = 0; i < overlap.units.size(); i++) ifUnseq.add(false);
      pageSafety.overlapCorrections = overlap.corrections;
      curIndex = overlap.units.size();
    }
    // The no-overlap branch is the existing Page implementation.
    if (overlap == null)
      while (seriesReader.hasNextFile()) {
        while (seriesReader.hasNextChunk()) {
          while (seriesReader.hasNextPage()) {
            if (seriesReader.currentPageStatistics() == null
                || !seriesReader.canUseCurrentPageStatistics()) {
              Statistics recovered =
                  pageSafety.readPage(
                      seriesReader.nextPage().getBatchDataIterator(),
                      startTimeBound,
                      endTimeBound,
                      l);
              if (recovered != null) {
                statisticsList.add(recovered);
                ifUnseq.add(false);
              }
              curIndex++;
              continue;
            }
            if (findPre(seriesReader.currentPageStatistics().getEndTime()) <= startTimeBound
                || findSuc(seriesReader.currentPageStatistics().getStartTime()) > endTimeBound) {
              curIndex++;
              seriesReader.skipCurrentPage();
              continue;
            }
            cnt += 1;
            if (seriesReader.canUseCurrentPageStatistics()) {
              Statistics pageStatistic = seriesReader.currentPageStatistics();

              boolean UnseqPageFlag;
              if (pageStatistic.getStartTime() < startTimeBound
                  && pageStatistic.getEndTime() >= startTimeBound) UnseqPageFlag = true;
              else if (pageStatistic.getStartTime() <= endTimeBound
                  && pageStatistic.getEndTime() > endTimeBound) UnseqPageFlag = true;
              else UnseqPageFlag = false;
              ifUnseq.add(UnseqPageFlag);
              if (UnseqPageFlag) {
                IBatchDataIterator batchDataIterator =
                    seriesReader.nextPage().getBatchDataIterator();
                startTime = System.currentTimeMillis();
                pageStatistic =
                    updateByIter(
                        batchDataIterator, pageStatistic, startTimeBound, endTimeBound, -1);
                splitTimeCost += System.currentTimeMillis() - startTime;
              }
              statisticsList.add(pageStatistic);
              seriesReader.skipCurrentPage();
            }
            curIndex++;
          }
        }
      }
    // Same query-entry boundary as JournalSelection, including overlap repair.
    MetadataTiming timing = new MetadataTiming(System.nanoTime() - journalRequestStart);
    System.out.println("Page num:" + curIndex);
    System.out.println("Filtered Page num:" + statisticsList.size());

    if (statisticsList.isEmpty()) throw new IOException("Page query has no eligible metadata");
    // merge
    startTime = System.currentTimeMillis();
    timing.startMerge();
    double[][] edCentroids = statisticsList.get(0).clone().edCentroids;
    double[] edDeltas = statisticsList.get(0).edDeltas.clone();
    int[] edCounts = statisticsList.get(0).edCounts.clone();

    for (int i = 1; i < statisticsList.size(); i++) {
      Statistics curStatistic = statisticsList.get(i);
      for (int j = 0; j < curStatistic.edCentroids.length; j++) {
        if (curStatistic.edCounts[j] == 0) continue;
        // find the nearest centroid
        long matchStart = System.nanoTime();
        int nearestIdx = findNearestCentroid(curStatistic.edCentroids[j], edCentroids);
        timing.matchedSince(matchStart);
        if (nearestIdx != -1) {
          // merge the centroid
          for (int u = 0; u < l; u++)
            edCentroids[nearestIdx][u] =
                (edCentroids[nearestIdx][u] * edCounts[nearestIdx]
                        + curStatistic.edCentroids[j][u] * curStatistic.edCounts[j])
                    / (edCounts[nearestIdx] + curStatistic.edCounts[j]);
          edCounts[nearestIdx] += curStatistic.edCounts[j];
        }
      }

      double[] overlapSequence = null; // Unique overlap fragments are merged once below.
      double[] curHeadExtraPoints = curStatistic.headExtraPoints;
      boolean complementaryFlag = false;
      for (double v : curHeadExtraPoints)
        if (v != 0) {
          complementaryFlag = true;
          break;
        }

      if (overlap != null) complementaryFlag = overlapSequence != null;
      if (complementaryFlag) {
        double[] merged = overlap == null ? new double[l] : overlapSequence;
        if (overlap == null)
          for (int j = 0; j < l; j++) {
            merged[j] = curHeadExtraPoints[j] + statisticsList.get(i - 1).tailExtraPoints[j];
          }
        merged = MathUtils._zscore(merged);
        long matchStart = System.nanoTime();
        int nearestIdx = findNearestCentroid(merged, edCentroids);
        timing.matchedSince(matchStart);
        if (nearestIdx != -1) {
          // merge the centroid
          for (int u = 0; u < l; u++)
            edCentroids[nearestIdx][u] =
                (edCentroids[nearestIdx][u] * edCounts[nearestIdx] + merged[u])
                    / (edCounts[nearestIdx] + 1);
          // merge the delta
          edCounts[nearestIdx] += 1;
        }
      }
    }

    timing.endMerge();
    mergeTimeCost = System.currentTimeMillis() - startTime;

    System.out.println("Split time cost: " + splitTimeCost);
    System.out.println("Merge time cost: " + mergeTimeCost);

    // The Page-M overlap update follows the legacy split/merge log messages.
    timing.startMerge();
    OverlapStatistics.mergeM(overlap, edCentroids, edCounts, timing);
    timing.endMerge();

    SeriesReader tmpSeriesReader =
        new SeriesReader(
            seriesPath,
            measurements,
            tsDataType,
            context,
            queryDataSource,
            timeFilter,
            null,
            null,
            true);

    List<ChunkMetadata> chunkMetadataList = tmpSeriesReader.getAllChunkMetadatas();
    List<ChunkMetadata> sampledChunks;
    sampledChunks =
        selectRandomChunks(
            chunkMetadataList, (int) Math.ceil(chunkMetadataList.size() * sample_rate));

    List<double[]> allSampleSeqs = new ArrayList<>();

    for (ChunkMetadata chunkMetadata : sampledChunks) {
      ChunkReader chunkReader = (ChunkReader) getChunkReader(chunkMetadata);

      while (chunkReader.hasNextSatisfiedPage()) {
        if (Math.random() < 1 - sample_rate) {
          chunkReader.skipCurrentPage();
          continue;
        }
        BatchData batchData = chunkReader.nextPageData();
        if (batchData.length() < batchData.getMaxTimestamp() - batchData.getMinTimestamp() + 1) {
          allSampleSeqs.addAll(NonEmptyMedoidCandidates.sequences(batchData, l));
          continue;
        }
        for (int i = (int) (Math.ceil(batchData.getMinTimestamp() * 1.0 / l));
            (long) i * l + (l - 1L) <= batchData.getMaxTimestamp();
            i++) {
          double[] _seq = new double[l];
          for (int j = 0; j < l; j++) {
            _seq[j] = batchData.getDoubleByIndex((int) (i * l + j - batchData.getMinTimestamp()));
          }
          allSampleSeqs.add(_seq);
        }
      }
    }

    NonEmptyMedoidCandidates.ensure(allSampleSeqs, chunkMetadataList, l, k);
    long evaluateTime = 0;

    List<double[]> coreset = new ArrayList<>();
    while (coreset.size() < k) {
      double maxDelta = Double.MIN_VALUE;
      double[] maxSeq = null;
      // pick seqs from sampledChunks

      List<double[]> selectedSeqs;
      if (allSampleSeqs.size() == 0) break;

      selectedSeqs =
          selectRandomSeqs(allSampleSeqs, (int) Math.ceil(allSampleSeqs.size() * sample_rate));
      for (double[] sampledSeq : selectedSeqs) {
        coreset.add(sampledSeq);
        startTime = System.currentTimeMillis();
        double delta = approxEvaluate(coreset, edCentroids, edCounts);
        evaluateTime += System.currentTimeMillis() - startTime;
        if (delta > maxDelta) {
          maxDelta = delta;
          maxSeq = sampledSeq;
        }
        coreset.remove(coreset.size() - 1);
      }
      coreset.add(maxSeq);
      allSampleSeqs.remove(maxSeq);
    }
    System.out.println("Evaluate Time: " + evaluateTime);

    ListDataSet resultDataSet = new ListDataSet(selectedSeries, dataTypes);
    for (int i = 0; i < coreset.size(); i++) {
      for (int j = 0; j < coreset.get(0).length; j++) {
        RowRecord record = new RowRecord((long) i * coreset.get(0).length + j);
        record.addField(coreset.get(i)[j], tsDataType);
        resultDataSet.putRecord(record);
      }
    }
    long totalTimeCost = System.currentTimeMillis() - totalStartTime;
    System.out.println("Total time cost: " + totalTimeCost + "ms");
    pageSafety.report(statisticsList, ifUnseq, timing, context.getQueryId(), totalTimeCost);
    return resultDataSet;
  }

  protected QueryDataSet executeKshapeM(
      PartialPath seriesPath, Set<String> measurements, QueryContext context, Filter timeFilter)
      throws QueryProcessException, StorageEngineException, IOException {

    long totalStartTime = System.currentTimeMillis();
    TSFileConfig tsFileConfig = TSFileDescriptor.getInstance().getConfig();
    long startTime;

    k = tsFileConfig.getClusterNum();
    l = tsFileConfig.getSeqLength();
    System.out.println(
        "k: " + k + ", l: " + l + ", cur_page_size: " + tsFileConfig.getMaxNumberOfPointsInPage());

    TSDataType tsDataType = dataTypes.get(0);

    QueryDataSource queryDataSource =
        QueryResourceManager.getInstance()
            .getQueryDataSource(seriesPath, context, timeFilter, ascending);
    timeFilter = queryDataSource.updateFilterUsingTTL(timeFilter);

    int startTimeBound = Integer.MIN_VALUE, endTimeBound = Integer.MAX_VALUE;
    if (timeFilter != null) {
      String strTimeFilter = timeFilter.toString().replace(" ", "");
      strTimeFilter = strTimeFilter.replace("(", "").replace(")", "").replaceAll("time", "");
      String[] strTimes = strTimeFilter.split("&&");
      for (String strTime : strTimes) {
        if (strTime.contains(">=")) startTimeBound = Integer.parseInt(strTime.replaceAll(">=", ""));
        else if (strTime.contains(">"))
          startTimeBound = Integer.parseInt(strTime.replaceAll(">", "")) + 1;
        if (strTime.contains("<=")) endTimeBound = Integer.parseInt(strTime.replaceAll("<=", ""));
        else if (strTime.contains("<"))
          endTimeBound = Integer.parseInt(strTime.replaceAll("<", "")) - 1;
      }
    }

    IAggregateReader seriesReader =
        new SeriesAggregateReader(
            seriesPath,
            measurements,
            tsDataType,
            context,
            queryDataSource,
            timeFilter,
            null,
            null,
            true);

    double chunkThreshold = Double.parseDouble(parameters.getOrDefault("theta_chunk", "0.8"));
    double pageThreshold = Double.parseDouble(parameters.getOrDefault("theta_page", "0.8"));
    System.out.println(
        "k: "
            + k
            + ", l: "
            + l
            + ", chunkThreshold: "
            + chunkThreshold
            + ", pageThreshold: "
            + pageThreshold);

    JournalSelection journal = new JournalSelection(parameters, startTimeBound, endTimeBound, l, k);
    journal.started = journalRequestStart;
    final int correctionStart = startTimeBound;
    final int correctionEnd = endTimeBound;
    List<Statistics> statisticsList =
        journal.select(
            seriesPath,
            measurements,
            tsDataType,
            context,
            queryDataSource,
            (batch, statistics) ->
                updateByIter(
                    batch.getBatchDataIterator(), statistics, correctionStart, correctionEnd, -1),
            (batch, statistics, start, end, next) ->
                updateByIter(batch.getBatchDataIterator(), statistics, start, end, next));
    if (statisticsList.isEmpty()) throw new IOException("Q has no selected metadata");
    MetadataTiming timing = new MetadataTiming(journal.selectionNanos);
    // 全局合并（与 executePageKshapeM 完全一致）
    startTime = System.currentTimeMillis();
    timing.startMerge();
    double[][] edCentroids = new double[statisticsList.get(0).edCentroids.length][l];
    for (int i = 0; i < statisticsList.get(0).edCentroids.length; i++) {
      edCentroids[i] = statisticsList.get(0).edCentroids[i].clone();
    }
    double[] edDeltas = statisticsList.get(0).edDeltas.clone();
    int[] edCounts = statisticsList.get(0).edCounts.clone();

    for (int i = 1; i < statisticsList.size(); i++) {
      Statistics curStatistic = statisticsList.get(i);
      for (int j = 0; j < curStatistic.edCentroids.length; j++) {
        if (curStatistic.edCounts[j] == 0) continue;
        long matchStart = System.nanoTime();
        int nearestIdx = findNearestCentroid(curStatistic.edCentroids[j], edCentroids);
        timing.matchedSince(matchStart);
        if (nearestIdx != -1) {
          for (int u = 0; u < l; u++)
            edCentroids[nearestIdx][u] =
                (edCentroids[nearestIdx][u] * edCounts[nearestIdx]
                        + curStatistic.edCentroids[j][u] * curStatistic.edCounts[j])
                    / (edCounts[nearestIdx] + curStatistic.edCounts[j]);
          edCounts[nearestIdx] += curStatistic.edCounts[j];
        }
      }

      double[] merged =
          journal.overlap == null ? JournalSelection.boundarySequence(statisticsList, i, l) : null;
      if (merged != null) {
        merged = MathUtils._zscore(merged);
        long matchStart = System.nanoTime();
        int nearestIdx = findNearestCentroid(merged, edCentroids);
        timing.matchedSince(matchStart);
        if (nearestIdx != -1) {
          for (int u = 0; u < l; u++)
            edCentroids[nearestIdx][u] =
                (edCentroids[nearestIdx][u] * edCounts[nearestIdx] + merged[u])
                    / (edCounts[nearestIdx] + 1);
          edCounts[nearestIdx] += 1;
        }
      }
    }

    OverlapStatistics.mergeM(journal.overlap, edCentroids, edCounts, timing);
    timing.endMerge();

    // 获取 chunkMetadataList 用于采样
    SeriesReader tmpSeriesReader =
        new SeriesReader(
            seriesPath,
            measurements,
            tsDataType,
            context,
            queryDataSource,
            timeFilter,
            null,
            null,
            true);
    long journalCandidateStart = System.nanoTime();
    List<ChunkMetadata> chunkMetadataList = tmpSeriesReader.getAllChunkMetadatas();

    List<ChunkMetadata> sampledChunks =
        selectRandomChunks(
            chunkMetadataList, (int) Math.ceil(chunkMetadataList.size() * sample_rate));

    List<double[]> allSampleSeqs = new ArrayList<>();
    for (ChunkMetadata chunkMetadata : sampledChunks) {
      ChunkReader chunkReader = (ChunkReader) getChunkReader(chunkMetadata);
      while (chunkReader.hasNextSatisfiedPage()) {
        if (Math.random() < 1 - sample_rate) {
          chunkReader.skipCurrentPage();
          continue;
        }
        BatchData batchData = chunkReader.nextPageData();
        journal.raw += batchData.length();
        journal.candidateRaw += batchData.length();
        if (batchData.length() < batchData.getMaxTimestamp() - batchData.getMinTimestamp() + 1) {
          for (org.apache.iotdb.tsfile.file.metadata.statistics.util.CompleteSubsequences.Window
              window :
                  org.apache.iotdb.tsfile.file.metadata.statistics.util.CompleteSubsequences.read(
                      batchData, l)) {
            allSampleSeqs.add(window.values);
            journal.candidateCount++;
            journal.candidateHash = (journal.candidateHash ^ (window.start / l)) * 0x100000001b3L;
          }
          continue;
        }
        for (int i = (int) (Math.ceil(batchData.getMinTimestamp() * 1.0 / l));
            (long) i * l + (l - 1L) <= batchData.getMaxTimestamp();
            i++) {
          double[] _seq = new double[l];
          for (int j = 0; j < l; j++) {
            _seq[j] = batchData.getDoubleByIndex((int) (i * l + j - batchData.getMinTimestamp()));
          }
          allSampleSeqs.add(_seq);
          journal.candidateCount++;
          journal.candidateHash = (journal.candidateHash ^ i) * 0x100000001b3L;
        }
      }
    }

    System.out.println("All sampled seqs num: " + allSampleSeqs.size());
    NonEmptyMedoidCandidates.ensure(allSampleSeqs, chunkMetadataList, l, k);
    journal.candidateCount = allSampleSeqs.size();
    journal.candidateNanos = System.nanoTime() - journalCandidateStart;
    long evaluateTime = 0;

    List<double[]> coreset = new ArrayList<>();
    while (coreset.size() < k) {
      double maxDelta = -Double.MAX_VALUE;
      double[] maxSeq = null;
      List<double[]> selectedSeqs;
      if (allSampleSeqs.size() == 0) break;
      selectedSeqs =
          selectRandomSeqs(allSampleSeqs, (int) Math.ceil(allSampleSeqs.size() * sample_rate));
      for (double[] sampledSeq : selectedSeqs) {
        coreset.add(sampledSeq);
        startTime = System.currentTimeMillis();
        double delta = approxEvaluate(coreset, edCentroids, edCounts);
        evaluateTime += System.currentTimeMillis() - startTime;
        if (delta > maxDelta) {
          maxDelta = delta;
          maxSeq = sampledSeq;
        }
        coreset.remove(coreset.size() - 1);
      }
      coreset.add(maxSeq);
      allSampleSeqs.remove(maxSeq);
    }
    System.out.println("Evaluate Time: " + evaluateTime);

    ListDataSet resultDataSet = new ListDataSet(selectedSeries, dataTypes);
    for (int i = 0; i < coreset.size(); i++) {
      for (int j = 0; j < coreset.get(0).length; j++) {
        RowRecord record = new RowRecord((long) i * coreset.get(0).length + j);
        record.addField(coreset.get(i)[j], tsDataType);
        resultDataSet.putRecord(record);
      }
    }
    long totalTimeCost = System.currentTimeMillis() - totalStartTime;
    System.out.println("Total time cost: " + totalTimeCost + "ms");
    journal.report(timing, context.getQueryId(), totalTimeCost);
    return resultDataSet;
  }

  public static List<ChunkMetadata> selectRandomChunks(List<ChunkMetadata> candidates, int k) {
    int[] weights = new int[candidates.size()];
    int totalWeight = 0;
    for (int i = 0; i < candidates.size(); i++) {
      weights[i] = (int) (candidates.get(i).getEndTime() - candidates.get(i).getStartTime());
      totalWeight += weights[i];
    }

    List<ChunkMetadata> result = new ArrayList<>();
    Random random = new Random();

    for (int i = 0; i < k; i++) {
      int randomValue =
          random.nextInt(totalWeight) + 1; // Generate a random value between 1 and totalWeight
      int cumulativeWeight = 0;

      for (int j = 0; j < weights.length; j++) {
        cumulativeWeight += weights[j];
        if (randomValue <= cumulativeWeight) {
          result.add(candidates.get(j));
          // Adjust totalWeight for future iterations
          totalWeight -= weights[j];
          weights[j] = 0; // Exclude this candidate from future selections
          break;
        }
      }
    }

    return result;
  }

  private List<double[]> selectRandomSeqs(List<double[]> allSeqs, int k) {
    List<double[]> elements = new ArrayList<>(allSeqs);

    List<double[]> selectedElements = new ArrayList<>();
    Random random = new Random();

    for (int i = 0; i < k; i++) {
      int randomIndex = random.nextInt(elements.size());
      selectedElements.add(elements.get(randomIndex));
      elements.remove(randomIndex);
    }

    return selectedElements;
  }

  private double approxEvaluate(
      List<double[]> curCoreset, List<double[]> edCentroids, List<Integer> counts) {
    double res = 0.0;
    for (int i = 0; i < edCentroids.size(); i++) {
      if (counts.get(i) == 0) continue;
      int idx = -1;
      double maxNcc = Double.MIN_VALUE;
      for (int j = 0; j < curCoreset.size(); j++) {
        double _ncc =
            Arrays.stream(MathUtils._ncc(edCentroids.get(i), curCoreset.get(j)))
                .max()
                .getAsDouble();
        if (_ncc > maxNcc) {
          maxNcc = _ncc;
          idx = j;
        }
      }
      res += maxNcc * counts.get(i);
    }
    return res;
  }

  private double approxEvaluate(List<double[]> curCoreset, double[][] edCentroids, int[] counts) {
    double res = 0.0;
    for (int i = 0; i < edCentroids.length; i++) {
      if (counts[i] == 0) continue;
      int idx = -1;
      double maxNcc = Double.MIN_VALUE;
      for (int j = 0; j < curCoreset.size(); j++) {
        double _ncc =
            Arrays.stream(MathUtils._ncc(edCentroids[i], curCoreset.get(j))).max().getAsDouble();
        if (_ncc > maxNcc) {
          maxNcc = _ncc;
          idx = j;
        }
      }
      res += maxNcc * counts[i];
    }
    return res;
  }

  private IChunkReader getChunkReader(ChunkMetadata chunkMetaData) throws IOException {
    IChunkReader chunkReader;
    IChunkLoader chunkLoader = chunkMetaData.getChunkLoader();
    if (chunkLoader instanceof MemChunkLoader) {
      MemChunkLoader memChunkLoader = (MemChunkLoader) chunkLoader;
      chunkReader = memChunkLoader.getChunkReader(chunkMetaData, null);
    } else {
      Chunk chunk = chunkLoader.loadChunk(chunkMetaData); // loads chunk data from disk to memory
      chunk.setFromOldFile(chunkMetaData.isFromOldTsFile());
      chunkReader = new ChunkReader(chunk, null); // decompress page data, split time&value buffers
    }
    return chunkReader;
  }

  private BatchData getBatchData(ChunkMetadata chunkMetaData) throws IOException {
    // get original chunk data loader
    IChunkReader chunkReader;
    IChunkLoader chunkLoader = chunkMetaData.getChunkLoader();
    if (chunkLoader instanceof MemChunkLoader) {
      MemChunkLoader memChunkLoader = (MemChunkLoader) chunkLoader;
      chunkReader = memChunkLoader.getChunkReader(chunkMetaData, null);
    } else {
      Chunk chunk = chunkLoader.loadChunk(chunkMetaData); // loads chunk data from disk to memory
      chunk.setFromOldFile(chunkMetaData.isFromOldTsFile());
      chunkReader = new ChunkReader(chunk, null); // decompress page data, split time&value buffers
    }
    BatchData batchData = chunkReader.nextPageData();
    return batchData;
  }

  private int findSuc(long timestamp) {
    return (int) Math.ceil(timestamp * 1.0 / l) * l;
  }

  private int findPre(long timestamp) {
    return (int) Math.floor(timestamp * 1.0 / l) * l;
  }

  private int findNearestCentroid(double[] centroid, List<double[]> centroids) {
    int _idx = -1;
    double _minDis = Double.MAX_VALUE;
    for (int i = 0; i < centroids.size(); i++) {
      double _dis = 0.0;
      for (int j = 0; j < l; j++) {
        _dis += Math.pow(centroid[j] - centroids.get(i)[j], 2);
      }
      if (_dis < _minDis) {
        _minDis = _dis;
        _idx = i;
      }
    }
    return _idx;
  }

  private int findNearestCentroid(double[] centroid, double[][] centroids) {
    int _idx = -1;
    double _minDis = Double.MAX_VALUE;
    for (int i = 0; i < centroids.length; i++) {
      double _dis = 0.0;
      for (int j = 0; j < l; j++) {
        _dis += Math.pow(centroid[j] - centroids[i][j], 2);
      }
      if (_dis < _minDis) {
        _minDis = _dis;
        _idx = i;
      }
    }
    return _idx;
  }

  private Statistics updateByIter(
      IBatchDataIterator iter, Statistics curStatistic, long start, long end, long nextStartTime) {
    List<Long> curTimeWindow = new ArrayList<>();
    List<Double> curValueWindow = new ArrayList<>();

    Predicate<Long> boundPredicate = time -> false;
    while (iter.hasNext(boundPredicate) && !boundPredicate.test(iter.currentTime())) {
      curTimeWindow.add(iter.currentTime());
      curValueWindow.add((double) iter.currentValue());
      iter.next();
    }

    long newStartTime = Math.max(curTimeWindow.get(0), start);
    long newEndTime = Math.min(curTimeWindow.get(curTimeWindow.size() - 1), end);
    if (nextStartTime != -1) newEndTime = Math.min(newEndTime, nextStartTime - 1);

    List<List<Double>> rmSeqsValue = new ArrayList<>(); // seqs to remove from matrices
    List<List<Long>> rmSeqsTime = new ArrayList<>();
    List<Double> rmValues = new ArrayList<>();
    List<Long> rmTimes = new ArrayList<>();
    for (int i = 0; i < curTimeWindow.size(); i++) {
      if (curTimeWindow.get(i) < newStartTime) {
        rmValues.add(curValueWindow.get(i));
        rmTimes.add(curTimeWindow.get(i));
        if ((curTimeWindow.get(i) + 1) % l == 0) {
          if (rmValues.size() == l) {
            rmSeqsValue.add(rmValues);
            rmSeqsTime.add(rmTimes);
          }
          rmValues = new ArrayList<>();
          rmTimes = new ArrayList<>();
        }
      }
    }
    rmValues = new ArrayList<>();
    rmTimes = new ArrayList<>();
    for (int i = 0; i < curTimeWindow.size(); i++) {
      if (curTimeWindow.get(i) > newEndTime) {
        rmValues.add(curValueWindow.get(i));
        rmTimes.add(curTimeWindow.get(i));
        if ((curTimeWindow.get(i) + 1) % l == 0) {
          if (rmValues.size() == l) {
            rmSeqsValue.add(rmValues);
            rmSeqsTime.add(rmTimes);
          }
          rmValues = new ArrayList<>();
          rmTimes = new ArrayList<>();
        }
      }
    }

    Statistics newStatistic = curStatistic.clone();
    newStatistic.idx = curStatistic.idx.clone();
    newStatistic.edIdx = curStatistic.edIdx.clone();

    // update new tail points on the query-local copy
    List<Double> newTailPoints = new ArrayList<>();
    for (int i = 0; i < curTimeWindow.size(); i++) {
      if (curTimeWindow.get(i) >= findPre(newEndTime) && curTimeWindow.get(i) <= newEndTime)
        newTailPoints.add(curValueWindow.get(i));
    }
    if (!newTailPoints.isEmpty()) {
      double[] newTailPointsArray = new double[l];
      for (int i = 0; i < newTailPoints.size(); i++)
        newTailPointsArray[l - newTailPoints.size() + i] = newTailPoints.get(i);
      newStatistic.tailExtraPoints = newTailPointsArray;
    }

    // Stored edIdx labels belong to the M approximation. K-Shape cluster
    // indices are unrelated and must not be used to subtract M weights.
    long firstStoredSequence = findSuc(curStatistic.getStartTime());
    for (int i = 0; i < rmSeqsValue.size(); i++) {
      long sequenceStart = rmSeqsTime.get(i).get(0);
      int sequenceIndex = Math.toIntExact((sequenceStart - firstStoredSequence) / l);
      if (sequenceIndex < 0 || sequenceIndex >= curStatistic.edIdx.length) {
        throw new IllegalStateException("Page-M subsequence has no stored cluster label");
      }
      int cluster = curStatistic.edIdx[sequenceIndex];
      if (cluster < 0 || cluster >= newStatistic.edCounts.length) {
        throw new IllegalStateException("Invalid stored Page-M cluster label");
      }
      double[] values = rmSeqsValue.get(i).stream().mapToDouble(Double::doubleValue).toArray();
      List<Double> normalized = new ArrayList<>(l);
      for (double value : MathUtils._zscore(values)) normalized.add(value);
      MathUtils.updateEdCentroid(
          newStatistic.edCentroids[cluster], newStatistic.edCounts[cluster], normalized);
      newStatistic.edCounts[cluster]--;
      newStatistic.edIdx[sequenceIndex] = -1;
    }
    newStatistic.setCount((int) (newStatistic.getCount() - rmSeqsValue.size() * l));
    newStatistic.setStartTime(findSuc(newStartTime));
    newStatistic.setEndTime(findPre(newEndTime));
    return newStatistic;
  }
}
