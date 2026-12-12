package org.apache.iotdb.db.query.executor;

/** Per-query timings. Matching is nested inside the merge pass, never counted twice. */
final class MetadataTiming {
  private final long selectionNanos;
  private long mergeStart;
  private long mergeNanos;
  private long matchingNanos;

  MetadataTiming(long selectionNanos) {
    this.selectionNanos = selectionNanos;
  }

  void startMerge() {
    mergeStart = System.nanoTime();
  }

  void endMerge() {
    mergeNanos += System.nanoTime() - mergeStart;
  }

  void matchedSince(long startNanos) {
    matchingNanos += System.nanoTime() - startNanos;
  }

  // Format once, after the executor's original Total time cost has stopped.
  String fields(long queryId, long totalTimeCostMillis) {
    return ",\"query_id\":"
        + queryId
        + ",\"selection_seconds\":"
        + (selectionNanos / 1e9)
        + ",\"matching_seconds\":"
        + (matchingNanos / 1e9)
        + ",\"aggregation_seconds\":"
        + ((mergeNanos - matchingNanos) / 1e9)
        + ",\"metadata_processing_seconds\":"
        + ((selectionNanos + mergeNanos) / 1e9)
        + ",\"total_time_cost_seconds\":"
        + (totalTimeCostMillis / 1e3);
  }
}
