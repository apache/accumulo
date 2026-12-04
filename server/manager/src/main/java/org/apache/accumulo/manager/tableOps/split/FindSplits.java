/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.manager.tableOps.split;

import static org.apache.accumulo.core.metadata.schema.TabletMetadata.ColumnType.FILES;
import static org.apache.accumulo.core.metadata.schema.TabletMetadata.ColumnType.UNSPLITTABLE;
import static org.apache.accumulo.core.util.LazySingletons.GSON;

import java.util.SortedSet;
import java.util.TreeMap;
import java.util.function.Consumer;

import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.fate.FateId;
import org.apache.accumulo.core.fate.Repo;
import org.apache.accumulo.core.manager.state.tables.TableState;
import org.apache.accumulo.core.metadata.schema.Ample.ConditionalResult;
import org.apache.accumulo.core.metadata.schema.Ample.ConditionalResult.Status;
import org.apache.accumulo.core.metadata.schema.UnSplittableMetadata;
import org.apache.accumulo.manager.tableOps.AbstractFateOperation;
import org.apache.accumulo.manager.tableOps.FateEnv;
import org.apache.accumulo.server.split.SplitUtils;
import org.apache.hadoop.io.Text;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FindSplits extends AbstractFateOperation {

  private static final long serialVersionUID = 1L;

  private static final Logger log = LoggerFactory.getLogger(PreSplit.class);
  private final SplitInfo splitInfo;

  public FindSplits(KeyExtent extent) {
    this.splitInfo = new SplitInfo(extent, new TreeMap<>());
  }

  @Override
  public Repo<FateEnv> call(FateId fateId, FateEnv env) throws Exception {
    var extent = splitInfo.getOriginal();
    var ample = env.getContext().getAmple();
    var tabletMetadata = ample.readTablet(extent);

    if (tabletMetadata == null) {
      log.trace("Table {} no longer exist, so not gonna try to find a split point for it", extent);
      return null;
    }

    if (tabletMetadata.getOperationId() != null) {
      log.debug("Not splitting {} because it has operation id {}", tabletMetadata.getExtent(),
          tabletMetadata.getOperationId());
      return null;
    }

    // The TabletManagementIterator should normally not be trying to split if the tablet was marked
    // as unsplittable and the metadata hasn't changed so check that the metadata is different
    if (tabletMetadata.getUnSplittable() != null) {
      var existing = tabletMetadata.getUnSplittable();
      var computed =
          SplitUtils.toUnSplittable(env.getContext(), tabletMetadata, existing.getReason());
      if (existing.hashEquals(computed)) {
        log.debug("Not splitting {} because unsplittable metadata is present and did not change",
            extent);
        return null;
      }
    }

    if (!tabletMetadata.getLogs().isEmpty()) {
      // This code is only called by system initiated splits, so if walogs are present it probably
      // makes sense to wait for the data in them to be written to a file before finding splits
      // points.
      log.debug("Not splitting {} because it has walogs {}", tabletMetadata.getExtent(),
          tabletMetadata.getLogs().size());
      return null;
    }

    if (env.getContext().getTableState(extent.tableId()) != TableState.ONLINE) {
      // The table is offline, do not bother finding splits
      log.debug("Not splitting {} because the table is not online", tabletMetadata.getExtent());
      return null;
    }

    var splitResult = SplitUtils.findSplitsWithReason(env.getContext(), tabletMetadata);
    SortedSet<Text> splits = splitResult.splitPoints();
    boolean onlyEndRowCandidate =
        extent.endRow() != null && splits.size() == 1 && splits.contains(extent.endRow());

    if (extent.endRow() != null) {
      if (splits.remove(extent.endRow()) && splits.isEmpty()) {
        log.warn(
            "Tablet {} needs to split but the only split found equals the tablets end row, so can "
                + "not split. The tablet probably has a single row with many columns.",
            extent);
      }
    }

    if (splits.isEmpty()) {
      Consumer<ConditionalResult> resultConsumer = result -> {
        if (result.getStatus() == Status.REJECTED) {
          log.debug("{} unsplittable metadata update for {} was rejected ", fateId,
              result.getExtent());
        }
      };

      try (var tabletsMutator = ample.conditionallyMutateTablets(resultConsumer)) {
        // No split points were found, so we need to check if the tablet still
        // needs to be split but is unsplittable, or if a split is not needed

        // Case 1: If a split is needed then set the unsplittable marker as no split
        // points could be found so that we don't keep trying again until the
        // split metadata is changed
        final var context = env.getContext();
        if (SplitUtils.needsSplit(context, tabletMetadata)) {
          if (!onlyEndRowCandidate && splitResult.reason().isEmpty()) {
            log.debug("Split configuration changed while evaluating {}; retrying later", extent);
            return null;
          }
          var reason = onlyEndRowCandidate ? UnSplittableMetadata.Reason.ROW_MANY_COLS
              : splitResult.reason().orElseThrow();
          var unSplittableMeta = SplitUtils.toUnSplittable(context, tabletMetadata, reason);
          log.debug("Tablet {} needs to split, but no split points could be found.",
              tabletMetadata.getExtent());

          // With the current design we don't need to require the files to be the same
          // for correctness as the TabletManagementIterator will detect the difference
          // when computing the hash and retry a new split operation if there is not a match.
          // But if we already know there's a change now, it would be more efficient to fail and
          // retry the current fate op vs completing and having the iterator submit a new one.
          log.debug("Setting unsplittable metadata on tablet {}. hashCode: {}",
              tabletMetadata.getExtent(), unSplittableMeta);
          var mutator = tabletsMutator.mutateTablet(extent).requireAbsentOperation()
              .requireSame(tabletMetadata, FILES, UNSPLITTABLE).setUnSplittable(unSplittableMeta);
          mutator.submit(tm -> unSplittableMeta.equals(tm.getUnSplittable()));

          // Case 2: If the unsplittable marker has already been previously set, but we do not need
          // to split then clear the marker. This could happen in some scenarios such as
          // a compaction that shrinks a previously unsplittable tablet below the threshold
          // or if the threshold has been raised higher because the tablet management iterator
          // will try and split any time the computed metadata changes.
        } else if (tabletMetadata.getUnSplittable() != null) {
          log.debug("Tablet {} no longer needs to split, deleting unsplittable marker.",
              tabletMetadata.getExtent());
          var mutator = tabletsMutator.mutateTablet(extent).requireAbsentOperation()
              .requireSame(tabletMetadata, FILES, UNSPLITTABLE).deleteUnSplittable();
          mutator.submit(tm -> tm.getUnSplittable() == null);
          // Case 3: The table config and/or set of files changed since the tablet mgmt iterator
          // examined this tablet.
        } else {
          log.debug("Tablet {} no longer needs to split, ignoring it.", tabletMetadata.getExtent());
        }
      }

      return null;
    }

    return new PreSplit(extent, splits);
  }

  @Override
  public String getDetails() {
    return GSON.get().toJson(splitInfo);
  }
}
