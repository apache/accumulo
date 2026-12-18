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
package org.apache.accumulo.manager.compaction.coordinator.commit;

import static org.apache.accumulo.core.util.LazySingletons.GSON;

import java.util.List;

import org.apache.accumulo.core.fate.FateId;
import org.apache.accumulo.core.fate.Repo;
import org.apache.accumulo.core.gc.GcCandidate;
import org.apache.accumulo.manager.tableOps.AbstractFateOperation;
import org.apache.accumulo.manager.tableOps.FateEnv;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class HandleEmptyFile extends AbstractFateOperation {
  private static final Logger log = LoggerFactory.getLogger(HandleEmptyFile.class);
  private static final long serialVersionUID = 1L;
  private final CompactionCommitData commitData;

  public HandleEmptyFile(CompactionCommitData commitData) {
    this.commitData = commitData;
  }

  @Override
  public Repo<FateEnv> call(FateId fateId, FateEnv env) throws Exception {
    String newDatafile = null;
    var ctx = env.getContext();

    if (commitData.stats.getEntriesWritten() == 0) {
      // the compaction produced no output so queue up deletion of the file by GC
      ctx.getAmple().putGcFileAndDirCandidates(commitData.getTableId(),
          List.of(GcCandidate.forTabletFile(commitData.outputFile)));
    } else {
      newDatafile = commitData.outputFile;
    }

    return new CommitCompaction(commitData, newDatafile);
  }

  @Override
  public String getDetails() {
    return GSON.get().toJson(commitData);
  }

}
