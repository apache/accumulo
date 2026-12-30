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
package org.apache.accumulo.gc;

public class GcCycleStats {

  private long started;
  private long finished;
  private long candidates;
  private long inUse;
  private long deleted;
  private long errors;
  private long bulks;

  public GcCycleStats() {}

  public GcCycleStats(GcCycleStats other) {
    started = other.started;
    finished = other.finished;
    candidates = other.candidates;
    inUse = other.inUse;
    deleted = other.deleted;
    errors = other.errors;
    bulks = other.bulks;
  }

  public long getStarted() {
    return started;
  }

  public void setStarted(long started) {
    this.started = started;
  }

  public long getFinished() {
    return finished;
  }

  public void setFinished(long finished) {
    this.finished = finished;
  }

  public long getCandidates() {
    return candidates;
  }

  public void setCandidates(long candidates) {
    this.candidates = candidates;
  }

  public long getInUse() {
    return inUse;
  }

  public void setInUse(long inUse) {
    this.inUse = inUse;
  }

  public long getDeleted() {
    return deleted;
  }

  public void setDeleted(long deleted) {
    this.deleted = deleted;
  }

  public long getErrors() {
    return errors;
  }

  public void setErrors(long errors) {
    this.errors = errors;
  }

  public long getBulks() {
    return bulks;
  }

  public void setBulks(long bulks) {
    this.bulks = bulks;
  }

  @Override
  public String toString() {
    return "GcCycleStats(started:" + started + ", finished:" + finished + ", candidates:"
        + candidates + ", inUse:" + inUse + ", deleted:" + deleted + ", errors:" + errors
        + ", bulks:" + bulks + ")";
  }
}
