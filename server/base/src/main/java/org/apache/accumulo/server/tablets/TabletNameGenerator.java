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
package org.apache.accumulo.server.tablets;

import java.util.function.Consumer;

import org.apache.accumulo.core.Constants;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.file.FileOperations;
import org.apache.accumulo.core.file.FilePrefix;
import org.apache.accumulo.core.metadata.ReferencedTabletFile;
import org.apache.accumulo.core.metadata.schema.MetadataSchema;
import org.apache.accumulo.core.spi.fs.VolumeChooserEnvironment;
import org.apache.accumulo.server.ServerContext;
import org.apache.accumulo.server.fs.VolumeChooserEnvironmentImpl;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;

/**
 * contains code related to generating new file path for a tablet
 */
public class TabletNameGenerator {

  public static String createTabletDirectoryName(ServerContext context, Text endRow) {
    if (endRow == null) {
      return MetadataSchema.TabletsSection.ServerColumnFamily.DEFAULT_TABLET_DIR_NAME;
    } else {
      UniqueNameAllocator namer = context.getUniqueNameAllocator();
      return Constants.GENERATED_TABLET_DIRECTORY_PREFIX + namer.getNextName();
    }
  }

  public static ReferencedTabletFile getNextDataFilename(FilePrefix prefix, ServerContext context,
      KeyExtent extent, String dirName, Consumer<String> dirCreator) {
    String extension =
        FileOperations.getNewFileExtension(context.getTableConfiguration(extent.tableId()));
    VolumeChooserEnvironment chooserEnv =
        new VolumeChooserEnvironmentImpl(extent.tableId(), extent.endRow(), context);
    var choice = context.getVolumeManager().choose(chooserEnv, context.getBaseUris());
    String dirUri;
    String filename = prefix.getPrefix() + context.getUniqueNameAllocator().getNextName();
    if (choice.subvolume().isEmpty()) {
      dirUri = choice + Constants.HDFS_TABLES_DIR + Path.SEPARATOR + extent.tableId()
          + Path.SEPARATOR + dirName;
    } else {
      dirUri = choice.volume() + Constants.SUB_VOLS_DIR + choice.subvolume();
      filename = filename + "-" + extent.tableId();
    }
    dirCreator.accept(dirUri);
    return new ReferencedTabletFile(new Path(dirUri + "/" + filename + "." + extension));
  }

  public static ReferencedTabletFile getNextDataFilenameForMajc(boolean propagateDeletes,
      ServerContext context, KeyExtent extent, String tabletDir, Consumer<String> dirCreator) {
    String outputFile =
        getNextDataFilename(!propagateDeletes ? FilePrefix.FULL_COMPACTION : FilePrefix.COMPACTION,
            context, extent, tabletDir, dirCreator).insert().getMetadataPath();
    return new ReferencedTabletFile(new Path(outputFile));
  }
}
