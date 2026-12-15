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
package org.apache.accumulo.core.file.rfile.bcfile;

import java.io.IOException;
import java.io.PrintStream;
import java.util.Map.Entry;
import java.util.Set;

import org.apache.accumulo.core.cli.ClientOpts;
import org.apache.accumulo.core.file.FileOperations;
import org.apache.accumulo.core.file.rfile.bcfile.BCFile.MetaIndexEntry;
import org.apache.accumulo.core.spi.crypto.CryptoService;
import org.apache.accumulo.core.spi.crypto.NoCryptoServiceFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import com.beust.jcommander.Parameter;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

@SuppressFBWarnings(value = {"DM_EXIT", "CT_CONSTRUCTOR_THROW"},
    justification = "System.exit is acceptable here as it's a utility class, and constructor validation ensures proper initialization")
public class PrintBCInfo {
  Configuration conf;
  FileSystem fs;
  Path path;
  CryptoService cryptoService = NoCryptoServiceFactory.NONE;

  public PrintBCInfo(String[] args) throws Exception {
    BCInfoOpts opts = new BCInfoOpts();
    opts.parseArgs(getClass().getSimpleName(), args);
    conf = new Configuration();
    FileSystem hadoopFs = FileSystem.get(conf);
    FileSystem localFs = FileSystem.getLocal(conf);
    path = new Path(opts.file);
    if (opts.file.contains(":")) {
      fs = path.getFileSystem(conf);
    } else {
      fs = hadoopFs.exists(path) ? hadoopFs : localFs; // fall back to local
    }
  }

  public void printMetaBlockInfo() throws IOException {
    FileStatus status = fs.getFileStatus(path);

    try (FSDataInputStream fsin = FileOperations.openFile(fs, path, status); BCFile.Reader bcfr =
        new BCFile.Reader(path.toString(), fsin, status.getLen(), conf, cryptoService)) {

      Set<Entry<String,MetaIndexEntry>> es = bcfr.metaIndex.index.entrySet();

      for (Entry<String,MetaIndexEntry> entry : es) {
        PrintStream out = System.out;
        out.println("Meta block     : " + entry.getKey());
        out.println("      Raw size             : "
            + String.format("%,d", entry.getValue().getRegion().getRawSize()) + " bytes");
        out.println("      Compressed size      : "
            + String.format("%,d", entry.getValue().getRegion().getCompressedSize()) + " bytes");
        out.println(
            "      Compression type     : " + entry.getValue().getCompressionAlgorithm().getName());
        out.println();
      }
    }
  }

  public String getCompressionType() throws IOException {
    FileStatus status = fs.getFileStatus(path);

    try (FSDataInputStream fsin = FileOperations.openFile(fs, path, status); BCFile.Reader bcfr =
        new BCFile.Reader(path.toString(), fsin, status.getLen(), conf, cryptoService)) {

      Set<Entry<String,MetaIndexEntry>> es = bcfr.metaIndex.index.entrySet();

      return es.stream().filter(entry -> entry.getKey().equals("RFile.index")).findFirst()
          .map(entry -> entry.getValue().getCompressionAlgorithm().getName()).orElse(null);
    }
  }

  public static class BCInfoOpts extends ClientOpts {
    @Parameter(required = true, description = " <file>")
    String file;
  }

  public CryptoService getCryptoService() {
    return cryptoService;
  }

  public void setCryptoService(CryptoService cryptoService) {
    this.cryptoService = cryptoService;
  }
}
