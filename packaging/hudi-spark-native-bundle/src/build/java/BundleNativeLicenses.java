/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.io.InputStream;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Finalize the binary distribution's legal files after Shade has merged the JVM notices. */
class BundleNativeLicenses {
  public static void main(String[] args) throws Exception {
    try (FileSystem jar = FileSystems.newFileSystem(Path.of(args[0]), (ClassLoader) null)) {
      Path comet = jar.getPath("/org/apache/comet");
      List<Path> libraries;
      try (Stream<Path> entries = Files.walk(comet)) {
        libraries = entries.filter(p -> p.getFileName().toString().equals("libcomet.so"))
            .sorted().collect(Collectors.toList());
      }
      if (libraries.isEmpty()) {
        // Non-Linux builds do not carry the Linux link inventory.
        try (Stream<Path> entries = Files.walk(comet)) {
          if (entries.anyMatch(p -> Files.isRegularFile(p)
              && (p.endsWith("libcomet.dylib") || p.endsWith("comet.dll")))) {
            return;
          }
        }
        throw new IllegalStateException("No Comet native library in " + args[0]);
      }

      Path meta = jar.getPath("/META-INF");
      Set<Path> merged = new HashSet<>();
      for (Path library : libraries) {
        MessageDigest sha = MessageDigest.getInstance("SHA-256");
        try (InputStream in = new DigestInputStream(Files.newInputStream(library), sha)) {
          in.transferTo(java.io.OutputStream.nullOutputStream());
        }
        StringBuilder digest = new StringBuilder();
        for (byte b : sha.digest()) {
          digest.append(String.format("%02x", b));
        }
        Path evidence = meta.resolve("hudi-native").resolve(digest.toString());
        if (!merged.add(evidence)) {
          continue;
        }
        if (!Files.isRegularFile(evidence.resolve("inventory.json"))) {
          throw new IllegalStateException("Missing Rust license inventory for " + library + " (" + digest + ")");
        }
        if (merged.size() == 1) {
          Files.createFile(meta.resolve("LICENSE-binary"));
          Files.writeString(meta.resolve("LICENSE"), "\nRust license texts are in META-INF/LICENSE-binary.\n",
              StandardOpenOption.APPEND);
        }
        Files.writeString(meta.resolve("LICENSE"), "Rust standard library attributions: META-INF/hudi-native/"
            + digest + "/COPYRIGHT-library.html\n", StandardOpenOption.APPEND);
        for (String name : new String[]{"LICENSE-binary", "NOTICE"}) {
          Path fragment = evidence.resolve(name + ".fragment");
          Files.write(meta.resolve(name), Files.readAllBytes(fragment), StandardOpenOption.APPEND);
          Files.delete(fragment);
        }
      }
    }
  }
}
