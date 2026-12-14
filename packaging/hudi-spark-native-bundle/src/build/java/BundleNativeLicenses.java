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
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class BundleNativeLicenses {
  public static void main(String[] args) throws Exception {
    try (FileSystem jar = FileSystems.newFileSystem(Path.of(args[0]), (ClassLoader) null)) {
      Path comet = jar.getPath("/org/apache/comet");
      if (!Files.isDirectory(comet)) {
        return;
      }
      List<Path> libraries;
      try (Stream<Path> entries = Files.walk(comet)) {
        libraries = entries.filter(p -> p.endsWith("libcomet.so")).collect(Collectors.toList());
      }
      if (libraries.isEmpty()) {
        return;
      }
      if (libraries.size() > 1) {
        throw new IllegalStateException("Multiple libcomet.so libraries in " + args[0]);
      }

      Path library = libraries.get(0);
      MessageDigest sha = MessageDigest.getInstance("SHA-256");
      try (InputStream in = new DigestInputStream(Files.newInputStream(library), sha)) {
        in.transferTo(java.io.OutputStream.nullOutputStream());
      }
      StringBuilder digest = new StringBuilder();
      for (byte b : sha.digest()) {
        digest.append(String.format("%02x", b));
      }
      Path meta = jar.getPath("/META-INF");
      Path evidence = meta.resolve("hudi-native").resolve(digest.toString());
      if (!Files.isRegularFile(evidence.resolve("inventory.json"))) {
        throw new IllegalStateException("Missing Rust license inventory for " + library + " (" + digest + ")");
      }

      Files.move(evidence.resolve("LICENSE-binary.fragment"), meta.resolve("LICENSE-binary"));
      Files.writeString(meta.resolve("LICENSE"), "\nRust license texts are in META-INF/LICENSE-binary.\n"
          + "Rust standard library attributions: META-INF/hudi-native/" + digest + "/COPYRIGHT-library.html\n",
          StandardOpenOption.APPEND);
      Path notice = evidence.resolve("NOTICE.fragment");
      Files.write(meta.resolve("NOTICE"), Files.readAllBytes(notice), StandardOpenOption.APPEND);
      Files.delete(notice);
    }
  }
}
