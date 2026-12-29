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

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class BundleNativeLicenses {
  public static void main(String[] args) throws Exception {
    assembleLicenses(Path.of(args[0]));
    stripNativeBinaries(Path.of(args[1]));
  }

  // Shading can bring native resources back from dependency sources, including Arrow JNI.
  private static void stripNativeBinaries(Path sources) throws IOException {
    if (!Files.isRegularFile(sources)) {
      return;
    }
    try (FileSystem jar = FileSystems.newFileSystem(sources, (ClassLoader) null);
         Stream<Path> entries = Files.walk(jar.getPath("/"))) {
      PathMatcher binaries = jar.getPathMatcher("glob:**.{so,dylib,jnilib,dll}");
      for (Path path : entries.filter(binaries::matches).collect(Collectors.toList())) {
        Files.delete(path);
      }
    }
  }

  private static void assembleLicenses(Path bundle) throws Exception {
    try (FileSystem jar = FileSystems.newFileSystem(bundle, (ClassLoader) null)) {
      Path comet = jar.getPath("/org/apache/comet");
      if (!Files.isDirectory(comet)) {
        return;
      }
      List<Path> linuxLibraries = new ArrayList<>();
      List<Path> macLibraries = new ArrayList<>();
      try (Stream<Path> entries = Files.walk(comet)) {
        entries.forEach(path -> {
          if (path.endsWith("libcomet.so")) {
            linuxLibraries.add(path);
          } else if (path.endsWith("libcomet.dylib")) {
            macLibraries.add(path);
          }
        });
      }
      if (linuxLibraries.isEmpty()) {
        return;
      }
      if (linuxLibraries.size() > 1) {
        throw new IllegalStateException("Multiple libcomet.so libraries in " + bundle);
      }

      Path library = linuxLibraries.get(0);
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
      Path license = evidence.resolve("LICENSE-binary.fragment");
      Path notice = evidence.resolve("NOTICE.fragment");
      // Closing a writable ZIP commits earlier changes even if a later operation fails.
      for (Path resource : List.of(evidence.resolve("inventory.json"), evidence.resolve("COPYRIGHT-library.html"),
          license, notice, meta.resolve("LICENSE"), meta.resolve("NOTICE"))) {
        if (!Files.isRegularFile(resource) || Files.size(resource) == 0) {
          throw new IllegalStateException("Missing or empty license resource " + resource + " in " + bundle);
        }
      }

      Files.move(license, meta.resolve("LICENSE-binary"));
      Files.writeString(meta.resolve("LICENSE"), "\nRust license texts are in META-INF/LICENSE-binary.\n"
          + "Rust standard library attributions: META-INF/hudi-native/" + digest + "/COPYRIGHT-library.html\n",
          StandardOpenOption.APPEND);
      Files.write(meta.resolve("NOTICE"), Files.readAllBytes(notice), StandardOpenOption.APPEND);
      Files.delete(notice);

      // Comet's release-linux target also packages macOS libraries outside the Linux inventory.
      for (Path dylib : macLibraries) {
        Files.delete(dylib);
      }
    }
  }
}
