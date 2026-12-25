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

package org.apache.hudi.utilities.unstructured.embedding.image;

import org.apache.hudi.utilities.unstructured.embedding.source.BlobReadException;
import org.apache.hudi.utilities.unstructured.embedding.source.BlobTruncatedException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.ImageTypeSpecifier;
import javax.imageio.ImageWriter;
import javax.imageio.spi.IIORegistry;
import javax.imageio.spi.ImageReaderSpi;
import javax.imageio.spi.ImageReaderWriterSpi;
import javax.imageio.spi.ImageWriterSpi;
import javax.imageio.stream.ImageInputStream;
import javax.imageio.stream.ImageInputStreamImpl;
import javax.imageio.stream.ImageOutputStream;
import javax.imageio.stream.MemoryCacheImageInputStream;

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The provider walk asks only the JDK's ImageIO providers, wherever a third-party one is ordered, and reports a storage failure
 * met while probing the content as one.
 */
class TestImageHeaderReaderProviderWalk {

  @Test
  void cycleInImageHeaderFailureDetailsTerminates() {
    IOException first = new IOException("first");
    IOException second = new IOException("second", first);
    first.initCause(second);
    assertTimeoutPreemptively(Duration.ofSeconds(1), () -> assertTrue(ImageHeaderReader.describe(first).contains("second")));
  }

  private final IIORegistry registry = IIORegistry.getDefaultInstance();

  @ParameterizedTest(name = "foreignFirst={0}")
  @ValueSource(booleans = {true, false})
  void foreignReaderIsNotAsked(boolean foreignFirst) throws IOException {
    byte[] png = png(7, 5);
    FailingReaderSpi foreign = new FailingReaderSpi();
    register(ImageReaderSpi.class, foreign, "png", foreignFirst);
    try (ImageInputStream in = new MemoryCacheImageInputStream(new ByteArrayInputStream(png))) {
      ImageHeader header = ImageHeaderReader.read(in);
      assertEquals("png", header.getFormat());
      assertEquals(7, header.getWidth());
      assertEquals(5, header.getHeight());
      assertEquals(0, foreign.calls);
    } finally {
      registry.deregisterServiceProvider(foreign, ImageReaderSpi.class);
    }
  }

  /** As {@link ImageIO#getImageWritersByFormatName} matches it. */
  @Test
  void writerFormatIsMatchedInAnyCase() throws IOException {
    ImageHeaderReader.firstJdkWriter("Jpeg").dispose();
    assertNull(ImageHeaderReader.firstJdkWriter("unknown"));
  }

  @ParameterizedTest(name = "foreignFirst={0}")
  @ValueSource(booleans = {true, false})
  void foreignWriterIsNotAsked(boolean foreignFirst) throws IOException {
    FailingWriterSpi foreign = new FailingWriterSpi();
    register(ImageWriterSpi.class, foreign, "jpeg", foreignFirst);
    try {
      ImageWriter writer = ImageHeaderReader.firstJdkWriter("jpeg");
      assertNotNull(writer, "the JDK's JPEG writer is found");
      try {
        assertTrue(writer.getOriginatingProvider().getClass().getName().startsWith(ImageHeaderReader.JDK_PLUGIN_PACKAGE));
      } finally {
        writer.dispose();
      }
      assertEquals(0, foreign.calls);
    } finally {
      registry.deregisterServiceProvider(foreign, ImageWriterSpi.class);
    }
  }

  /** Any one read of the probe may fail once: the failure is reported, not content that no reader recognises. */
  @Test
  void failureWhileProbingIsNotUnrecognisedContent() throws IOException {
    byte[] png = png(7, 5);
    int probeReads;
    try (FailingOnceStream in = new FailingOnceStream(png, -1, null)) {
      ImageHeaderReader.firstJdkReader(in).dispose();
      probeReads = in.reads;
    }
    assertTrue(probeReads > 0);
    for (IOException injected : new IOException[] {new BlobReadException(new IOException("connection reset (injected)")),
        new InterruptedIOException("injected"), new BlobTruncatedException("injected")}) {
      for (int i = 0; i < probeReads; i++) {
        String read = injected + " at read " + i;
        try (ImageInputStream in = new FailingOnceStream(png, i, injected)) {
          assertSame(injected, assertThrows(IOException.class, () -> ImageHeaderReader.firstJdkReader(in), read));
        }
        try (ImageInputStream in = new FailingOnceStream(png, i, injected)) {
          assertSame(injected, assertThrows(ImageHeaderException.class, () -> ImageHeaderReader.read(in), read).getCause());
        }
      }
    }
  }

  @Test
  void contentShorterThanASignatureIsNotRecognised() throws IOException {
    try (ImageInputStream in = new MemoryCacheImageInputStream(new ByteArrayInputStream(new byte[] {(byte) 0x89, 'P'}))) {
      assertNull(ImageHeaderReader.firstJdkReader(in));
      assertEquals(0, in.getStreamPosition());
    }
  }

  /** Registers {@code foreign} and orders it before (or after) every JDK provider of {@code format}. */
  private <T extends ImageReaderWriterSpi> void register(Class<T> category, T foreign, String format, boolean foreignFirst) {
    registry.registerServiceProvider(foreign, category);
    List<T> providers = new ArrayList<>();
    registry.getServiceProviders(category, false).forEachRemaining(providers::add);
    for (T provider : providers) {
      if (provider != foreign && Arrays.asList(provider.getFormatNames()).contains(format)) {
        if (foreignFirst) {
          registry.setOrdering(category, foreign, provider);
        } else {
          registry.setOrdering(category, provider, foreign);
        }
      }
    }
  }

  private static byte[] png(int width, int height) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    assertTrue(ImageIO.write(new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB), "png", out));
    return out.toByteArray();
  }

  /** {@code bytes}, whose read number {@code failingRead} (from 0) fails with {@code failure}; every other read succeeds. */
  private static final class FailingOnceStream extends ImageInputStreamImpl {
    private final byte[] bytes;
    private final int failingRead;
    private final IOException failure;
    private int reads;

    FailingOnceStream(byte[] bytes, int failingRead, IOException failure) {
      this.bytes = bytes;
      this.failingRead = failingRead;
      this.failure = failure;
    }

    @Override
    public int read() throws IOException {
      byte[] single = new byte[1];
      return read(single, 0, 1) < 0 ? -1 : single[0] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int len) throws IOException {
      if (reads++ == failingRead) {
        throw failure;
      }
      if (streamPos >= bytes.length) {
        return -1;
      }
      int n = (int) Math.min(len, bytes.length - streamPos);
      System.arraycopy(bytes, (int) streamPos, buffer, offset, n);
      streamPos += n;
      return n;
    }
  }

  /** A foreign PNG reader provider that fails whatever it is asked. */
  private static final class FailingReaderSpi extends ImageReaderSpi {
    private int calls;

    FailingReaderSpi() {
      super("hudi-test-foreign", "1", new String[] {"png"}, null, null, ImageReader.class.getName(),
          new Class<?>[] {ImageInputStream.class}, null, false, null, null, null, null, false, null, null, null, null);
    }

    @Override
    public boolean canDecodeInput(Object source) {
      calls++;
      throw new IllegalStateException("test: a foreign ImageIO plugin failed to probe the content");
    }

    @Override
    public ImageReader createReaderInstance(Object extension) {
      calls++;
      throw new IllegalStateException("test: a foreign ImageIO plugin failed to create its reader");
    }

    @Override
    public String getDescription(Locale locale) {
      return "hudi test foreign reader that fails";
    }
  }

  /** A foreign JPEG writer provider that fails to create its writer. */
  private static final class FailingWriterSpi extends ImageWriterSpi {
    private int calls;

    FailingWriterSpi() {
      super("hudi-test-foreign", "1", new String[] {"jpeg"}, null, null, ImageWriter.class.getName(),
          new Class<?>[] {ImageOutputStream.class}, null, false, null, null, null, null, false, null, null, null, null);
    }

    @Override
    public boolean canEncodeImage(ImageTypeSpecifier type) {
      return true;
    }

    @Override
    public ImageWriter createWriterInstance(Object extension) {
      calls++;
      throw new IllegalStateException("test: a foreign ImageIO plugin failed to create its writer");
    }

    @Override
    public String getDescription(Locale locale) {
      return "hudi test foreign writer that fails";
    }
  }
}
