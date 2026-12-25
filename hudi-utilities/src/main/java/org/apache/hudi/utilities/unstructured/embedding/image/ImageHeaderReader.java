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

import org.apache.hudi.exception.ExceptionUtil;
import org.apache.hudi.utilities.unstructured.embedding.source.BlobReadException;
import org.apache.hudi.utilities.unstructured.embedding.source.BlobTruncatedException;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.ImageWriter;
import javax.imageio.spi.IIORegistry;
import javax.imageio.spi.ImageReaderSpi;
import javax.imageio.spi.ImageReaderWriterSpi;
import javax.imageio.spi.ImageWriterSpi;
import javax.imageio.stream.ImageInputStream;

import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Reads an image's header without decoding a pixel (the dimensions are known before any
 * decode). The format is recognised by content, not by file extension: the first JDK ImageIO reader whose
 * {@code canDecodeInput} accepts the bytes, else a WebP RIFF container (the JDK has no WebP reader; its header is parsed
 * here so data prep can validate it).
 */
public final class ImageHeaderReader {

  /** Format name of a WebP image, which this JVM can read the header of but cannot decode. */
  private static final String WEBP = "webp";
  /** Package of the JDK's built-in ImageIO reader and writer providers (png, jpeg, gif, bmp, wbmp, tiff). */
  static final String JDK_PLUGIN_PACKAGE = "com.sun.imageio.plugins.";
  /** Bytes of a WebP container read to find the first chunk's dimensions. */
  private static final int WEBP_HEADER_BYTES = 30;

  private ImageHeaderReader() {
  }

  /**
   * @param in positioned at the image's first byte; left at an unspecified position
   * @throws ImageHeaderException when no reader recognises the content, the header is truncated or corrupt, or a dimension
   *     is not positive; also when a read of {@code in} fails, which says nothing about the image: the failure is
   *     then in the cause chain, for a {@link SeekableBlobImageInputStream} a {@link BlobReadException}
   */
  public static ImageHeader read(ImageInputStream in) throws ImageHeaderException {
    ImageReader reader;
    try {
      reader = firstJdkReader(in);
    } catch (IOException e) {
      throw new ImageHeaderException("cannot read the image header: " + e.getMessage(), e);
    }
    if (reader == null) {
      return readWebp(in);
    }
    try {
      reader.setInput(in, true, true);
      return headerOf(reader);
    } finally {
      reader.dispose();
    }
  }

  /**
   * The header of image 0 of a reader whose input is set.
   *
   * @throws ImageHeaderException when the header is truncated or corrupt, or a dimension is not positive
   */
  static ImageHeader headerOf(ImageReader reader) throws ImageHeaderException {
    String format = formatOf(reader);
    try {
      return checked(new ImageHeader(format, reader.getWidth(0), reader.getHeight(0)));
    } catch (IOException | RuntimeException e) {
      // a reader signals a corrupt header with IIOException, or with unchecked exceptions (index, state) on malformed data
      throw new ImageHeaderException("corrupt " + format + " image header: " + describe(e), e);
    }
  }

  /** {@code <class>: <message>}, followed by the root cause's when the reader wrapped one (e.g. a read cap). */
  static String describe(Throwable e) {
    Throwable root = ExceptionUtil.getRootCause(e);
    String text = e.getClass().getSimpleName() + ": " + e.getMessage();
    return root == e ? text : text + " (caused by " + root.getClass().getSimpleName() + ": " + root.getMessage() + ")";
  }

  /**
   * The first JDK built-in ImageIO reader that recognises the content at the stream's position, or null. Readers from any
   * other plugin on the classpath (JAI, TwelveMonkeys, ...) are ignored: what prep accepts and how compute decodes an image are
   * defined over the JDK readers, so a plugin that happens to be registered first must not change either. The probe leaves the
   * stream where it found it.
   *
   * @throws IOException when a read of the stream fails, which {@link ImageIO#getImageReaders} would report as content
   *     no reader recognises
   */
  static ImageReader firstJdkReader(ImageInputStream in) throws IOException {
    for (ImageReaderSpi provider : jdkProviders(ImageReaderSpi.class)) {
      if (canDecode(provider, in)) {
        return provider.createReaderInstance();
      }
    }
    return null;
  }

  private static boolean canDecode(ImageReaderSpi provider, ImageInputStream in) throws IOException {
    in.mark();
    boolean decodes;
    try {
      decodes = provider.canDecodeInput(in);
    } catch (BlobTruncatedException e) {
      throw e;
    } catch (EOFException e) {
      // the content ends inside the provider's signature
      decodes = false;
    }
    in.reset();
    return decodes;
  }

  /**
   * The first JDK built-in ImageIO writer of {@code format}, or null. Writers from any other plugin are ignored for the reason
   * {@link #firstJdkReader} ignores their readers: a plugin that happens to be registered first must not change the bytes an image
   * is encoded to.
   */
  public static ImageWriter firstJdkWriter(String format) throws IOException {
    for (ImageWriterSpi provider : jdkProviders(ImageWriterSpi.class)) {
      if (Arrays.stream(provider.getFormatNames()).anyMatch(format::equalsIgnoreCase)) {
        return provider.createWriterInstance();
      }
    }
    return null;
  }

  /** The JDK's built-in providers of {@code category}, in ImageIO's order. */
  private static <T extends ImageReaderWriterSpi> List<T> jdkProviders(Class<T> category) {
    List<T> providers = new ArrayList<>();
    IIORegistry.getDefaultInstance().getServiceProviders(category, true).forEachRemaining(provider -> {
      if (provider.getClass().getName().startsWith(JDK_PLUGIN_PACKAGE)) {
        providers.add(provider);
      }
    });
    return providers;
  }

  /** The reader's format name, {@link #normalize normalized}; {@code unknown} when the reader cannot name it. */
  static String formatOf(ImageReader reader) {
    try {
      return normalize(reader.getFormatName());
    } catch (IOException e) {
      return "unknown";
    }
  }

  /** {@code jpg} → {@code jpeg}, {@code tif} → {@code tiff}, otherwise the reader's name in lower case. */
  static String normalize(String formatName) {
    String format = formatName.toLowerCase(Locale.ROOT);
    switch (format) {
      case "jpg":
        return "jpeg";
      case "tif":
        return "tiff";
      default:
        return format;
    }
  }

  /** WebP: RIFF container, then a VP8X (extended), VP8L (lossless) or "VP8 " (lossy) first chunk. */
  private static ImageHeader readWebp(ImageInputStream in) throws ImageHeaderException {
    byte[] header = new byte[WEBP_HEADER_BYTES];
    int read;
    try {
      in.seek(0);
      read = readUpTo(in, header);
    } catch (IOException e) {
      throw new ImageHeaderException("cannot read the image header: " + e.getMessage(), e);
    }
    if (read < WEBP_HEADER_BYTES || !ascii(header, 0, "RIFF") || !ascii(header, 8, "WEBP")) {
      throw new ImageHeaderException("no image reader recognises the content");
    }
    if (ascii(header, 12, "VP8X")) {
      return checked(new ImageHeader(WEBP, 1 + le24(header, 24), 1 + le24(header, 27)));
    }
    if (ascii(header, 12, "VP8L")) {
      if ((header[20] & 0xff) != 0x2f) {
        throw new ImageHeaderException("corrupt webp image header: bad VP8L signature");
      }
      int bits = le24(header, 21) | ((header[24] & 0xff) << 24);
      return checked(new ImageHeader(WEBP, 1 + (bits & 0x3fff), 1 + ((bits >>> 14) & 0x3fff)));
    }
    if (ascii(header, 12, "VP8 ")) {
      if ((header[23] & 0xff) != 0x9d || (header[24] & 0xff) != 0x01 || (header[25] & 0xff) != 0x2a) {
        throw new ImageHeaderException("corrupt webp image header: bad VP8 start code");
      }
      return checked(new ImageHeader(WEBP, le16(header, 26) & 0x3fff, le16(header, 28) & 0x3fff));
    }
    throw new ImageHeaderException("corrupt webp image header: unknown first chunk");
  }

  private static ImageHeader checked(ImageHeader header) throws ImageHeaderException {
    if (header.getWidth() <= 0 || header.getHeight() <= 0) {
      throw new ImageHeaderException("image header declares a non-positive dimension: " + header);
    }
    return header;
  }

  private static int readUpTo(ImageInputStream in, byte[] buffer) throws IOException {
    int total = 0;
    while (total < buffer.length) {
      int n = in.read(buffer, total, buffer.length - total);
      if (n < 0) {
        break;
      }
      total += n;
    }
    return total;
  }

  private static boolean ascii(byte[] bytes, int offset, String expected) {
    return new String(bytes, offset, expected.length(), StandardCharsets.US_ASCII).equals(expected);
  }

  private static int le16(byte[] bytes, int offset) {
    return (bytes[offset] & 0xff) | ((bytes[offset + 1] & 0xff) << 8);
  }

  private static int le24(byte[] bytes, int offset) {
    return le16(bytes, offset) | ((bytes[offset + 2] & 0xff) << 16);
  }
}
