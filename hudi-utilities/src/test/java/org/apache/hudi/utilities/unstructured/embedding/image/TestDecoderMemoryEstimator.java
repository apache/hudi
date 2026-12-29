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

import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.imageio.ImageReadParam;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.zip.DeflaterOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The estimate against the sizes the formats fix, and for TIFF against the bytes the JDK reader allocates. */
class TestDecoderMemoryEstimator {

  private static final int WIDTH = 2048;
  private static final int HEIGHT = 1024;
  private static final long PIXELS = (long) WIDTH * HEIGHT;
  /** The subsampled destination, the reader's tables and its stream buffers. */
  private static final long READER_OVERHEAD_BYTES = 1024 * 1024;
  private static final int ROWS_PER_STRIP = 278;
  private static final int TILE_WIDTH = 322;
  private static final int TILE_LENGTH = 323;
  private static final int UNKNOWN_TAG = 65000;

  /**
   * One strip decoded with subsampling: the reader allocates no more than the estimate, and the estimate is not padded.
   * {@code bytesPerPixel} counts every copy of the decoded strip held at once: the packed bytes, the raster of a wider sample
   * type beside them, and the further copies uneven samples (12 bits) and a compressed YCbCr strip pass through.
   */
  @ParameterizedTest(name = "{0} samples of {1} bits, photometric {2}, compression {3}")
  @CsvSource({"1,1,1,1,0.125", "1,4,1,1,0.5", "1,8,1,1,1", "3,8,2,1,3", "3,8,2,8,3", "4,8,2,1,4",
      "1,16,1,1,4", "1,16,1,8,4", "3,16,2,1,12", "4,16,2,8,16", "1,12,1,1,5", "3,12,2,1,15", "3,32,2,1,24",
      "3,8,6,1,3", "3,8,6,8,9", "3,8,6,7,3"})
  void tiffStripAllocatesNoMoreThanTheEstimate(int samples, int bits, int photometric, int compression, double bytesPerPixel) throws IOException {
    byte[] strip = new byte[(int) (PIXELS * samples * bits / 8)];
    if (compression == 8) {
      ByteArrayOutputStream deflated = new ByteArrayOutputStream();
      try (DeflaterOutputStream out = new DeflaterOutputStream(deflated)) {
        out.write(strip);
      }
      strip = deflated.toByteArray();
    } else if (compression == 7) {
      strip = ImageFixtures.image("jpeg", WIDTH, HEIGHT);
    }
    byte[] tiff = ImageFixtures.singleStripTiff(WIDTH, HEIGHT, samples, bits, photometric, compression, strip);
    long estimate = estimate(tiff);
    assertEquals((long) (PIXELS * bytesPerPixel) + (compression == 1 ? 0 : strip.length), estimate);
    long allocated = allocatedBySubsampledRead(tiff);
    assertTrue(allocated <= estimate + READER_OVERHEAD_BYTES, "allocated " + allocated + ", estimated " + estimate);
    // the rows and columns past the last subsampled pixel (up to 15 of each) are not read
    assertTrue(allocated >= estimate * 0.97, "allocated " + allocated + ", estimated " + estimate);
  }

  /** The CCITT decompressors keep the color changes of two rows, an int per pixel: most of the memory of a wide strip of few rows. */
  @ParameterizedTest
  @ValueSource(strings = {"CCITT RLE", "CCITT T.4", "CCITT T.6"})
  void wideCcittStripCountsTheColorChanges(String compression) throws IOException {
    byte[] tiff = ImageFixtures.bilevelTiff(1_000_000, 1, compression);
    long estimate = estimate(tiff);
    long allocated = allocatedBySubsampledRead(tiff);
    assertTrue(allocated <= estimate + READER_OVERHEAD_BYTES, "allocated " + allocated + ", estimated " + estimate);
    assertTrue(allocated >= estimate * 0.97, "allocated " + allocated + ", estimated " + estimate);
  }

  private static long allocatedBySubsampledRead(byte[] tiff) throws IOException {
    // read through the stream compute uses: it keeps no copy of the file
    try (ImageInputStream in = new SeekableBlobImageInputStream(new TestImageHeaderPrefixRead.CountingBlob(tiff))) {
      ImageReader reader = ImageHeaderReader.firstJdkReader(in);
      reader.setInput(in, true, true);
      ImageReadParam param = reader.getDefaultReadParam();
      param.setSourceSubsampling(16, 16, 0, 0);
      ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      long before = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
      reader.read(0, param);
      long allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - before;
      reader.dispose();
      return allocated;
    }
  }

  /** Rows are padded to a byte: a one-pixel-wide bilevel strip takes a byte per row, not a bit. */
  @Test
  void tiffRowsArePaddedToAByte() throws IOException {
    assertEquals(1000, estimate(ImageFixtures.singleStripTiff(1, 1000, 1, 1, 1, 1, new byte[1000])));
  }

  /** Tile dimensions whose product overflows must reach the budget's refusal, not slip under it. */
  @Test
  void overflowingTileIsTheLargestEstimate() throws IOException {
    byte[] tiff = ImageFixtures.tiledTiff(256, 256, 64);
    patchTag(tiff, TILE_WIDTH, TILE_WIDTH, Integer.MAX_VALUE);
    patchTag(tiff, TILE_LENGTH, TILE_LENGTH, Integer.MAX_VALUE);
    assertEquals(Long.MAX_VALUE, estimate(tiff));
  }

  /** A malformed header with one tile dimension: the reader takes that one from the tile tag and the other from the image. */
  @Test
  void eachTileTagCountsOnItsOwn() throws IOException {
    byte[] lengthOnly = ImageFixtures.tiledTiff(256, 128, 64);
    patchTag(lengthOnly, TILE_WIDTH, UNKNOWN_TAG, 0);
    assertEquals(3 * 256 * 64, estimate(lengthOnly));
    byte[] widthOnly = ImageFixtures.tiledTiff(256, 128, 64);
    patchTag(widthOnly, TILE_LENGTH, UNKNOWN_TAG, 0);
    patchTag(widthOnly, TILE_WIDTH, TILE_WIDTH, 1000);
    assertEquals(3 * 1000 * 128, estimate(widthOnly), "a tile wider than the image is read whole");
    byte[] unlimitedRows = ImageFixtures.tiledTiff(256, 128, 64);
    patchTag(unlimitedRows, TILE_LENGTH, ROWS_PER_STRIP, -1);
    assertEquals(3 * 64 * 128, estimate(unlimitedRows), "2^32 - 1 rows per strip stand for the image's height");
    // a tile length has no such default: the reader takes it as it is and decodes no tile, so the budget must refuse the file
    byte[] unlimitedLength = ImageFixtures.tiledTiff(256, 128, 64);
    patchTag(unlimitedLength, TILE_LENGTH, TILE_LENGTH, -1);
    assertEquals(3 * 64 * 0xFFFFFFFFL, estimate(unlimitedLength));
    patchTag(unlimitedLength, TILE_WIDTH, UNKNOWN_TAG, 0);
    assertEquals(3 * 256 * 0xFFFFFFFFL, estimate(unlimitedLength));
  }

  /** Makes the entry of {@code tag} in the first directory a LONG {@code value} of {@code newTag}. */
  private static void patchTag(byte[] tiff, int tag, int newTag, int value) {
    ByteBuffer bytes = ByteBuffer.wrap(tiff);
    bytes.order(tiff[0] == 'I' ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
    int ifd = bytes.getInt(4);
    for (int entry = ifd + 2; entry < ifd + 2 + bytes.getShort(ifd) * 12; entry += 12) {
      if ((bytes.getShort(entry) & 0xffff) == tag) {
        bytes.putShort(entry, (short) newTag).putShort(entry + 2, (short) 4).putInt(entry + 8, value);
      }
    }
  }

  @Test
  void rowsAndCoefficientsOfTheOtherFormats() throws IOException {
    assertEquals(3 * 400 * 3, estimate(ImageFixtures.image("png", 400, 300)), "three RGB rows");
    assertEquals(400, estimate(ImageFixtures.image("gif", 400, 300)), "one row of indexes");
    assertEquals(1204, estimate(ImageFixtures.uncompressedBmp(401, 300, 24)), "one row padded to 4 bytes");
    assertEquals(0, estimate(ImageFixtures.image("jpeg", 400, 300)), "baseline keeps no coefficients");
    // 4:2:0: 50 x 38 luma blocks and twice 25 x 19 chroma blocks, of 64 two-byte coefficients
    assertEquals((50 * 38 + 2 * 25 * 19) * 128, estimate(ImageFixtures.progressiveJpeg(400, 300)));
    // 53 luma blocks across are padded to the sampling factor 2
    assertEquals((54 * 38 + 2 * 27 * 19) * 128, estimate(ImageFixtures.progressiveJpeg(420, 300)));
  }

  /** A frame whose first scan holds one of its components has more scans, so libjpeg keeps its coefficients like a progressive one's. */
  @Test
  void baselineJpegOfSeveralScansKeepsItsCoefficients() throws IOException {
    byte[] jpeg = ImageFixtures.image("jpeg", 400, 300);
    int scan = indexOf(jpeg, 0xDA);
    ByteArrayOutputStream firstScanOfOne = new ByteArrayOutputStream();
    firstScanOfOne.write(jpeg, 0, scan);
    firstScanOfOne.write(new byte[] {(byte) 0xFF, (byte) 0xDA, 0, 8, 1, 1, 0, 0, 63, 0});
    firstScanOfOne.write(jpeg, scan + 14, jpeg.length - scan - 14);
    assertEquals((50 * 38 + 2 * 25 * 19) * 128, estimate(firstScanOfOne.toByteArray()));
  }

  /** Cameras write Exif ahead of the JFIF segment: such a photo decodes, though the JDK refuses to build its metadata. */
  @Test
  void jpegWithExifAheadOfJfifIsEstimated() throws IOException {
    byte[] jpeg = ImageFixtures.progressiveJpeg(400, 300);
    ByteArrayOutputStream exifFirst = new ByteArrayOutputStream();
    exifFirst.write(jpeg, 0, 2);
    exifFirst.write(new byte[] {(byte) 0xFF, (byte) 0xE1, 0, 10, 'E', 'x', 'i', 'f', 0, 0, (byte) 0xFF, (byte) 0xDA});
    exifFirst.write(jpeg, 2, jpeg.length - 2);
    assertEquals((50 * 38 + 2 * 25 * 19) * 128, estimate(exifFirst.toByteArray()));
  }

  /** The reader takes the image behind a leading datastream of tables only and flushes the stream up to it. */
  @Test
  void jpegBehindATablesOnlyDatastreamIsEstimated() throws IOException {
    byte[] jpeg = ImageFixtures.progressiveJpeg(400, 300);
    int tables = indexOf(jpeg, 0xDB);
    int length = 2 + ((jpeg[tables + 2] & 0xff) << 8 | jpeg[tables + 3] & 0xff);
    ByteArrayOutputStream tablesFirst = new ByteArrayOutputStream();
    tablesFirst.write(jpeg, 0, 2);
    tablesFirst.write(jpeg, tables, length);
    tablesFirst.write(new byte[] {(byte) 0xFF, (byte) 0xD9});
    tablesFirst.write(jpeg, 0, jpeg.length);
    assertEquals((50 * 38 + 2 * 25 * 19) * 128, estimate(tablesFirst.toByteArray()));
  }

  /** The estimate reads the segments itself, whatever byte order the stream was left in. */
  @Test
  void jpegIsNotReadPastItsFirstScanHeader() throws IOException {
    TestImageHeaderPrefixRead.CountingBlob blob = new TestImageHeaderPrefixRead.CountingBlob(ImageFixtures.image("jpeg", 4000, 3000));
    try (ImageInputStream in = new SeekableBlobImageInputStream(blob)) {
      in.setByteOrder(ByteOrder.LITTLE_ENDIAN);
      ImageReader reader = ImageHeaderReader.firstJdkReader(in);
      reader.setInput(in, true, true);
      ImageHeader header = ImageHeaderReader.headerOf(reader);
      long before = blob.bytesRead;
      long position = in.getStreamPosition();
      assertEquals(0, DecoderMemoryEstimator.estimateBytes(reader, header, null));
      assertTrue(blob.bytesRead - before < 1024, "read " + (blob.bytesRead - before) + " of " + blob.bytes.length);
      assertEquals(position, in.getStreamPosition());
      reader.dispose();
    }
  }

  /** The offset of the first {@code marker} (its 0xFF byte) in {@code jpeg}. */
  private static int indexOf(byte[] jpeg, int marker) {
    int at = 0;
    while ((jpeg[at] & 0xff) != 0xff || (jpeg[at + 1] & 0xff) != marker) {
      at++;
    }
    return at;
  }

  /** The readers of a BMP hold an RLE bitmap twice; one with an embedded JPEG is decoded at full size, so it is refused. */
  @Test
  void bmpBitmapsReadWhole() throws IOException {
    ImageHeader header = new ImageHeader("bmp", 400, 300);
    byte[] bmp = new byte[38];
    ByteBuffer fields = ByteBuffer.wrap(bmp).order(ByteOrder.LITTLE_ENDIAN);
    fields.putInt(14, 40).putInt(30, 1).putInt(34, 5000);
    assertEquals(2 * 5000 + 4 * 400, DecoderMemoryEstimator.estimateBytes(null, header, bmp));
    fields.putInt(34, 0).putInt(2, 7000).putInt(10, 1000);
    assertEquals(2 * 6000 + 4 * 400, DecoderMemoryEstimator.estimateBytes(null, header, bmp), "no image size: the rest of the file");
    fields.putInt(30, 4);
    assertThrows(ImageRefusedException.class, () -> DecoderMemoryEstimator.estimateBytes(null, header, bmp));
  }

  private static long estimate(byte[] image) throws IOException {
    try (ImageInputStream in = ImageFixtures.source(image).open()) {
      ImageReader reader = ImageHeaderReader.firstJdkReader(in);
      byte[] prefix = DecoderMemoryEstimator.headerPrefix(in);
      reader.setInput(in, true, true);
      try {
        return DecoderMemoryEstimator.estimateBytes(reader, ImageHeaderReader.headerOf(reader), prefix);
      } finally {
        reader.dispose();
      }
    }
  }
}
