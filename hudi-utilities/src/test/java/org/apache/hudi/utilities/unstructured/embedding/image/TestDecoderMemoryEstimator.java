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

  /**
   * One strip decoded with subsampling: the reader allocates no more than the estimate, and the estimate is not padded.
   * {@code bytesPerPixel} counts every copy of the decoded strip held at once: the packed bytes, the raster of a wider sample
   * type beside them, and the further copies uneven samples (12 bits) and a compressed YCbCr strip pass through.
   */
  @ParameterizedTest(name = "{0} samples of {1} bits, photometric {2}, compression {3}")
  @CsvSource({"1,1,1,1,0.125", "1,4,1,1,0.5", "1,8,1,1,1", "3,8,2,1,3", "3,8,2,8,3", "4,8,2,1,4",
      "1,16,1,1,4", "1,16,1,8,4", "3,16,2,1,12", "4,16,2,8,16", "1,12,1,1,5", "3,12,2,1,15", "3,32,2,1,24",
      "3,8,6,1,3", "3,8,6,8,9"})
  void tiffStripAllocatesNoMoreThanTheEstimate(int samples, int bits, int photometric, int compression, double bytesPerPixel) throws IOException {
    byte[] strip = new byte[(int) (PIXELS * samples * bits / 8)];
    if (compression == 8) {
      ByteArrayOutputStream deflated = new ByteArrayOutputStream();
      try (DeflaterOutputStream out = new DeflaterOutputStream(deflated)) {
        out.write(strip);
      }
      strip = deflated.toByteArray();
    }
    byte[] tiff = ImageFixtures.singleStripTiff(WIDTH, HEIGHT, samples, bits, photometric, compression, strip);
    long estimate = estimate(tiff);
    assertEquals((long) (PIXELS * bytesPerPixel) + (compression == 8 ? strip.length : 0), estimate);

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
      assertTrue(allocated <= estimate + READER_OVERHEAD_BYTES, "allocated " + allocated + ", estimated " + estimate);
      // the rows and columns past the last subsampled pixel (up to 15 of each) are not read
      assertTrue(allocated >= estimate * 0.97, "allocated " + allocated + ", estimated " + estimate);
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
    ByteBuffer bytes = ByteBuffer.wrap(tiff);
    bytes.order(tiff[0] == 'I' ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN);
    int ifd = bytes.getInt(4);
    for (int entry = ifd + 2; entry < ifd + 2 + bytes.getShort(ifd) * 12; entry += 12) {
      int tag = bytes.getShort(entry) & 0xffff;
      if (tag == 322 || tag == 323) {
        bytes.putShort(entry + 2, (short) 4).putInt(entry + 8, Integer.MAX_VALUE);
      }
    }
    assertEquals(Long.MAX_VALUE, estimate(tiff));
  }

  @Test
  void rowsAndCoefficientsOfTheOtherFormats() throws IOException {
    assertEquals(3 * 400 * 3, estimate(ImageFixtures.image("png", 400, 300)), "three RGB rows");
    assertEquals(400, estimate(ImageFixtures.image("gif", 400, 300)), "one row of indexes");
    assertEquals(1204, estimate(ImageFixtures.uncompressedBmp(401, 300, 24)), "one row padded to 4 bytes");
    assertEquals(0, estimate(ImageFixtures.image("jpeg", 400, 300)), "baseline keeps no coefficients");
    // 4:2:0: 50 x 38 luma blocks and twice 25 x 19 chroma blocks, of 64 two-byte coefficients
    assertEquals((50 * 38 + 2 * 25 * 19) * 128, estimate(ImageFixtures.progressiveJpeg(400, 300)));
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
