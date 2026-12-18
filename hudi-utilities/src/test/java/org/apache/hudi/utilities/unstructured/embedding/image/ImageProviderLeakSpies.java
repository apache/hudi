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

import com.sun.imageio.plugins.leakspy.JdkNamedSpyReaderSpi;
import com.sun.imageio.plugins.leakspy.JdkNamedSpyWriterSpi;

import javax.imageio.IIOImage;
import javax.imageio.ImageTypeSpecifier;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.metadata.IIOMetadata;
import javax.imageio.spi.IIORegistry;
import javax.imageio.spi.ImageReaderSpi;
import javax.imageio.spi.ImageWriterSpi;
import javax.imageio.stream.ImageOutputStream;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Registers, for the duration of one test, a JDK-named spy provider ({@link JdkNamedSpyReaderSpi} / {@link JdkNamedSpyWriterSpi})
 * that the image code chooses, so a test can check that the chosen reader or writer is disposed.
 */
public final class ImageProviderLeakSpies implements AutoCloseable {

  private final IIORegistry registry = IIORegistry.getDefaultInstance();
  private final JdkNamedSpyReaderSpi spyReader = new JdkNamedSpyReaderSpi();
  private final JdkNamedSpyWriterSpi spyWriter;
  private final ForeignWriterSpi foreignWriter;

  private ImageProviderLeakSpies(JdkNamedSpyWriterSpi spyWriter, ForeignWriterSpi foreignWriter) {
    this.spyWriter = spyWriter;
    this.foreignWriter = foreignWriter;
    registry.registerServiceProvider(spyReader, ImageReaderSpi.class);
    registry.registerServiceProvider(spyWriter, ImageWriterSpi.class);
    // ahead of every other writer of its format already registered (for jpeg: the JDK's own), so the walk meets it first
    String format = spyWriter.getFormatNames()[0];
    List<ImageWriterSpi> others = new ArrayList<>();
    registry.getServiceProviders(ImageWriterSpi.class, false).forEachRemaining(others::add);
    for (ImageWriterSpi other : others) {
      if (other != spyWriter && Arrays.asList(other.getFormatNames()).contains(format)) {
        registry.setOrdering(ImageWriterSpi.class, spyWriter, other);
      }
    }
    if (foreignWriter != null) {
      registry.registerServiceProvider(foreignWriter, ImageWriterSpi.class);
      registry.setOrdering(ImageWriterSpi.class, foreignWriter, spyWriter);
    }
  }

  public static ImageProviderLeakSpies install() {
    return new ImageProviderLeakSpies(new JdkNamedSpyWriterSpi(), null);
  }

  /** The spy writer, ordered after a foreign writer of the same format that creates writers which record their disposal. */
  public static ImageProviderLeakSpies installBehindAForeignWriter() {
    return new ImageProviderLeakSpies(new JdkNamedSpyWriterSpi(), new ForeignWriterSpi());
  }

  /**
   * A JDK-named spy JPEG writer ordered ahead of the JDK's own JPEG writer, so the video frame encoder chooses it. With
   * {@code disposeFails}, its dispose throws {@link JdkNamedSpyWriterSpi#DISPOSE_FAILURE}. While installed, every JPEG write of
   * the JVM that picks the first JDK writer gets the spy, which writes nothing.
   */
  public static ImageProviderLeakSpies installJpeg(boolean disposeFails) {
    return new ImageProviderLeakSpies(new JdkNamedSpyWriterSpi("jpeg", disposeFails), null);
  }

  /** The foreign writer provider of {@link #installBehindAForeignWriter}; null for the other installations. */
  public ForeignWriterSpi foreignWriter() {
    return foreignWriter;
  }

  public JdkNamedSpyReaderSpi spyReader() {
    return spyReader;
  }

  public JdkNamedSpyWriterSpi spyWriter() {
    return spyWriter;
  }

  /** Content the spy reader recognises. */
  public static byte[] spyContent() {
    byte[] content = new byte[64];
    System.arraycopy(JdkNamedSpyReaderSpi.MAGIC, 0, content, 0, JdkNamedSpyReaderSpi.MAGIC.length);
    return content;
  }

  @Override
  public void close() {
    registry.deregisterServiceProvider(spyReader, ImageReaderSpi.class);
    if (foreignWriter != null) {
      registry.deregisterServiceProvider(foreignWriter, ImageWriterSpi.class);
    }
    registry.deregisterServiceProvider(spyWriter, ImageWriterSpi.class);
  }

  /** A foreign (not JDK-named) writer provider of the spy's format; it records every writer it creates and its disposal. */
  public static final class ForeignWriterSpi extends ImageWriterSpi {
    private final List<RecordingWriter> created = new CopyOnWriteArrayList<>();

    ForeignWriterSpi() {
      super("hudi-test-foreign", "1", new String[] {JdkNamedSpyWriterSpi.FORMAT}, null, null, RecordingWriter.class.getName(),
          new Class<?>[] {ImageOutputStream.class}, null, false, null, null, null, null, false, null, null, null, null);
    }

    /** The writers this provider created, in order. */
    public List<RecordingWriter> created() {
      return Collections.unmodifiableList(created);
    }

    @Override
    public boolean canEncodeImage(ImageTypeSpecifier type) {
      return true;
    }

    @Override
    public ImageWriter createWriterInstance(Object extension) {
      RecordingWriter writer = new RecordingWriter(this);
      created.add(writer);
      return writer;
    }

    @Override
    public String getDescription(Locale locale) {
      return "hudi test foreign writer that records its disposal";
    }
  }

  /** A foreign writer that only records whether it was disposed; it writes nothing. */
  public static final class RecordingWriter extends ImageWriter {
    private volatile boolean disposed;

    RecordingWriter(ImageWriterSpi provider) {
      super(provider);
    }

    public boolean disposed() {
      return disposed;
    }

    @Override
    public void dispose() {
      disposed = true;
      super.dispose();
    }

    @Override
    public IIOMetadata getDefaultStreamMetadata(ImageWriteParam param) {
      return null;
    }

    @Override
    public IIOMetadata getDefaultImageMetadata(ImageTypeSpecifier imageType, ImageWriteParam param) {
      return null;
    }

    @Override
    public IIOMetadata convertStreamMetadata(IIOMetadata inData, ImageWriteParam param) {
      return null;
    }

    @Override
    public IIOMetadata convertImageMetadata(IIOMetadata inData, ImageTypeSpecifier imageType, ImageWriteParam param) {
      return null;
    }

    @Override
    public void write(IIOMetadata streamMetadata, IIOImage image, ImageWriteParam param) {
      // writes nothing: this writer only records whether it was disposed
    }
  }
}
