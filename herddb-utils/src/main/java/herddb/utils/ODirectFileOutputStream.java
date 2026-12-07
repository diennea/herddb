/*
 Licensed to Diennea S.r.l. under one
 or more contributor license agreements. See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership. Diennea S.r.l. licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.

 */

package herddb.utils;

import io.netty.util.internal.PlatformDependent;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Implementation of OutputStream which is writing using O_DIRECT flag
 *
 * @author enrico.olivelli
 */
public class ODirectFileOutputStream extends OutputStream {

    private static final OpenOption[] DEFAULT_OPTIONS = new OpenOption[]{StandardOpenOption.CREATE, StandardOpenOption.WRITE};

    final ByteBuffer originalBuffer;
    final ByteBuffer block;
    final FileChannel fc;
    final int batchBlocks;
    final int alignment;
    final int batchSize;
    int writtenBlocks;
    private boolean closed;

    public ODirectFileOutputStream(Path p) throws IOException {
        this(p, 1);
    }

    public ODirectFileOutputStream(Path p, int batchBlocks, OpenOption... options) throws IOException {

        if (options == null || options.length == 0) {
            options = DEFAULT_OPTIONS;
        }

        this.fc = OpenFileUtils.openFileChannelWithO_DIRECT(p, options);

        /* Read alignment after file creation deleting file if in error */
        try {
            this.alignment = (int) OpenFileUtils.getBlockSize(p);
        } catch (IOException e) {
            fc.close();
            Files.delete(p);
            throw e;
        }

        this.batchBlocks = batchBlocks;
        this.batchSize = alignment * batchBlocks;

        this.originalBuffer = ByteBuffer.allocateDirect(batchSize + batchSize);
        this.block = OpenFileUtils.alignedSlice(originalBuffer, alignment);
        ((Buffer) block).position(0);
        ((Buffer) block).limit(batchSize);
    }

    public int getAlignment() {
        return alignment;
    }

    public int getWrittenBlocks() {
        return writtenBlocks;
    }

    public int getBatchBlocks() {
        return batchBlocks;
    }

    @Override
    public void write(int b) throws IOException {
        ensureOpen();
        block.put((byte) b);
        flushIfNeeded();
    }

    private void flushIfNeeded() throws IOException {
        if (block.remaining() == 0) {
            ((Buffer) block).flip();
            fc.write(block);
            writtenBlocks += batchBlocks;
            ((Buffer) block).position(0);
            ((Buffer) block).limit(batchSize);
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        try {
            // this will add padding
            flush(true);
        } finally {
            abort();
        }
    }

    /**
     * Closes the file without writing what is still buffered, and frees the buffer. Once closed, the
     * stream must not be used any more; closing it again has no effect.
     */
    public void abort() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            fc.close();
        } finally {
            PlatformDependent.freeDirectBuffer(originalBuffer);
        }
    }

    @Override
    public void flush() throws IOException {
        ensureOpen();
        // this will add padding
        flush(true);
    }

    /**
     * Once closed, or aborted, the direct buffer has been freed: writing into it would write into
     * native memory no longer owned by this stream.
     */
    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("stream closed");
        }
    }

    private void flush(boolean pad) throws IOException {
        if (((Buffer) block).position() == 0) {
            // nothing to flush
            return;
        }
        if (pad) {
            int remaining = block.remaining() % alignment;
            for (int i = 0; i < remaining; i++) {
                block.put((byte) 0);
            }
        }
        ((Buffer) block).flip();
        fc.write(block);
        writtenBlocks += (((Buffer) block).position()) / alignment;
        ((Buffer) block).position(0);
        ((Buffer) block).limit(batchSize);
    }

    public FileChannel getFc() {
        return fc;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        ensureOpen();
        int remainingInBlock = block.remaining();
        if (remainingInBlock >= len) {
            // simple
            block.put(b, off, len);
            flushIfNeeded();
        } else {
            int end = off + len;
            int pos = off;
            while (pos < end) {
                int remainingToWrite = len - pos;

                if (remainingToWrite > remainingInBlock) {
                    block.put(b, pos, remainingInBlock);
                    flush(false);
                    pos += remainingInBlock;
                    remainingInBlock = block.remaining();
                } else {
                    block.put(b, pos, remainingToWrite);
                    pos += remainingToWrite;
                    flushIfNeeded();
                }
            }
        }
    }

    @Override
    public void write(byte[] b) throws IOException {
        write(b, 0, b.length);
    }

}
