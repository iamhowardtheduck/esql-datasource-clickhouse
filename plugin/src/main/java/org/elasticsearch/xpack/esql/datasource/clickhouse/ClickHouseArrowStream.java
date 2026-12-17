/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.MessageResult;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;

/**
 * Opens a ClickHouse {@code FORMAT ArrowStream} response for reading, checking the start of every
 * message before Arrow sees it.
 *
 * <p>When a query fails after ClickHouse has sent HTTP 200, the error text is written into the body
 * where the next Arrow message would start. Arrow's own reader takes the first four characters as a
 * message length ({@code "Code"} is 1.7 GB) and allocates that much heap, which can take the node
 * down with an OutOfMemoryError. Arrow also treats a body that just stops as a normal end of stream,
 * which would return partial rows as if they were the full result. Both are errors here.
 */
final class ClickHouseArrowStream {

    /** Marker in front of every message, including the end-of-stream one. */
    private static final int CONTINUATION = 0xFFFFFFFF;
    private static final int PREFIX_BYTES = 8;
    /** Message metadata describes the columns, not the rows, so real ones are far smaller. */
    private static final int MAX_METADATA_BYTES = 64 * 1024 * 1024;
    private static final int MAX_ERROR_BYTES = 8 * 1024;

    private ClickHouseArrowStream() {}

    static ArrowStreamReader open(InputStream in, BufferAllocator allocator) {
        return new ArrowStreamReader(new CheckedMessageReader(new PushbackInputStream(in, PREFIX_BYTES), allocator), allocator);
    }

    private static final class CheckedMessageReader extends MessageChannelReader {

        private final PushbackInputStream stream;

        CheckedMessageReader(PushbackInputStream stream, BufferAllocator allocator) {
            super(new ReadChannel(Channels.newChannel(stream)), allocator);
            this.stream = stream;
        }

        @Override
        public MessageResult readNext() throws IOException {
            byte[] prefix = stream.readNBytes(PREFIX_BYTES);
            if (prefix.length < PREFIX_BYTES) {
                throw new EOFException("ClickHouse response ended before the end of the result");
            }
            ByteBuffer header = ByteBuffer.wrap(prefix).order(ByteOrder.LITTLE_ENDIAN);
            int marker = header.getInt();
            int metadataLength = header.getInt();
            if (marker != CONTINUATION) {
                throw new IOException("ClickHouse failed while sending the result: " + errorText(prefix));
            }
            if (metadataLength < 0 || metadataLength > MAX_METADATA_BYTES) {
                throw new IOException("Invalid Arrow message length [" + metadataLength + "] in ClickHouse response");
            }
            stream.unread(prefix);
            return super.readNext();
        }

        private String errorText(byte[] prefix) {
            byte[] text = new byte[MAX_ERROR_BYTES];
            System.arraycopy(prefix, 0, text, 0, prefix.length);
            int length = prefix.length;
            try {
                int read;
                while (length < text.length && (read = stream.read(text, length, text.length - length)) > 0) {
                    length += read;
                }
            } catch (IOException e) {
                // ClickHouse breaks the connection off after the error; report what arrived.
            }
            return new String(text, 0, length, StandardCharsets.UTF_8).replace("__exception__", "").strip();
        }
    }
}
