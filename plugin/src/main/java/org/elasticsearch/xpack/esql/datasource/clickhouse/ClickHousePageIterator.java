/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Turns a ClickHouse {@code FORMAT ArrowStream} HTTP response into ES|QL pages, one page per
 * non-empty Arrow batch. Closing before the stream is exhausted (LIMIT satisfied upstream, task
 * cancelled) also asks ClickHouse to kill the query.
 */
final class ClickHousePageIterator implements CloseableIterator<Page> {

    private final ClickHouseHttp http;
    private final String queryId;
    private final InputStream stream;
    private final ArrowStreamReader reader;
    /** Output columns in order, or {@code null} for every column of the stream. */
    private final List<String> columns;
    private final BlockFactory blockFactory;
    private boolean hasNextBatch;
    private boolean closed;

    ClickHousePageIterator(ClickHouseHttp http, String queryId, InputStream stream, List<String> columns, BlockFactory blockFactory) {
        this.http = http;
        this.queryId = queryId;
        this.stream = stream;
        this.columns = columns;
        this.blockFactory = blockFactory;
        this.reader = ClickHouseArrowStream.open(stream, blockFactory.arrowAllocator());
        boolean success = false;
        try {
            this.hasNextBatch = advance();
            success = true;
        } finally {
            if (success == false) {
                closeQuietly();
            }
        }
    }

    @Override
    public boolean hasNext() {
        return hasNextBatch;
    }

    @Override
    public Page next() {
        if (hasNextBatch == false) {
            throw new NoSuchElementException();
        }
        try {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            int rowCount = root.getRowCount();
            int width = columns == null ? root.getFieldVectors().size() : columns.size();
            Block[] blocks = new Block[width];
            boolean success = false;
            try {
                for (int col = 0; col < width; col++) {
                    FieldVector vector = columns == null ? root.getVector(col) : root.getVector(columns.get(col));
                    if (vector == null) {
                        throw new IllegalStateException("ClickHouse response is missing projected column [" + columns.get(col) + "]");
                    }
                    blocks[col] = ClickHouseTypeMapping.toBlock(vector, rowCount, blockFactory);
                }
                success = true;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
            Page page = new Page(rowCount, blocks);
            boolean advanced = false;
            try {
                hasNextBatch = advance();
                advanced = true;
            } finally {
                if (advanced == false) {
                    page.releaseBlocks();
                }
            }
            return page;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed reading ClickHouse Arrow batch", e);
        }
    }

    /** Moves to the next non-empty batch; false at end of stream. */
    private boolean advance() {
        try {
            while (reader.loadNextBatch()) {
                if (reader.getVectorSchemaRoot().getRowCount() > 0) {
                    return true;
                }
            }
            return false;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed reading from ClickHouse: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        if (hasNextBatch) {
            // Abandoned mid-stream: stop the server-side query instead of letting it run to completion.
            http.killQuery(queryId);
        }
        try {
            reader.close();
        } finally {
            stream.close();
        }
    }

    private void closeQuietly() {
        try {
            reader.close();
        } catch (Exception e) {
            // best effort on a failed open
        }
        try {
            stream.close();
        } catch (IOException e) {
            // best effort on a failed open
        }
    }
}
