/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NullSpliceRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Format reader for format {@code clickhouse}: reads a {@code clickhouse://} storage object by
 * querying the table over HTTP with {@code FORMAT ArrowStream} and converting the batches to
 * ES|QL pages with the core {@code ArrowToEsql} mapping.
 *
 * <p>Pushed down to ClickHouse: column projection, {@code LIMIT}, and row-count-only reads
 * (an empty projection, e.g. {@code STATS COUNT(*)}, becomes a single {@code SELECT count()}).
 * Filters and other aggregations run in ES|QL on the returned rows.
 *
 * <p>The reader does not use the object's byte stream. It takes the authenticated session from
 * the object's {@link ClickHouseIdentity} and sends its own query; see that class for why.
 */
final class ClickHouseFormatReader implements FormatReader {

    /** Positions per page on the row-count-only path, where pages carry no blocks. */
    private static final int COUNT_ONLY_PAGE_POSITIONS = 1 << 20;

    private final BlockFactory blockFactory;

    ClickHouseFormatReader(Settings settings, BlockFactory blockFactory) {
        this.blockFactory = blockFactory;
    }

    private static ClickHouseIdentity identity(StorageObject object) {
        if (object.storageIdentity() instanceof ClickHouseIdentity identity) {
            return identity;
        }
        throw new IllegalArgumentException(
            "format [clickhouse] can only read clickhouse:// or ch:// locations, got [" + object.path().scheme() + "://]"
        );
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        ClickHouseIdentity identity = identity(object);
        ClickHouseTarget target = identity.target(object.path());
        Map<String, String> tableColumns = ClickHouseColumns.describe(identity.http(), target);
        String sql = "SELECT " + ClickHouseColumns.selectList(tableColumns, null) + " FROM " + target.qualifiedTable() + " LIMIT 0";
        try (
            InputStream in = identity.http().arrowStream(sql, null, ClickHouseHttp.defaultFormatSettings(0));
            BufferAllocator allocator = new RootAllocator();
            ArrowStreamReader reader = ClickHouseArrowStream.open(in, allocator)
        ) {
            List<Attribute> schema = ClickHouseTypeMapping.toAttributes(reader.getVectorSchemaRoot().getSchema());
            return new SimpleSourceMetadata(schema, formatName(), object.path().toString());
        }
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        ClickHouseIdentity identity = identity(object);
        ClickHouseHttp http = identity.http();
        ClickHouseTarget target = identity.target(object.path());
        int rowLimit = context.rowLimit();
        boolean limited = rowLimit != NO_LIMIT && rowLimit >= 0;

        List<String> columns = dataColumns(context);
        if (columns != null && columns.isEmpty()) {
            // Row-count-only read: nothing is projected, so only the number of rows matters.
            long rows = Long.parseLong(http.scalar("SELECT count() FROM " + target.qualifiedTable()));
            return new CountOnlyIterator(limited ? Math.min(rows, rowLimit) : rows);
        }

        // Same per-type read expressions as metadata(), so the batches match the resolved schema.
        String select = ClickHouseColumns.selectList(ClickHouseColumns.describe(http, target), columns);
        StringBuilder sql = new StringBuilder("SELECT ").append(select).append(" FROM ").append(target.qualifiedTable());
        if (limited) {
            sql.append(" LIMIT ").append(rowLimit);
        }
        String queryId = "esql-" + UUID.randomUUID();
        InputStream in = http.arrowStream(sql.toString(), queryId, ClickHouseHttp.defaultFormatSettings(context.batchSize()));
        boolean success = false;
        try {
            ClickHousePageIterator pages = new ClickHousePageIterator(http, queryId, in, columns, blockFactory);
            success = true;
            return pages;
        } finally {
            if (success == false) {
                in.close();
            }
        }
    }

    /**
     * The table columns to select, in output order: {@code null} for all columns, empty for a
     * row-count-only read. The synthetic row-position column is dropped; {@link #rowPositionStrategy()}
     * splices it back as nulls.
     */
    private static List<String> dataColumns(FormatReadContext context) {
        List<String> projected = context.projectedColumns();
        if (projected == null) {
            if (context.readSchema() == null) {
                return null;
            }
            projected = context.readSchema().stream().map(Attribute::name).toList();
        }
        List<String> columns = new ArrayList<>(projected.size());
        for (String column : projected) {
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(column) == false) {
                columns.add(column);
            }
        }
        return columns;
    }

    @Override
    public String formatName() {
        return ClickHouseDataSourcePlugin.FORMAT;
    }

    @Override
    public List<String> fileExtensions() {
        return List.of();
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        // No format-level options: connection settings belong to the storage provider.
        return Configured.empty(this);
    }

    @Override
    public boolean supportsWholeFileCompression() {
        return false;
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return new NullSpliceRowPositionStrategy(blockFactory, "a ClickHouse table has no stable row position");
    }

    @Override
    public void close() {}

    /** Pages with positions but no blocks, for reads that project no columns. */
    private static final class CountOnlyIterator implements CloseableIterator<Page> {
        private long remaining;

        CountOnlyIterator(long rows) {
            this.remaining = rows;
        }

        @Override
        public boolean hasNext() {
            return remaining > 0;
        }

        @Override
        public Page next() {
            int positions = (int) Math.min(remaining, COUNT_ONLY_PAGE_POSITIONS);
            remaining -= positions;
            return new Page(positions);
        }

        @Override
        public void close() {}
    }
}
