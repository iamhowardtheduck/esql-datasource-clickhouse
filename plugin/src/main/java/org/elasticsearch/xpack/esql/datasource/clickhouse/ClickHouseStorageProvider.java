/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.TestConnectionNotSupportedException;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * {@link StorageProvider} for {@code clickhouse://host[:port]/database/table} locations.
 *
 * <p>A ClickHouse table is not a byte-addressable object, but the file source only needs three
 * things from storage here: an object for the location, an identity, and a byte stream. The stream
 * of a {@link ClickHouseStorageObject} is the table's {@code SELECT * ... FORMAT ArrowStream}
 * response; {@link ClickHouseFormatReader} normally bypasses it and sends its own pushed-down query
 * through the session carried on the object's {@link ClickHouseIdentity}.
 *
 * <p>The provider owns one {@link ClickHouseHttp} session per endpoint it has been asked about,
 * all built from the data source's credentials, and closes them when it is closed.
 */
public final class ClickHouseStorageProvider implements StorageProvider {

    /** Data-source settings this provider claims. Shared with the CRUD validator. */
    static final Set<String> CONFIG_KEYS = Set.of(
        "endpoint",
        "database",
        "username",
        "password",
        "secure",
        "connect_timeout_ms",
        "request_timeout_ms"
    );

    private final Map<String, Object> config;
    private final Map<String, ClickHouseHttp> sessions = new ConcurrentHashMap<>();
    private volatile boolean closed;

    ClickHouseStorageProvider(Map<String, Object> config) {
        this.config = config == null ? Map.of() : new HashMap<>(config);
    }

    static StorageProviderFactory factory() {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(org.elasticsearch.common.settings.Settings settings) {
                return new ClickHouseStorageProvider(Map.of());
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(
                org.elasticsearch.common.settings.Settings settings,
                Map<String, Object> config
            ) {
                if (config == null || config.isEmpty()) {
                    return Configured.empty(new ClickHouseStorageProvider(Map.of()));
                }
                Set<String> consumed = config.keySet().stream().filter(CONFIG_KEYS::contains).collect(Collectors.toUnmodifiableSet());
                // Non-secret identity: every claimed setting except the password, in a stable order.
                Map<String, String> canonical = new TreeMap<>();
                for (String key : consumed) {
                    if ("password".equals(key) == false) {
                        canonical.put(key, Objects.toString(config.get(key), ""));
                    }
                }
                String secretIdentity = Objects.requireNonNullElse(
                    StorageIdentity.digestSecret(Objects.toString(config.get("password"), null)),
                    ""
                );
                return new Configured<>(new ClickHouseStorageProvider(config), consumed, canonical.toString(), secretIdentity);
            }

            /**
             * Probe behind {@code POST /_query/data_source/_test}. The endpoint normally lives in the
             * dataset resource URI, so a data source without an {@code endpoint} setting is reported
             * as untestable rather than failed; with one, {@code SELECT 1} checks reachability and
             * credentials.
             */
            @Override
            public void testConnection(Map<String, Object> config) throws IOException {
                String endpoint = config == null ? null : Objects.toString(config.get("endpoint"), null);
                if (endpoint == null) {
                    throw new TestConnectionNotSupportedException(
                        "clickhouse data source has no [endpoint] setting",
                        "no [endpoint] setting on this data source; create a dataset to validate access"
                    );
                }
                try (
                    ClickHouseHttp http = ClickHouseHttp.from(endpoint, config);
                    InputStream in = http.arrowStream("SELECT 1", null, Map.of())
                ) {
                    in.readAllBytes();
                }
            }
        };
    }

    private ClickHouseStorageObject object(StoragePath path, long length, Instant lastModified) {
        validateScheme(path);
        if (closed) {
            throw new IllegalStateException("ClickHouse storage provider is closed");
        }
        ClickHouseTarget target = ClickHouseTarget.parse(path.toString(), config);
        ClickHouseHttp http = sessions.computeIfAbsent(target.endpoint(), endpoint -> ClickHouseHttp.from(endpoint, config));
        ClickHouseIdentity identity = new ClickHouseIdentity(
            target.endpoint(),
            Objects.toString(config.get("username"), "default"),
            StorageIdentity.digestSecret(Objects.toString(config.get("password"), null)),
            http,
            config
        );
        return new ClickHouseStorageObject(path, target, identity, length, lastModified);
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return object(path, 0L, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return object(path, length, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return object(path, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        throw new UnsupportedOperationException("ClickHouse does not support directory listing");
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) {
        return null; // no directory listing for a live table
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        validateScheme(path);
        // The table is verified for real, with credentials, when the reader resolves its schema;
        // reporting it present here lets resolution reach that probe and its precise error.
        return true;
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of("clickhouse", "ch");
    }

    @Override
    public boolean supportsStableMetadata() {
        // A live table has no last-modified identity to key a schema/stats cache entry on.
        return false;
    }

    @Override
    public void close() {
        closed = true;
        sessions.values().forEach(ClickHouseHttp::close);
        sessions.clear();
    }

    private static void validateScheme(StoragePath path) {
        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        if ("clickhouse".equals(scheme) == false && "ch".equals(scheme) == false) {
            throw new IllegalArgumentException("ClickHouseStorageProvider only supports clickhouse:// and ch:// schemes, got: " + scheme);
        }
    }

    static final class ClickHouseStorageObject implements StorageObject {

        private final StoragePath path;
        private final ClickHouseTarget target;
        private final ClickHouseIdentity identity;
        private final long knownLength;
        private final Instant knownLastModified;

        ClickHouseStorageObject(StoragePath path, ClickHouseTarget target, ClickHouseIdentity identity, long length, Instant lastModified) {
            this.path = path;
            this.target = target;
            this.identity = identity;
            this.knownLength = length;
            this.knownLastModified = lastModified;
        }

        /** No I/O counters: reads are accounted by ClickHouse, not as object-store requests. */
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        /** The whole table as an Arrow stream. The reader normally sends a narrower query itself. */
        @Override
        public InputStream newStream() throws IOException {
            return identity.http().arrowStream("SELECT * FROM " + target.qualifiedTable(), null, ClickHouseHttp.defaultFormatSettings(0));
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            if (position == 0) {
                return newStream();
            }
            throw new IOException("ClickHouse tables are read as one Arrow stream; ranged reads are not supported");
        }

        @Override
        public long length() throws IOException {
            return knownLength;
        }

        @Override
        public Instant lastModified() throws IOException {
            return knownLastModified;
        }

        @Override
        public boolean exists() throws IOException {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return identity;
        }
    }
}
