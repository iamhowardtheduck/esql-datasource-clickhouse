/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.Map;
import java.util.Objects;

/**
 * Storage identity of a ClickHouse object: endpoint plus credential identity, so objects read with
 * different credentials never share a cache entry.
 *
 * <p>It also carries the live {@link ClickHouseHttp} session (excluded from equality). The
 * framework hands a format reader only a {@code StorageObject}, usually wrapped in budgeting and
 * concurrency decorators that expose nothing but byte streams; every decorator is required to
 * delegate {@code storageIdentity()}, which makes the identity the one reliable way for
 * {@link ClickHouseFormatReader} to reach the session and send a query tailored to the read
 * (projection and LIMIT pushed down) instead of streaming {@code SELECT *}.
 */
final class ClickHouseIdentity implements StorageIdentity {

    private final String endpoint;
    private final String username;
    private final String secretDigest;
    private final transient ClickHouseHttp http;
    private final transient Map<String, Object> config;

    ClickHouseIdentity(String endpoint, String username, String secretDigest, ClickHouseHttp http, Map<String, Object> config) {
        this.endpoint = endpoint;
        this.username = username;
        this.secretDigest = secretDigest;
        this.http = http;
        this.config = config;
    }

    ClickHouseHttp http() {
        return http;
    }

    /** Parses a location with the data source's settings (default database, secure flag). */
    ClickHouseTarget target(StoragePath path) {
        return ClickHouseTarget.parse(path.toString(), config);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ClickHouseIdentity other
            && Objects.equals(endpoint, other.endpoint)
            && Objects.equals(username, other.username)
            && Objects.equals(secretDigest, other.secretDigest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(endpoint, username, secretDigest);
    }

    @Override
    public String toString() {
        return "ClickHouseIdentity[" + endpoint + ", user=" + username + "]";
    }
}
