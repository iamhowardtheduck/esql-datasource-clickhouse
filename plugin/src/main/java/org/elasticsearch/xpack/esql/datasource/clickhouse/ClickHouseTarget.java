/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import java.net.URI;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Parsed {@code clickhouse://host[:port]/database/table} target plus identifier hygiene.
 *
 * <p>Identifiers (database, table, column names) are validated against a conservative
 * pattern and back-quoted before ever being spliced into SQL, so a hostile dataset
 * definition or projected-column name cannot smuggle SQL into the pushed-down query.
 */
record ClickHouseTarget(String endpoint, String database, String table) {

    static final int DEFAULT_HTTP_PORT = 8123;
    static final int DEFAULT_HTTPS_PORT = 8443;

    private static final Pattern IDENT = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");

    static ClickHouseTarget parse(String location, Map<String, Object> config) {
        URI uri = URI.create(location);
        String scheme = uri.getScheme();
        if ("clickhouse".equals(scheme) == false && "ch".equals(scheme) == false) {
            throw new IllegalArgumentException("ClickHouse locations must use clickhouse:// or ch://, got: " + location);
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("ClickHouse location requires a host: " + location);
        }
        boolean secure = isSecure(uri, config);
        int port = uri.getPort() > 0
            ? uri.getPort()
            : (secure ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT);
        String endpoint = (secure ? "https://" : "http://") + host + ":" + port;

        String path = uri.getPath();
        String database = Objects.toString(config.get("database"), null);
        String table = Objects.toString(config.get("table"), null);
        if (path != null && path.length() > 1) {
            String[] parts = path.substring(1).split("/");
            if (parts.length == 1) {
                table = parts[0];
                if (database == null) {
                    database = "default";
                }
            } else if (parts.length == 2) {
                database = parts[0];
                table = parts[1];
            } else {
                throw new IllegalArgumentException("ClickHouse location path must be /database/table or /table: " + location);
            }
        }
        if (database == null || table == null) {
            throw new IllegalArgumentException(
                "ClickHouse location must include /database/table (or provide 'database'/'table' in settings): " + location
            );
        }
        return new ClickHouseTarget(endpoint, checkIdent(database), checkIdent(table));
    }

    private static boolean isSecure(URI uri, Map<String, Object> config) {
        String q = uri.getQuery();
        if (q != null && (q.contains("secure=true") || q.contains("secure=1"))) {
            return true;
        }
        Object s = config.get("secure");
        return s != null && ("true".equalsIgnoreCase(Objects.toString(s, "false")) || Boolean.TRUE.equals(s));
    }

    String qualifiedTable() {
        return quote(database) + "." + quote(table);
    }

    static String checkIdent(String ident) {
        if (ident == null || IDENT.matcher(ident).matches() == false) {
            throw new IllegalArgumentException("Invalid ClickHouse identifier: [" + ident + "]");
        }
        return ident;
    }

    static String quote(String ident) {
        return "`" + checkIdent(ident) + "`";
    }
}
