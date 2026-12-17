/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.util.Map;
import java.util.Set;

/**
 * Registers ClickHouse as an ES|QL external data source: {@code clickhouse://} and {@code ch://}
 * locations, read over ClickHouse's native HTTP interface with {@code FORMAT ArrowStream}.
 *
 * <p><b>Shape (changed for 9.6.0).</b> Up to 9.5.4 this plugin was a {@code ConnectorFactory}.
 * From 9.5.7 on, core refuses to execute a registered dataset through anything but its built-in
 * file source ({@code LocalExecutionPlanner}: "external dataset [...] cannot be read through
 * non-file source type"), so the plugin now plugs into the file path instead:
 * <ul>
 *   <li>a {@link ClickHouseStorageProvider} for the two schemes, which owns the authenticated HTTP
 *       session, and</li>
 *   <li>a {@link ClickHouseFormatReader} registered as format {@code clickhouse}, which turns the
 *       Arrow stream into ES|QL pages.</li>
 * </ul>
 * The dataset validator stamps {@code format: clickhouse} on every dataset so the file source
 * claims the (extensionless) location.
 *
 * <p>Availability still depends on the core federation gate: {@code esql.federation.enabled: true}
 * on every node, and (9.6.0) cluster-state encryption keys in the keystore for stored secrets.
 */
public class ClickHouseDataSourcePlugin extends Plugin implements DataSourcePlugin {

    static final String TYPE = "clickhouse";
    static final String FORMAT = "clickhouse";
    static final Set<String> SCHEMES = Set.of("clickhouse", "ch");

    @Override
    public Set<String> supportedSchemes() {
        return SCHEMES;
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        StorageProviderFactory factory = ClickHouseStorageProvider.factory();
        return Map.of("clickhouse", factory, "ch", factory);
    }

    @Override
    public Set<FormatSpec> formatSpecs() {
        // No file extensions: the format is selected only by the dataset's explicit format setting.
        return Set.of(new FormatSpec(FORMAT, Set.of(), Set.of(), null));
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(FORMAT, ClickHouseFormatReader::new);
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        // Without a validator, PUT /_query/data_source rejects the type as unknown.
        DataSourceValidator validator = new ClickHouseDataSourceValidator();
        return Map.of(validator.type(), validator);
    }

    @Override
    public Set<String> datasourceSecretSettingNames() {
        // Filtered out of the security audit log body for PUT /_query/data_source. Must not be gated.
        return ClickHouseDataSourceValidator.SECRET_KEYS;
    }
}
