/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * CRUD-time validator for the {@code clickhouse} data source type.
 *
 * <p>Registering this via {@code DataSourcePlugin#datasourceValidators} is what
 * makes {@code PUT /_query/data_source} accept {@code "type": "clickhouse"} at
 * all: the CRUD layer resolves the request type against the registered
 * validator map and rejects anything absent with
 * {@code unknown data source type [...]} (see HttpDataSourcePlugin's javadoc,
 * which documents exactly this behavior for its gated types).
 *
 * <p>Responsibilities here are CRUD-time only and involve no I/O:
 * <ul>
 *   <li>reject unknown datasource/dataset setting keys (same key set the
 *       {@link ClickHouseStorageProvider} claims at query time),</li>
 *   <li>classify {@code password} as secret so it is encrypted in cluster
 *       state and masked ({@code ::es_redacted::}) on read,</li>
 *   <li>sanity-check the dataset {@code resource} URI shape.</li>
 * </ul>
 * Reachability/auth against ClickHouse itself is exercised later by
 * {@link ClickHouseFormatReader#metadata} when the dataset is first queried.
 */
final class ClickHouseDataSourceValidator implements DataSourceValidator {

    /** Data-source settings: exactly what the storage provider claims at query time. */
    private static final Set<String> DATASOURCE_KEYS = ClickHouseStorageProvider.CONFIG_KEYS;

    static final Set<String> SECRET_KEYS = Set.of("password");

    /** Dataset-level keys: only the format stamp; the resource URI carries database/table. */
    private static final Set<String> DATASET_KEYS = Set.of("format");

    @Override
    public String type() {
        return "clickhouse";
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
        if (datasourceSettings == null || datasourceSettings.isEmpty()) {
            return Map.of();
        }
        ValidationException errors = new ValidationException();
        Map<String, DataSourceSetting> out = new HashMap<>();
        for (Map.Entry<String, Object> e : datasourceSettings.entrySet()) {
            String key = e.getKey();
            if (DATASOURCE_KEYS.contains(key) == false) {
                errors.addValidationError("unknown setting [" + key + "] for data source type [clickhouse]; recognised: " + DATASOURCE_KEYS);
                continue;
            }
            out.put(key, new DataSourceSetting(e.getValue(), SECRET_KEYS.contains(key)));
        }
        if (errors.validationErrors().isEmpty() == false) {
            throw errors;
        }
        return out;
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        ValidationException errors = new ValidationException();
        if (resource == null || (resource.startsWith("clickhouse://") || resource.startsWith("ch://")) == false) {
            errors.addValidationError(
                "dataset resource must be a clickhouse:// or ch:// URI (clickhouse://host[:port]/database/table), got [" + resource + "]"
            );
        }
        if (datasetSettings != null) {
            for (String key : datasetSettings.keySet()) {
                if (DATASET_KEYS.contains(key) == false) {
                    errors.addValidationError("unknown dataset setting [" + key + "] for data source type [clickhouse]");
                }
            }
        }
        Object format = datasetSettings == null ? null : datasetSettings.get("format");
        if (format != null && ClickHouseDataSourcePlugin.FORMAT.equals(format.toString()) == false) {
            errors.addValidationError("dataset setting [format] must be [clickhouse] for data source type [clickhouse], got [" + format + "]");
        }
        if (errors.validationErrors().isEmpty() == false) {
            throw errors;
        }
        // Stamp the format: the location has no file extension, and the file source only claims an
        // extensionless location when the dataset names its reader explicitly.
        Map<String, Object> stored = new HashMap<>(datasetSettings == null ? Map.of() : datasetSettings);
        stored.put("format", ClickHouseDataSourcePlugin.FORMAT);
        return stored;
    }
}
