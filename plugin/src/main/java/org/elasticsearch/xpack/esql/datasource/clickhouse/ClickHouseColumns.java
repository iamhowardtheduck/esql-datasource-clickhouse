/*
 * ClickHouse data source for ES|QL Data Federation (Elasticsearch 9.6.0).
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The columns of a ClickHouse table and the SQL expression each one is read through.
 *
 * <p>Core's {@code ArrowToEsql} converts only a subset of Arrow types, and ClickHouse's Arrow
 * output for several common types falls outside it or converts wrongly ({@code DateTime} and
 * {@code UInt32} arrive as Arrow uint32, which core reads as 8-byte values; {@code Date},
 * decimals, enums, UUIDs and nested types have no mapping at all). Rather than fail on those
 * tables, every column is normalised server-side to a type with a sound conversion:
 *
 * <table>
 *   <caption>ClickHouse type to ES|QL type</caption>
 *   <tr><th>ClickHouse</th><th>read as</th><th>ES|QL</th></tr>
 *   <tr><td>Int8/16/32, UInt8/16</td><td>{@code toInt32}</td><td>integer</td></tr>
 *   <tr><td>Int64, UInt32</td><td>{@code toInt64}</td><td>long</td></tr>
 *   <tr><td>UInt64</td><td>{@code accurateCastOrNull(.., 'Int64')}</td><td>long (null above Int64 max)</td></tr>
 *   <tr><td>Float32/64, Decimal*</td><td>{@code toFloat64}</td><td>double</td></tr>
 *   <tr><td>Bool</td><td>as is</td><td>boolean</td></tr>
 *   <tr><td>String</td><td>as is</td><td>keyword</td></tr>
 *   <tr><td>FixedString, Enum*, UUID, IPv4/6, 128/256-bit ints</td><td>{@code toString}</td><td>keyword</td></tr>
 *   <tr><td>Date, Date32, DateTime, DateTime64(0..3)</td><td>{@code toDateTime64(.., 3, 'UTC')}</td><td>datetime</td></tr>
 *   <tr><td>DateTime64(4..9)</td><td>{@code toDateTime64(.., 9, 'UTC')}</td><td>date_nanos</td></tr>
 *   <tr><td>anything else (Array, Map, Tuple, JSON, ...)</td><td>{@code toJSONString}</td><td>keyword</td></tr>
 * </table>
 * {@code Nullable(..)} and {@code LowCardinality(..)} wrappers are looked through; the functions
 * above preserve nulls.
 */
final class ClickHouseColumns {

    private ClickHouseColumns() {}

    /** Columns that {@code SELECT *} would return, in table order, keyed by name, valued by ClickHouse type. */
    static Map<String, String> describe(ClickHouseHttp http, ClickHouseTarget target) throws IOException {
        String tsv = http.text("DESCRIBE TABLE " + target.qualifiedTable());
        Map<String, String> columns = new LinkedHashMap<>();
        for (String line : tsv.split("\n")) {
            if (line.isEmpty()) {
                continue;
            }
            String[] fields = line.split("\t", -1);
            if (fields.length < 2) {
                throw new IOException("Unexpected DESCRIBE TABLE output from ClickHouse: [" + line + "]");
            }
            String defaultKind = fields.length > 2 ? fields[2] : "";
            // SELECT * leaves these out; follow it so the dataset has the same columns the table shows.
            if ("MATERIALIZED".equals(defaultKind) || "ALIAS".equals(defaultKind) || "EPHEMERAL".equals(defaultKind)) {
                continue;
            }
            columns.put(unescapeTsv(fields[0]), unescapeTsv(fields[1]));
        }
        if (columns.isEmpty()) {
            throw new IOException("ClickHouse table " + target.qualifiedTable() + " has no readable columns");
        }
        return columns;
    }

    /** {@code SELECT} list reading {@code names} (all table columns when null) under their own names. */
    static String selectList(Map<String, String> tableColumns, List<String> names) {
        List<String> parts = new ArrayList<>();
        for (String name : names == null ? tableColumns.keySet() : names) {
            String type = tableColumns.get(name);
            if (type == null) {
                throw new IllegalArgumentException("ClickHouse table has no column [" + name + "]");
            }
            String quoted = quoteColumn(name);
            parts.add(readExpression(quoted, type) + " AS " + quoted);
        }
        return String.join(", ", parts);
    }

    static String readExpression(String quoted, String type) {
        String inner = type.trim();
        while (true) {
            if (inner.startsWith("Nullable(") && inner.endsWith(")")) {
                inner = inner.substring("Nullable(".length(), inner.length() - 1).trim();
            } else if (inner.startsWith("LowCardinality(") && inner.endsWith(")")) {
                inner = inner.substring("LowCardinality(".length(), inner.length() - 1).trim();
            } else {
                break;
            }
        }
        int paren = inner.indexOf('(');
        String base = paren < 0 ? inner : inner.substring(0, paren);
        return switch (base) {
            case "Int8", "Int16", "Int32", "UInt8", "UInt16" -> "toInt32(" + quoted + ")";
            case "Int64", "UInt32" -> "toInt64(" + quoted + ")";
            case "UInt64" -> "accurateCastOrNull(" + quoted + ", 'Int64')";
            case "Float32", "Float64", "BFloat16", "Decimal", "Decimal32", "Decimal64", "Decimal128", "Decimal256" -> "toFloat64("
                + quoted
                + ")";
            case "Bool", "String" -> quoted;
            case "FixedString", "Enum", "Enum8", "Enum16", "UUID", "IPv4", "IPv6", "Int128", "Int256", "UInt128", "UInt256" -> "toString("
                + quoted
                + ")";
            case "Date", "Date32", "DateTime" -> "toDateTime64(" + quoted + ", 3, 'UTC')";
            case "DateTime64" -> "toDateTime64(" + quoted + ", " + (dateTime64Precision(inner, paren) <= 3 ? 3 : 9) + ", 'UTC')";
            default -> "toJSONString(" + quoted + ")";
        };
    }

    private static int dateTime64Precision(String type, int paren) {
        if (paren < 0) {
            return 3;
        }
        int end = paren + 1;
        while (end < type.length() && Character.isDigit(type.charAt(end))) {
            end++;
        }
        return end == paren + 1 ? 3 : Integer.parseInt(type.substring(paren + 1, end));
    }

    /**
     * Back-quotes a column name for SQL. Column names come from ClickHouse itself (DESCRIBE) or are
     * checked against it, and may legitimately contain dots or spaces, so they are escaped rather
     * than restricted to the strict pattern used for the database and table in the location.
     */
    static String quoteColumn(String name) {
        return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }

    private static String unescapeTsv(String field) {
        if (field.indexOf('\\') < 0) {
            return field;
        }
        StringBuilder out = new StringBuilder(field.length());
        for (int i = 0; i < field.length(); i++) {
            char c = field.charAt(i);
            if (c == '\\' && i + 1 < field.length()) {
                char next = field.charAt(++i);
                switch (next) {
                    case 't' -> out.append('\t');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case '0' -> out.append('\0');
                    default -> out.append(next);
                }
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }
}
