# esql-datasource-clickhouse

A ClickHouse data source for **ES|QL Data Federation**, built for **Elasticsearch 9.6.0**.
Tables are read over ClickHouse's native HTTP interface with `FORMAT ArrowStream`, so batches
arrive columnar and convert to ES|QL blocks through core's `ArrowToEsql`. No JDBC driver.
Apache Iceberg tables can be queried too, [through a ClickHouse view](#iceberg-through-clickhouse).

> Community project, not a supported Elastic product. For Elasticsearch 9.5.4, use the
> [`v0.1.0`](../../tree/v0.1.0) tag; `esql-ch-cloud-9.5.4.zip` in this repository is that version.

## What changed from the 9.5.4 version

The 9.5.4 plugin was a `ConnectorFactory`, modelled on the in-tree Arrow Flight connector. That
design cannot work from 9.5.7 on: core refuses to execute a registered dataset through anything
but its built-in file source (`LocalExecutionPlanner`: `external dataset [...] cannot be read
through non-file source type [...]`), and a plugin cannot bypass the check. The in-tree Flight
connector is itself switched off in release builds.

The 9.6.0 plugin therefore plugs into the file path:

| Piece | Role |
|---|---|
| `ClickHouseStorageProvider` | storage provider for `clickhouse://` and `ch://`; owns the authenticated HTTP session |
| `ClickHouseFormatReader` | format `clickhouse`; sends the query and turns Arrow batches into pages |
| `ClickHouseIdentity` | storage identity; also how the reader reaches the session (see its javadoc) |
| `ClickHouseArrowStream` | checks each Arrow message, so an error sent mid-result fails the query cleanly |
| `ClickHouseColumns` | per-type read expressions (type normalisation, below) |
| `ClickHouseDataSourceValidator` | CRUD validation; stamps `format: clickhouse` on every dataset |

Other differences you will notice:

- **Datasets carry `"format": "clickhouse"`.** The validator adds it on `PUT`. Datasets stored by
  the older plugin do not have it, so **re-`PUT` every ClickHouse dataset after upgrading**. Note
  them down before the upgrade.
- **Credentials go on the data source**, where the password is encrypted. The 9.5.4 plugin needed
  them on the dataset, stored in plain text: move them, and rotate that password.
- **Types are normalised server-side** (table below). In particular `UInt32` and `DateTime`, which
  core's Arrow conversion reads wrongly, now work, and tables with `Date`, `Decimal`, `Enum`,
  `UUID`, `Array`, `Map` or `Tuple` columns no longer fail.
- **`COUNT(*)`-style reads** (no column projected) become one `SELECT count()`.
- **Arrow compression is turned off** per query (`output_format_arrow_compression_method=none`);
  ClickHouse 23.3+ defaults to `lz4_frame`, which Elasticsearch's bundled Arrow cannot read.
- The `table` data source setting is gone; the table always comes from the dataset resource.

## Requirements on the Elasticsearch side (9.6.0)

Found while testing against the released 9.6.0 image:

1. `esql.federation.enabled: true` on every node (unchanged; read at startup).
2. **An Enterprise (or trial) licence.** With a basic licence every data source call fails with
   `A valid Enterprise license is required to use ES|QL data federation`.
3. **Cluster-state encryption keys in the keystore on every node**, or a data source with a
   password cannot be stored (`cluster state encryption is unavailable (disabled)`):

   ```bash
   bin/elasticsearch-keystore add cluster.state.encryption.password.<id>      # the passphrase
   bin/elasticsearch-keystore add cluster.state.encryption.active_password_id # the <id>, e.g. k1
   ```

   Use the same id and passphrase on every node. Right after startup a `PUT` can briefly return
   503 `project encryption key is not yet available`; retry.
4. The plugin zip is version-locked: the 9.5.4 zip will not load on 9.6.0. Remove the old plugin
   and install this one on every node before starting it on 9.6.0.

## Build (in-tree, at the 9.6.0 release commit)

The data source SPI is internal to `x-pack-esql`, so the module is built inside an Elasticsearch
checkout at the exact release commit.

```bash
# The v9.6.0 tag had not been pushed on 2026-12-07; 652adcbb is the commit the released artifacts
# were built from (image label org.opencontainers.image.revision, and build_hash in GET /).
git init elasticsearch && cd elasticsearch
git remote add origin https://github.com/elastic/elasticsearch.git
git fetch --depth 1 origin 652adcbb4f0ec11fa3948fb0a1a1192149dcc5cf && git checkout FETCH_HEAD
cp -r ../esql-datasource-clickhouse/plugin x-pack/plugin/esql-datasource-clickhouse   # this repository

# -Dbuild.snapshot=false: without it the zip is 9.6.0-SNAPSHOT and a release node rejects it.
# -Dlicense.key: a release build insists on a key for x-pack core's own resources. Core is not
#  bundled into this plugin (the zip contains no key), so the in-tree dev key only satisfies the check.
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew -Dbuild.snapshot=false \
  -Dlicense.key=x-pack/plugin/core/snapshot.key \
  :x-pack:plugin:esql-datasource-clickhouse:bundlePlugin
# -> x-pack/plugin/esql-datasource-clickhouse/build/distributions/esql-datasource-clickhouse-9.6.0.zip
```

## Install

`deploy/es-image/Dockerfile` bakes the zip into the Elasticsearch image; a plugin installed into a
running container is lost when the container is recreated. Put the zip next to it and build:

```dockerfile
FROM docker.elastic.co/elasticsearch/elasticsearch:9.6.0
COPY esql-datasource-clickhouse-9.6.0.zip /tmp/
RUN bin/elasticsearch-plugin install --batch file:///tmp/esql-datasource-clickhouse-9.6.0.zip
```

Or on an installed node: `bin/elasticsearch-plugin remove esql-datasource-clickhouse` (if the old
one is present), then `bin/elasticsearch-plugin install --batch file:///path/to/zip`.

## Use

```bash
PUT /_query/data_source/ch_local
{ "type": "clickhouse", "settings": { "username": "esql_reader", "password": "…" } }

PUT /_query/dataset/ch_events
{ "data_source": "ch_local", "resource": "clickhouse://clickhouse.lan:8123/analytics/events" }

POST /_query
{ "query": "FROM ch_events | WHERE status == 500 | STATS c = COUNT(*) BY path | SORT c DESC | LIMIT 10" }
```

Resource form: `clickhouse://host[:port]/database/table` (or `ch://`). Port defaults to 8123, or
8443 with `?secure=true` on the URI or `"secure": true` on the data source.

Data source settings: `username`, `password` (secret; encrypted in cluster state, redacted on
`GET`, kept when a later `PUT` omits it), `secure`, `database` (default when the resource names
only a table), `connect_timeout_ms` (5000), `request_timeout_ms` (300000), `endpoint` (only used
by the test-connection probe).

## ClickHouse setup

`deploy/clickhouse/` has an example container, and a restricted `esql_reader` account. The account
needs `readonly=2`, not `1`: the plugin sends settings as URL parameters, which `1` rejects.

## Iceberg through ClickHouse

Elasticsearch 9.6.0 cannot read Iceberg itself: the module ships in the image but is off, and
turning on its feature flag still does not let you register a table. A ClickHouse view does work:

```sql
CREATE VIEW analytics.orders_iceberg_esql
DEFINER = some_admin SQL SECURITY DEFINER
AS SELECT order_id, region, amount, ts
FROM icebergS3('http://YOUR-S3-HOST:3900/BUCKET/namespace/table/', 'ACCESS_KEY', 'SECRET_KEY');
```

Register the view like any table. `DEFINER` lets `esql_reader` use the view without S3 privileges.
The S3 key is stored in the view definition, so use a read-only key limited to that bucket.

Do not point an S3 dataset at the table's `data/*.parquet` instead: it also returns rows that were
deleted or rewritten.

S3 stores that check the signing region (Garage, some MinIO setups) reject ClickHouse's default
`us-east-1`. Set the region per endpoint in `config.d`:

```xml
<clickhouse><s3><garage>
  <endpoint>http://YOUR-S3-HOST:3900/</endpoint>
  <region>garage</region>
</garage></s3></clickhouse>
```

## Show "ClickHouse" in Kibana

Kibana's ES|QL Data Federation page has a fixed list of type names (Amazon S3, Google Cloud Storage,
Azure) and leaves **Type** blank for any other source. `kibana/` builds a Kibana image with the
missing name added:

```bash
docker build --build-arg STACK_VERSION=9.6.0 -t kibana-esql-clickhouse:9.6.0 kibana
```

It changes one label map in the browser bundle and nothing on the server. If a Kibana version does
not contain that map, the build prints a warning and leaves Kibana as it was. Kibana lets browsers
cache its bundles for a year, so clear the cache if the column is still blank. Creating and editing
ClickHouse data sources still goes through the API.

## Type mapping

| ClickHouse | read as | ES\|QL |
|---|---|---|
| Int8/16/32, UInt8/16 | `toInt32` | integer |
| Int64, UInt32 | `toInt64` | long |
| UInt64 | `accurateCastOrNull(.., 'Int64')` | long; **null** for values above the Int64 maximum |
| Float32/64, Decimal\* | `toFloat64` | double (decimals lose exactness) |
| Bool | as is | boolean |
| String | as is | keyword |
| FixedString, Enum\*, UUID, IPv4/6, 128/256-bit ints | `toString` | keyword |
| Date, Date32, DateTime, DateTime64(0..3) | `toDateTime64(.., 3, 'UTC')` | date |
| DateTime64(4..9) | `toDateTime64(.., 9, 'UTC')` | date_nanos |
| Array, Map, Tuple, JSON, anything else | `toJSONString` | keyword holding JSON |

`Nullable(..)` and `LowCardinality(..)` are looked through. `MATERIALIZED`, `ALIAS` and
`EPHEMERAL` columns are left out, as `SELECT *` does.

## What is pushed down

- **Projection**: only the columns the query needs are selected.
- **Row count**: a read that projects no columns runs `SELECT count()`.
- **LIMIT**: applied in SQL when the framework hands the reader a row limit. In testing it often
  did not (for example `KEEP a, b | LIMIT 5`); the read is then abandoned as soon as ES|QL has
  enough rows and the plugin sends `KILL QUERY` for it.
- **Not pushed**: filters, aggregations other than a bare count, sorts. `WHERE` runs in ES|QL on
  the streamed rows, so a filtered query still scans the projected columns of the whole table.

Each query costs ClickHouse two `DESCRIBE TABLE` calls and one `LIMIT 0` probe besides the read.

## Tested

Against the released `elasticsearch:9.6.0` image (build hash `652adcbb`, single node) and
ClickHouse 26.11 and 24.8, with and without Elasticsearch security:

- install and load; data source and dataset CRUD; password redacted on `GET`; password kept when
  a replacing `PUT` omits it; stored secret still usable after a node restart
- filters, grouped aggregations, `LIMIT`, `LOOKUP JOIN` against a local index
- one row of every type in the table above, including nulls, a non-UTC `DateTime`, and column
  names with a dot and a space
- 5,000,000 rows: count and sums match ClickHouse, no duplicated or dropped rows
- pushdown confirmed in ClickHouse's `system.query_log`
- a rolling upgrade of a multi-node cluster from 9.5.7, with the datasets registered again
  afterwards; filters, aggregations and a query over two datasets run there
- Iceberg tables (ClickHouse 25.8, `icebergS3`), including one with deleted rows (copy-on-write)
- the Kibana label on 9.6.0
- a query that fails in ClickHouse after rows have been sent (24.8 and 25.8), and ClickHouse being
  killed mid-query (24.8): the ES|QL query fails with an error, never partial rows
- errors surfaced with ClickHouse's own message: missing table, wrong password; validation
  errors for unknown settings, a wrong `format`, a non-ClickHouse resource

Not tested: TLS to ClickHouse (`secure`), an upgrade straight from 9.5.4, Elastic Cloud, Iceberg
merge-on-read delete files, audit-log
filtering of the password with request-body auditing enabled, and the test-connection probe
(`POST /_query/data_source/_test` is behind a feature flag that is off in the release build).

## Caveats

1. The federation SPI is internal and moves between patch releases; this code targets it exactly
   as it is at commit `652adcbb`. Rebuild and retest for every Elasticsearch upgrade.
2. One ClickHouse query per read, no splits; parallelism is whatever ClickHouse does internally.
3. No automated tests ship with the module; verification was the manual run listed above.
4. Licensing: the SPI and the code this derives from are Elastic License 2.0; keep the module
   under the same terms.

## Credits

The 9.5.4 version was built with [Sourcerer](https://github.com/elastic/sourcerer), repo-scale code
search across the Elasticsearch and Kibana trees.
