// Adds entries to the type -> label map in the Data Federation browser bundle.
// Map not found (a new Kibana version changed it): warn and leave Kibana stock rather than fail the build.
const fs = require('fs'), path = require('path'), zlib = require('zlib');
// Other third-party data source types can be added here, e.g. workflow: 'Kibana Workflow'.
const LABELS = { clickhouse: 'ClickHouse' };

const dir = '/usr/share/kibana/target/public/bundles/chunks';
const map = /\{s3:"Amazon S3",gcs:"Google Cloud Storage",azure:"[^"]*"(?=\})/g;
const hits = fs.existsSync(dir)
  ? fs.readdirSync(dir).filter((f) => f.endsWith('.js')).map((f) => path.join(dir, f))
      .filter((f) => (fs.readFileSync(f, 'utf8').match(map) || []).length === 1)
  : [];
if (hits.length !== 1) {
  console.warn(`WARNING: data source label map found in ${hits.length} files, expected 1. Kibana left unpatched.`);
  process.exit(0);
}
const file = hits[0];
const extra = Object.entries(LABELS).map(([k, v]) => `,${k}:${JSON.stringify(v)}`).join('');
const out = fs.readFileSync(file, 'utf8').replace(map, (m) => m + extra);
fs.writeFileSync(file, out);
// Kibana serves the precompressed copy to browsers, so it has to match.
if (fs.existsSync(file + '.br')) fs.writeFileSync(file + '.br', zlib.brotliCompressSync(out));
if (fs.existsSync(file + '.gz')) fs.writeFileSync(file + '.gz', zlib.gzipSync(out));
console.log(`patched ${path.basename(file)}: ${Object.values(LABELS).join(', ')}`);
