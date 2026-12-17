# Stock Kibana + a display name for ClickHouse data sources. The Data Federation UI only knows s3, gcs and
# azure and shows a blank "Type" for anything else; no setting changes that.
#   docker build --build-arg STACK_VERSION=9.6.0 -t kibana-esql-clickhouse:9.6.0 kibana
ARG STACK_VERSION=9.6.0
FROM docker.elastic.co/kibana/kibana:${STACK_VERSION}
COPY patch-labels.js /tmp/patch-labels.js
RUN /usr/share/kibana/node/default/bin/node /tmp/patch-labels.js
