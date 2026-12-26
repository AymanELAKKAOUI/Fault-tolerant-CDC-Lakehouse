# Kafka Connect worker: the Debezium image (Debezium connectors included) + the Apache Iceberg sink.
# Build the sink first with connect\build-iceberg-sink.ps1; it fills plugins/iceberg-sink/lib/.
ARG CONNECT_BASE_IMAGE=quay.io/debezium/connect:3.5
FROM ${CONNECT_BASE_IMAGE}
COPY plugins/iceberg-sink/ /kafka/connect/iceberg-sink/
