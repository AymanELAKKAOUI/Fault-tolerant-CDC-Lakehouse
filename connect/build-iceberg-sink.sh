#!/usr/bin/env bash
# Runs inside eclipse-temurin:17-jdk (started by build-iceberg-sink.ps1).
# /work = Docker volume with the Iceberg source and Gradle caches; /out = connect/plugins on Windows.
set -euo pipefail
apt-get update -qq && apt-get install -y -qq git unzip > /dev/null
cd /work
if [ ! -d "iceberg-$VERSION" ]; then
  git clone --depth 1 --branch "apache-iceberg-$VERSION" https://github.com/apache/iceberg.git "iceberg-$VERSION"
fi
cd "iceberg-$VERSION"
export GRADLE_OPTS="-Dorg.gradle.jvmargs=-Xmx2g"
# Build the connector module alone; if that task name is not found, fall back to the full build
# documented by Iceberg (slow: it builds every module).
./gradlew -x test -x integrationTest :iceberg-kafka-connect:iceberg-kafka-connect-runtime:build \
  || ./gradlew -x test -x integrationTest clean build
cd kafka-connect/kafka-connect-runtime/build/distributions
ls -l
zip="$(ls iceberg-kafka-connect-runtime-*.zip | grep -v hive | head -1)"
echo "using $zip"
rm -rf /tmp/x /out/iceberg-sink
mkdir -p /tmp/x /out/iceberg-sink
unzip -q "$zip" -d /tmp/x
mv /tmp/x/*/lib /out/iceberg-sink/lib
echo "jars copied: $(ls /out/iceberg-sink/lib | wc -l)"
