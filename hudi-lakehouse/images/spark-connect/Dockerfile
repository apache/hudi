# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Comet embeds a platform-specific libcomet.so. Build it for the runtime
# platform using the same pins and overlay as the native bundle validation.
FROM rust:bookworm AS comet
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake openjdk-17-jdk-headless protobuf-compiler libclang-dev && \
    rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-${TARGETARCH}
WORKDIR /comet
COPY packaging/hudi-spark-native-bundle/comet/ ./
RUN --mount=type=cache,target=/root/.m2 \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/work,id=comet-${TARGETARCH} \
    export COMET_BUILD_DIR=/work/comet COMET_SPARK_PROFILE=spark-4.1 && \
    export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 && \
    COMET_MAKE_TARGET=core-${TARGETARCH}-libs bash build_comet.sh && \
    cd /work/comet && ./mvnw -B -ntp install -Prelease -Pspark-4.1 -DskipTests && \
    cp -r /root/.m2/repository/org/apache/datafusion /artifacts

FROM --platform=$BUILDPLATFORM maven:3.9.9-eclipse-temurin-17 AS sources
WORKDIR /src
COPY . .

FROM sources AS standard-bundle
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp -DskipTests -Dmdep.skip=true -Dcheckstyle.skip -Drat.skip=true -Dspark4.1 -Dscala-2.13 \
      -pl packaging/hudi-spark-bundle -am clean package

FROM sources AS native-bundle
ARG TARGETARCH
# Mount this build's Comet artifacts over the Maven cache. The same Maven
# coordinates can refer to different native libraries on arm64 and amd64.
RUN --mount=type=cache,target=/root/.m2 \
    --mount=type=bind,from=comet,source=/artifacts,target=/root/.m2/repository/org/apache/datafusion,rw \
    version=$(sed -n 's/^COMET_VERSION=//p' packaging/hudi-spark-native-bundle/comet/COMET_PIN) && \
    mvn -B -ntp -DskipTests -Dmdep.skip=true -Dcheckstyle.skip -Drat.skip=true -Dspark4.1 -Dscala-2.13 \
      -Dcomet.hudi.build -Ddatafusion.comet.version="$version" \
      -pl packaging/hudi-spark-native-bundle -am clean package && \
    jar tf packaging/hudi-spark-native-bundle/target/hudi-spark4.1-native-bundle_2.13-1.3.0-SNAPSHOT.jar > /tmp/entries && \
    arch=$(echo "$TARGETARCH" | sed 's/^arm64$/aarch64/') && \
    grep -Fx "org/apache/comet/linux/$arch/libcomet.so" /tmp/entries && \
    grep -Fx 'org/apache/spark/sql/comet/CometHudiNativeScanExec.class' /tmp/entries

FROM apache/spark:4.1.3-scala2.13-java17-python3-ubuntu@sha256:9b0a6c2c860f5e7d18dd5270286fef32a09c7f5a7e2b0dbe5642de8a3a02ab3e AS runtime

USER root
# Pin release artifacts and verify Maven Central checksums. Resolve all jars
# at build time: endpoint startup must not need Maven/network access.
RUN set -eux; \
    cd /opt/spark/jars; \
    for artifact in \
      org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar \
      software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar \
      org/apache/parquet/parquet-variant/1.16.0/parquet-variant-1.16.0.jar; do \
        file="$(basename "$artifact")"; \
        wget -q --timeout=30 --tries=3 -O "$file" "https://repo.maven.apache.org/maven2/$artifact"; \
        checksum="$(wget -q --timeout=30 --tries=3 -O - "https://repo.maven.apache.org/maven2/$artifact.sha1")"; \
        printf '%s  %s\n' "$checksum" "$file" | sha1sum -c -; \
    done; \
    test -f spark-connect_2.13-4.1.3.jar; \
    test -f hadoop-client-runtime-3.4.2.jar

# Pure Python Connect client for the quickstart query; no second Spark/JVM runtime.
RUN python3 -m pip install --no-cache-dir pyspark-client==4.1.3 pyarrow==18.1.0

COPY hudi-lakehouse/images/spark-connect/start-connect.sh /opt/spark/start-connect.sh
COPY hudi-lakehouse/images/spark-connect/check-ready.py /opt/spark/check-ready.py
RUN chmod 755 /opt/spark/start-connect.sh && mkdir -p /opt/spark/conf && chown spark:spark /opt/spark/conf
USER spark
# JOL's optional HotSpot Serviceability Agent can hang while attaching to
# the Spark JVM in a restricted container on the first Hudi metadata read.
ENV JAVA_TOOL_OPTIONS="-Djol.skipHotspotSAAttach=true"
EXPOSE 15002
ENTRYPOINT ["/opt/spark/start-connect.sh"]

FROM runtime AS native
COPY --from=native-bundle /src/packaging/hudi-spark-native-bundle/target/hudi-spark4.1-native-bundle_2.13-1.3.0-SNAPSHOT.jar /opt/spark/jars/
COPY LICENSE NOTICE /opt/hudi/native-bundle-licenses/

FROM runtime AS standard
COPY --from=standard-bundle /src/packaging/hudi-spark-bundle/target/hudi-spark4.1-bundle_2.13-1.3.0-SNAPSHOT.jar /opt/spark/jars/
