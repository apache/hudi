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

# Both targets consume artifacts from the same Maven reactor build.
FROM --platform=$BUILDPLATFORM maven:3.9.9-eclipse-temurin-17 AS bundles
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp -DskipTests -Dcheckstyle.skip -Drat.skip=true -Dspark4.1 -Dscala-2.13 \
      -pl packaging/hudi-spark-native-bundle -am clean package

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
EXPOSE 15002
ENTRYPOINT ["/opt/spark/start-connect.sh"]

FROM runtime AS native
COPY --from=bundles /src/packaging/hudi-spark-native-bundle/target/hudi-spark4.1-native-bundle_2.13-1.3.0-SNAPSHOT.jar /opt/spark/jars/
COPY LICENSE NOTICE /opt/hudi/native-bundle-licenses/

FROM runtime AS standard
COPY --from=bundles /src/packaging/hudi-spark-bundle/target/hudi-spark4.1-bundle_2.13-1.3.0-SNAPSHOT.jar /opt/spark/jars/
