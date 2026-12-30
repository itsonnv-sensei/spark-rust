#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Thêm engine Rust vào một image Spark đã có. Chạy ở thư mục sql/native:
#   docker build --build-arg SPARK_IMAGE=<image Spark> -t <image mới> .
ARG SPARK_IMAGE

# Debian 11 có glibc cũ nên thư viện chạy được trên mọi image Spark hiện nay
FROM rust:1.88-bullseye AS engine
WORKDIR /build
COPY proto proto
COPY engine/Cargo.toml engine/Cargo.lock engine/build.rs engine/
COPY engine/src engine/src
RUN cd engine && cargo build --release --locked -j2

FROM maven:3.9-eclipse-temurin-25 AS jvm
WORKDIR /build
COPY proto proto
COPY jvm/pom.xml jvm/
COPY jvm/src/main jvm/src/main
RUN cd jvm && MAVEN_OPTS="-Xmx2g -Xss8m" mvn -B -q -DskipTests package \
    && mvn -B -q dependency:copy -Dartifact=com.google.protobuf:protobuf-java:4.33.5 \
      -DoutputDirectory=target/jars \
    && cp target/spark-native-engine_*.jar target/jars/

FROM ${SPARK_IMAGE}
USER root
COPY --from=jvm /build/jvm/target/jars/ /opt/spark/jars/
COPY --from=engine /build/engine/target/release/libspark_native_engine.so /opt/spark/native/
COPY docker/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
USER 185
