FROM maven:3.9-eclipse-temurin-17 AS build

WORKDIR /app
COPY pom.xml .
RUN mvn dependency:go-offline -B
COPY src src
RUN mvn package -DskipTests -B

FROM flink:2.2.1-java17

# The OpenTelemetry reporter already ships as a loaded plugin in this image
# (/opt/flink/plugins/metrics-otel/), so enabling it needs only the
# metrics.reporter.* keys in flink-deployment.yaml — nothing to stage here.

COPY --from=build /app/target/flink-sql-benchmark-1.0.0.jar /opt/flink/usrlib/flink-sql-benchmark-1.0.0.jar
