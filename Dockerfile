# syntax=docker/dockerfile:1.7

FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder
WORKDIR /workspace

# Copy parent + all child POMs first so Maven can resolve the multi-module reactor
COPY pom.xml .
COPY shadowshift-common/pom.xml shadowshift-common/
COPY event-producer/pom.xml event-producer/
COPY serving-api/pom.xml serving-api/
COPY pipeline-v1/pom.xml pipeline-v1/
COPY pipeline-v2/pom.xml pipeline-v2/
COPY migration-controller/pom.xml migration-controller/

ARG MODULE
COPY shadowshift-common/src shadowshift-common/src
COPY ${MODULE}/src ${MODULE}/src

# Build the target service and its shadowshift-common dependency using shared BuildKit Maven cache
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl ${MODULE} -am package -DskipTests

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

ARG MODULE
COPY --from=builder /workspace/${MODULE}/target/${MODULE}-*.jar /app/app.jar

RUN addgroup -S shadowshift && adduser -S shadowshift -G shadowshift
USER shadowshift

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]