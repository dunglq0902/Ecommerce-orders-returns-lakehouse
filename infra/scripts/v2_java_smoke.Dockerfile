ARG INGESTION_IMAGE=shoplake-ingestion:0.2.0
FROM eclipse-temurin:21-jre-jammy@sha256:a1f290685211bdddc1bae17d9de360807e6e2c21db84111d9420416786905e9c AS jre
FROM ${INGESTION_IMAGE}
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=java_artifact /shoplake-cli-0.1.0-SNAPSHOT.jar /app/shoplake-cli.jar
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH
