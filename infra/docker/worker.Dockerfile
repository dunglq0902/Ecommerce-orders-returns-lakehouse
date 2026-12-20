FROM eclipse-temurin:21-jdk-jammy@sha256:d8f38a1b0dd10ea48bfdd161614157d29ef6154ca86371446dcd54cadcda8faf AS java
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends unzip \
    && rm -rf /var/lib/apt/lists/*
COPY java/.mvn .mvn
COPY java/mvnw java/pom.xml ./
COPY java/shoplake-ingestion/pom.xml shoplake-ingestion/
COPY java/shoplake-cli/pom.xml shoplake-cli/
COPY java/shoplake-source/pom.xml shoplake-source/
COPY java/shoplake-ingestion/src shoplake-ingestion/src
COPY java/shoplake-cli/src shoplake-cli/src
COPY java/shoplake-source/src shoplake-source/src
RUN --mount=type=cache,target=/root/.m2 sed -i 's/\r$//' mvnw .mvn/wrapper/maven-wrapper.properties \
    && chmod +x mvnw && ./mvnw --batch-mode --no-transfer-progress -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre-jammy@sha256:a1f290685211bdddc1bae17d9de360807e6e2c21db84111d9420416786905e9c AS jre

FROM python:3.12.15-slim-bookworm@sha256:34386ef0cb081344d7ec1c103ba398e6e9f64e9ab3a1509accc92a4e24a07258
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:/usr/local/bin:/opt/dbt/bin:$PATH \
    JAVA_TOOL_OPTIONS=-XX:MaxRAMPercentage=35.0 \
    DBT_PROFILES_DIR=/app/dbt DBT_SEND_ANONYMOUS_USAGE_STATS=false
COPY infra/docker/requirements-runtime-linux-py312.lock /tmp/requirements.lock
RUN /usr/local/bin/python -m pip install --no-cache-dir -r /tmp/requirements.lock
COPY dbt/requirements-linux.lock /tmp/dbt-requirements.txt
RUN /usr/local/bin/python -m venv /opt/dbt \
    && /opt/dbt/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt \
    && /opt/dbt/bin/pip check
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=java /build/shoplake-cli/target/shoplake-cli-0.1.0-SNAPSHOT.jar /app/shoplake.jar
COPY --from=java /build/shoplake-source/target/shoplake-source-0.1.0-SNAPSHOT.jar /app/source.jar
COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt ./dbt
COPY benchmarks ./benchmarks
COPY oracle/reports.py ./oracle/
COPY dbt/profiles.yml.example ./dbt/profiles.yml
COPY infra/postgres/migrations ./infra/postgres/migrations
RUN /usr/local/bin/python -m pip install --no-cache-dir --no-deps . \
    && /usr/local/bin/python -m pip check \
    && useradd --uid 10001 --create-home shoplake \
    && chown -R 10001:10001 /app/dbt
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/python", "-m", "shoplake.runtime"]
