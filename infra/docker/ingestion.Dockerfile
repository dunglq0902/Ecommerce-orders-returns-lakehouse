FROM python:3.12.15-slim-bookworm@sha256:34386ef0cb081344d7ec1c103ba398e6e9f64e9ab3a1509accc92a4e24a07258
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements-ingestion-linux-py312.lock /tmp/requirements.lock
RUN pip install --no-cache-dir -r /tmp/requirements.lock
COPY pyproject.toml README.md ./
COPY src ./src
COPY fixtures ./fixtures
COPY infra/scripts/task_driver.py /app/task_driver.py
COPY infra/scripts/smoke.py /app/smoke.py
RUN pip install --no-cache-dir --no-deps . && pip check \
    && useradd --uid 10001 --create-home shoplake \
    && mkdir -p /app/data && chown -R 10001:10001 /app
USER 10001:10001
ENTRYPOINT ["python", "-m", "shoplake"]
