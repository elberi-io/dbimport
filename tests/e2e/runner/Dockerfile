# Runner of the local end-to-end environment (compose.e2e.yaml): DBImport
# with the locked dependencies and the e2e group (pyspark), Java for Spark
# in local mode, Kerberos client tools, and the jars that a cluster would
# provide. Build context: the repository root.
FROM python:3.11.18-trixie

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        openjdk-21-jre-headless krb5-user \
    && rm -rf /var/lib/apt/lists/*

# Directories first: ADD would create them with the mode of the files.
RUN pip install --no-cache-dir uv==0.13.7 \
    && mkdir -p /opt/e2e/jars /opt/e2e/spark-conf

ADD --chmod=644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    /opt/e2e/jars/
ADD --chmod=644 --checksum=sha256:cef70caf532833c9ab8f41f74773ce22c08bf503fad215c9c2ee1e9db87e759e \
    https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/26.10.0/mysql-connector-j-26.10.0.jar \
    /opt/e2e/jars/

RUN useradd --uid 1000 --create-home dbimport \
    && mkdir /opt/venv /opt/uv-cache \
    && chown dbimport /opt/venv /opt/uv-cache

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_CACHE_DIR=/opt/uv-cache \
    UV_LINK_MODE=copy \
    PYTHONDONTWRITEBYTECODE=1 \
    SPARK_CONF_DIR=/opt/e2e/spark-conf

COPY tests/e2e/runner/spark-defaults.conf /opt/e2e/spark-conf/

USER dbimport
COPY --chown=dbimport pyproject.toml uv.lock /tmp/project/
RUN cd /tmp/project \
    && uv sync --locked --group e2e --no-install-project \
    && uv cache clean

WORKDIR /work
