# Flink with PyFlink (Python Table API) and the Kafka SQL connector.
FROM flink:2.3.0-scala_2.12-java17

USER root

# The official Flink image has no Python. PyFlink 2.3 ships wheels for CPython 3.10-3.12,
# and the base image (Ubuntu 24.04) provides python3.12, so we use that for PyFlink.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3.12 python3.12-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3.12 -m venv /opt/pyflink-venv \
 && /opt/pyflink-venv/bin/pip install --no-cache-dir apache-flink==2.3.0

# Kafka connector for Flink SQL / Table API (jobs can read and write Kafka topics).
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar /opt/flink/lib/

# Python used by `flink run -py ...` on the client side.
ENV PYFLINK_CLIENT_EXECUTABLE=/opt/pyflink-venv/bin/python

USER flink
