# ---- Spark ETL (single-container, local mode) ----
# We’ll use Python + PySpark (includes Spark) + Java.
FROM python:3.11-slim

# Java for Spark
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jre-headless \
    ca-certificates \
    procps \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /job

# Python deps: PySpark + Snowflake connector (Python)
# (Make sure spark_job/requirements.txt exists — sample below)
COPY requirements.txt requirements.txt

RUN python -m venv .venv

RUN .venv/bin/pip install -r requirements.txt

# Copy ETL code
COPY . .

RUN echo 'source /job/.venv/bin/activate' >> /root/.bashrc

CMD [ "tail", "-f", "/dev/null" ]

# Default command runs the batch ETL once.
# If you want it to loop, implement the loop inside job.py.
# CMD ["python", "job.py"]
