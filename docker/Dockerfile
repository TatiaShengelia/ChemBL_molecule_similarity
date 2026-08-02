# Airflow image extended with RDKit and the project dependencies.
FROM apache/airflow:2.9.3-python3.10

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends libxrender1 libxext6 postgresql-client \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Test runner only. The DAG-integrity tests import airflow, which is supplied by
# this image and is deliberately not a project dependency, so they can only run
# in here. moto lets the S3 tests run too, which means the whole suite passes in
# one place. Linters and type stubs stay out of the runtime image.
RUN pip install --no-cache-dir "pytest>=7.4" "moto>=4.2"
