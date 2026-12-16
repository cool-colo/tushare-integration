ARG AIRFLOW_BASE_IMAGE=apache/airflow:3.4.0-python3.12
FROM ${AIRFLOW_BASE_IMAGE}

ARG PIP_SOURCE=https://pypi.org/simple
RUN pip install --no-cache-dir --index-url "${PIP_SOURCE}" "apache-airflow==3.4.0" \
    "apache-airflow-providers-standard==1.22.1" "docker==7.1.0"
RUN mkdir -p /opt/airflow/auth && chmod g+w /opt/airflow/auth
COPY --chown=airflow:root bootstrap.py /opt/airflow/bootstrap.py
