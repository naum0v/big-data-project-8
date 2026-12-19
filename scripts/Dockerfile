ARG BASE=apache/airflow:2.11.2
FROM ${BASE}
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.11.2" \
    "cryptography<47" \
    "apache-airflow-providers-clickhousedb==1.0.1" \
    "apache-airflow-providers-apache-kafka==3.1.0"
