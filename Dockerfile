FROM apache/airflow:2.10.5
USER airflow
RUN pip install --no-cache-dir "boto3>=1.34,<2"
