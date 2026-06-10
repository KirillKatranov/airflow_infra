FROM apache/airflow:3.2.1
COPY requirements.txt /
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.1/constraints-3.12.txt" \
    -r /requirements.txt
