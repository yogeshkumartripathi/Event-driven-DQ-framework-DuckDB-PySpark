# Lambda container image: DuckDB + pandas + PySpark (local mode) + a headless JDK.
# A zip package cannot hold a JVM and Spark (250 MB limit); an image can (10 GB).
FROM public.ecr.aws/lambda/python:3.12

# Java 17 for Spark. AL2023-based images ship dnf or microdnf depending on the tag.
RUN (command -v dnf >/dev/null && dnf install -y java-17-amazon-corretto-headless && dnf clean all) \
 || (microdnf install -y java-17-amazon-corretto-headless && microdnf clean all)

ENV JAVA_HOME=/usr/lib/jvm/java-17-amazon-corretto \
    # Lambda's filesystem is read-only except /tmp
    HOME=/tmp \
    SPARK_LOCAL_DIRS=/tmp \
    SPARK_LOCAL_IP=127.0.0.1 \
    DQ_WORK_DIR=/tmp/dq \
    DQ_CONFIG_LOCATION=/var/task/config/sources \
    PYTHONPATH=/var/task

COPY requirements.txt ${LAMBDA_TASK_ROOT}/
RUN pip install --no-cache-dir -r ${LAMBDA_TASK_ROOT}/requirements.txt "pyspark>=3.5,<5"

COPY src/dq_framework ${LAMBDA_TASK_ROOT}/dq_framework
COPY config ${LAMBDA_TASK_ROOT}/config

CMD ["dq_framework.handler.lambda_handler"]
