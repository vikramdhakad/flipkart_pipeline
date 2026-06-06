FROM jupyter/pyspark-notebook:spark-3.5.0

USER root

# RUN apt-get update && apt-get install -y python3-pip

RUN apt-get update && apt-get install -y \
    gcc \
    libxml2-dev \
    libxslt1-dev \
    python3-dev

WORKDIR /app

COPY . /app

RUN pip3 install -r requirements.txt

# ENV SPARK_HOME=/opt/bitnami/spark
# ENV HADOOP_CONF_DIR=/opt/bitnami/spark/conf

CMD ["python3", "flipkart_main.py"]