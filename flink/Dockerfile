FROM flink:1.17.1-scala_2.12

# Install python3 and pip
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip python3-dev && \
    rm -rf /var/lib/apt/lists/* && \
    ln -s /usr/bin/python3 /usr/bin/python

# Install requirements
COPY requirements.txt .
RUN pip3 install -r requirements.txt

# Download Kafka connector jar
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.17.1/flink-sql-connector-kafka-1.17.1.jar

WORKDIR /app
COPY job.py .

# Entrypoint to run the job
CMD ["flink", "run", "-py", "job.py"]
