FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

# Root for installs and at runtime, same as the old image setup
USER root

WORKDIR /app

# Use the PySpark and py4j bundled with this Spark build, so they always match.
# Added through a .pth file, not PYTHONPATH: Streamlit treats PYTHONPATH folders as
# user code and reloads pyspark on any file change, which breaks the live Spark session.
RUN ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip)" /opt/spark/python/lib/py4j-src.zip \
 && printf '/opt/spark/python\n/opt/spark/python/lib/py4j-src.zip\n' \
    > "$(python3 -c 'import site; print(site.getsitepackages()[0])')/spark-bundled.pth"

# Kafka connector for Structured Streaming, baked in so the app never downloads it
# at runtime. Spark already ships the other dependencies in the same versions
# (hadoop-client, lz4, snappy, slf4j, jsr305, scala-parallel-collections).
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && wget -q $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar \
 && wget -q $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar \
 && wget -q $MAVEN/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
 && wget -q $MAVEN/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar \
 && printf '%s\n' \
    "94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710  spark-sql-kafka-0-10_2.13-4.1.4.jar" \
    "b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716  spark-token-provider-kafka-0-10_2.13-4.1.4.jar" \
    "7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9  kafka-clients-3.9.1.jar" \
    "5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef  commons-pool2-2.12.1.jar" \
    | sha256sum -c -

COPY requirements.txt .

RUN python3 -m pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8501

ENTRYPOINT []
CMD ["python3", "-m", "streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
