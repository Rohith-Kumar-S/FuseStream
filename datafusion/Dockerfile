FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

# Root for installs and at runtime, same as the old image setup
USER root

WORKDIR /app

# Use the PySpark and py4j bundled with this Spark build, so they always match
RUN ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip)" /opt/spark/python/lib/py4j-src.zip
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip

COPY requirements.txt .

RUN python3 -m pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8501

ENTRYPOINT []
CMD ["python3", "-m", "streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
