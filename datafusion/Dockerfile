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

COPY requirements.txt .

RUN python3 -m pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 8501

ENTRYPOINT []
CMD ["python3", "-m", "streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
