FROM flink:2.2.0-scala_2.12-java17

USER root

# Install Python 3 + pip
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3-pip && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# Install PyFlink + Python deps (PEP 668 override is safe inside a container)
COPY requirements.txt .
RUN pip3 install --no-cache-dir --break-system-packages -r requirements.txt

# Drop connector JARs onto Flink's classpath
COPY flink-libs/*.jar /opt/flink/lib/

USER flink

WORKDIR /opt/flink