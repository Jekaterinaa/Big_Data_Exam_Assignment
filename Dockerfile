FROM python:3.10-slim-bookworm

# Install OpenJDK 17 for PySpark
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

WORKDIR /app

# Upgrade pip and install standard tooling
RUN pip install --no-cache-dir pip setuptools

# Copy project definition
COPY pyproject.toml .

# Install dependencies using pip directly from pyproject.toml
RUN pip install --no-cache-dir .

# Copy application code
COPY vessels_collision_detection.py .

# Create input/output directories
RUN mkdir -p /app/data /app/output

# Run script
CMD ["python", "vessels_collision_detection.py"]
