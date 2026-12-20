FROM mirror.gcr.io/library/python:3.11-slim

# Prevent Python from writing bytecode and enable immediate log output
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt \
    HOME=/home/publisher

# Install operating-system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    unzip \
    bash \
    && rm -rf /var/lib/apt/lists/*

# Install Databricks CLI and fail the build if it is not usable
RUN curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh \
    && databricks --version

# Create publisher user and working directories
RUN useradd --create-home --shell /bin/bash publisher \
    && mkdir -p /opt/src /opt/data /opt/temp \
                /home/publisher/.databricks \
    && chown -R publisher:publisher /opt/src /opt/data /opt/temp \
                                  /home/publisher

WORKDIR /opt

# Install MinIO Python SDK
RUN pip install --no-cache-dir \
    minio \
    python-dotenv

# Switch to non-root user
USER publisher

CMD ["tail", "-f", "/dev/null"]