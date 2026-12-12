# Dockerfile
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=off \
    PIP_DISABLE_PIP_VERSION_CHECK=on \
    PIP_DEFAULT_TIMEOUT=100

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install -r requirements.txt

# Copy application code
COPY main.py .

# Create a non-root user and a directory for persistent state
RUN useradd -m -u 1000 bot && \
    mkdir -p /data && \
    chown -R bot:bot /app /data

USER bot

# The command will be overridden by the Procfile on Railway,
# but this is a sane default.
CMD ["python", "main.py"]
