# Dockerfile for Honeyspeak Flask app
FROM python:3.13-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    ffmpeg \
    imagemagick \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy app code
COPY scripts/ ./scripts/

# Create logs directory and default storage directory
RUN mkdir -p /app/logs /data/honeyspeak/assets_hires /data/honeyspeak/assets /data/honeyspeak/logs

# Set Python path to find libs module
ENV PYTHONPATH=/app/scripts:/app

# Set default storage paths
ENV STORAGE_HOME=/data
ENV STORAGE_DIRECTORY=/data/honeyspeak

# Expose Flask port
EXPOSE 5002

# Entrypoint
#CMD ["python", "scripts/app.py"]
# Use eventlet worker for better Socket.IO compatibility
CMD ["sh", "-c", "gunicorn -k eventlet -w 1 -b 0.0.0.0:5002 --access-logfile ${STORAGE_DIRECTORY}/logs/gunicorn_access.log --error-logfile ${STORAGE_DIRECTORY}/logs/gunicorn_error.log --log-level info scripts.app:app"]