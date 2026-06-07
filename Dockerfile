# mq-dead-letter-diagnoser Docker Image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install system dependencies for pika (AMQP client)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libffi-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better caching
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy project files
COPY . .

# Set Python path
ENV PYTHONPATH=/app/src

# Default command
CMD ["python", "-m", "mq_dead_letter_diagnoser", "--help"]