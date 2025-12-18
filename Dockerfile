# =========================
# Stage 1: Build dependencies
# =========================
FROM python:3.11-slim AS builder

WORKDIR /app

# Install only build-time system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies into a separate directory
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt


# =========================
# Stage 2: Runtime image
# =========================
FROM python:3.11-slim AS runtime

WORKDIR /app

# Copy installed Python packages from builder
COPY --from=builder /install /usr/local

# Create non-root user
RUN useradd -m -u 1000 appuser

# Copy only runtime application files
COPY app/ ./app/
COPY frontend/ ./frontend/
COPY data/ ./data/
COPY .env ./

# Set permissions
RUN mkdir -p /app/logs && chown -R appuser:appuser /app
USER appuser

# Expose API port
EXPOSE 8000

# Run FastAPI
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
