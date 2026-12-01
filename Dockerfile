FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/var/data \
    PORT=8000

WORKDIR /app

# Dependencias del sistema requeridas por neonize (whatsmeow/Go), libmagic y multimedia
RUN apt-get update && apt-get install -y --no-install-recommends \
    libmagic1 \
    ffmpeg \
    libsqlite3-0 \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --upgrade pip && pip install --no-cache-dir -r requirements.txt

COPY app ./app

# Crear directorio de datos por defecto (en Render se monta el Persistent Disk en /var/data)
RUN mkdir -p /var/data/sessions /var/data/media

EXPOSE 8000

# Importante: --workers 1 es obligatorio para mantener en un solo proceso
# los clientes neonize, los WebSockets en tiempo real y las colas de remarketing.
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1 --proxy-headers --forwarded-allow-ips='*'"]
