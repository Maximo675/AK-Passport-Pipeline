# ─── Build stage ──────────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /app

# Dependências de sistema necessárias para Pillow e OpenCV
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libglib2.0-0 \
    libgl1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

# Instala apenas as dependências da API (sem Playwright/Streamlit pesado)
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir \
        "fastapi>=0.110.0" \
        "uvicorn[standard]>=0.27.0" \
        "pydantic>=2.0.0" \
        "python-dotenv>=1.0.0" \
        "Pillow>=10.0.0" \
        "opencv-python>=4.9.0.80" \
        "numpy>=1.24.0" \
        "pandas>=2.0.0" \
        "oci>=2.120.0" \
        "prefect>=3.0.0" \
        "requests>=2.31.0" \
        "pycountry>=22.3.5"

# ─── Runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

WORKDIR /app

# Runtime libs para Pillow/OpenCV + GIMP (usado por annotation_tasks.py para
# montar o PSD de rascunho via Script-Fu batch, chamado por /marcas/gerar-rascunho).
# GIMP 3 continua exigindo um display X mesmo em modo batch (-i) — por isso
# rodamos via "xvfb-run" (display X virtual, sem precisar de GPU/monitor real).
RUN apt-get update && apt-get install -y --no-install-recommends \
    libglib2.0-0 \
    libgl1 \
    gimp \
    xvfb \
    xauth \
    && rm -rf /var/lib/apt/lists/* \
    && printf '#!/bin/sh\nexec xvfb-run -a --server-args="-screen 0 1024x768x24" gimp "$@"\n' > /usr/local/bin/gimp-headless \
    && chmod +x /usr/local/bin/gimp-headless

# Copia pacotes instalados
COPY --from=builder /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages
COPY --from=builder /usr/local/bin /usr/local/bin

# Copia código do projeto
COPY pipeline/ ./pipeline/

# ─── Volumes de dados (montados em produção) ──────────────────────────────────
# /data/filter/passports.db       → AKP_FILTER_DB
# /data/generator/passports.db    → AKP_GENERATOR_DB
# /data/marcas_uv/                → AKP_MARCAS_UV_DIR
# /data/downloads/                → AKP_DOWNLOADS_DIR
# /data/reports/                  → AKP_REPORTS_DIR
# /secrets/devops-keys.pem        → OCI_KEY_FILE
VOLUME ["/data", "/secrets"]

EXPOSE 8000

# Health check
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/')" || exit 1

CMD ["uvicorn", "pipeline.api.server:app", "--host", "0.0.0.0", "--port", "8000"]
