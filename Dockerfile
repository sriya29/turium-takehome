# ---- frontend build -------------------------------------------------------
FROM node:20-alpine AS frontend
WORKDIR /app
COPY frontend/package.json frontend/package-lock.json* ./
RUN if [ -f package-lock.json ]; then npm ci; else npm install; fi
COPY frontend/ ./
RUN npm run build

# ---- python runtime (api / worker / dispatcher / migrate) -----------------
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY backend/requirements.txt ./
RUN pip install -r requirements.txt
COPY backend/ ./
COPY --from=frontend /app/dist ./static
COPY samples/ ./samples/
RUN useradd --system --uid 10001 app && mkdir -p /data/uploads && chown app /data/uploads
USER app
EXPOSE 8000
CMD ["uvicorn", "pulsepay.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
