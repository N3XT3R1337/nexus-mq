FROM python:3.11-slim AS base

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY nexus_mq/ nexus_mq/
COPY pyproject.toml .
RUN pip install --no-cache-dir -e .

EXPOSE 9400 8400

ENTRYPOINT ["python", "-m", "nexus_mq.cli"]
CMD ["--node-id", "1", "--port", "9400", "--admin-port", "8400"]

FROM node:20-slim AS frontend-build

WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json* ./
RUN npm ci
COPY frontend/ .
RUN npm run build

FROM base AS production
COPY --from=frontend-build /app/frontend/dist /app/static
ENV NEXUS_STATIC_DIR=/app/static
