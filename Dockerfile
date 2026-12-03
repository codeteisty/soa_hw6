FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
RUN --mount=type=cache,target=/root/.cache/pip pip install --timeout 120 --retries 10 --progress-bar off -r requirements-dev.txt
COPY warehouse ./warehouse
COPY schemas ./schemas
COPY migrations ./migrations
COPY scripts ./scripts
COPY tests ./tests
COPY pyproject.toml ./
CMD ["uvicorn", "warehouse.api:app", "--host", "0.0.0.0", "--port", "8000"]
