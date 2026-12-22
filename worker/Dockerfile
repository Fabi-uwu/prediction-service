# Build context is the repository root (see docker-compose.yml).
FROM python:3.12-slim
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY worker/predictor ./worker/predictor
COPY model ./model
# Train at build time: deterministic (fixed seed) and keeps binaries out of git.
RUN python model/train.py --out model/artifacts > /dev/null
USER app
WORKDIR /app/worker
ENV MODEL_PATH=/app/model/artifacts/model.joblib
CMD ["python", "-m", "predictor.worker"]
