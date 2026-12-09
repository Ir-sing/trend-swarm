FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34
WORKDIR /code
COPY requirements.txt .
RUN --mount=type=secret,id=pip_ca \
    if [ -f /run/secrets/pip_ca ]; then export PIP_CERT=/run/secrets/pip_ca; fi && \
    pip install --no-cache-dir --only-binary=:all: -r requirements.txt
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg tzdata && rm -rf /var/lib/apt/lists/*
COPY ./app ./app
ENV LITELLM_LOCAL_MODEL_COST_MAP=True
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
