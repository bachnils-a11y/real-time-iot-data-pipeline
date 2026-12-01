FROM apache/spark:4.0.1-python3

USER root
WORKDIR /app

COPY requirements.txt .
RUN python3 -m pip install --no-cache-dir \
    --target /opt/python-deps -r requirements.txt

COPY stream_processor.py .
RUN mkdir -p /checkpoints/console /checkpoints/postgres \
    && chown -R 185:0 /app /checkpoints

ENV PYTHONPATH=/opt/python-deps
ENV PYTHONUNBUFFERED=1
ENV TZ=UTC

USER 185
