FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[cloud]" \
    && useradd --create-home --uid 1000 vtp \
    && mkdir /data && chown vtp /data
USER vtp
ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["vtp"]
CMD ["--help"]
