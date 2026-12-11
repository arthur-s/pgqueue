FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Copy packaging metadata, SQL migrations, and source
COPY pyproject.toml README.md ./
COPY sql ./sql
COPY src ./src

# Install pgqueue and its runtime dependencies
RUN pip install --upgrade pip \
    && pip install .

# Run as non-root user
RUN useradd --create-home --shell /bin/bash pgqueue \
    && chown -R pgqueue:pgqueue /app
USER pgqueue

ENTRYPOINT ["pgqueue"]
CMD ["worker"]
