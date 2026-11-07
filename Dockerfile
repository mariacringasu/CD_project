FROM python:3.12-slim

# iproute2 provides `tc`, used to apply the netem impairment profile on the
# device side. procps is used by psutil-based CPU sampling.
RUN apt-get update \
 && apt-get install -y --no-install-recommends iproute2 procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ /app/src/
COPY tests/ /app/tests/

ENV PYTHONUNBUFFERED=1
