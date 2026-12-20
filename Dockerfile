FROM python:3.13-slim-bookworm
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && groupadd --gid 10001 wallet \
    && useradd --uid 10001 --gid 10001 --no-create-home wallet \
    && install -d -o wallet -g wallet -m 0700 /data
COPY wallet wallet
COPY web web
USER wallet
CMD ["python", "-m", "wallet.http"]
