FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN pip install -e .

RUN mkdir -p /app/data/master /app/data/storage /app/logs /app/downloads

EXPOSE 5000 6001 6002 6003 8080

CMD ["python", "-m", "dfs.master.server"]
