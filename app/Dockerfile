FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py .
EXPOSE 8080
# 4 worker processes share one Redis, so they can never disagree about stock.
CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port 8080 --workers ${WEB_CONCURRENCY:-4} --loop uvloop --http httptools --backlog 8192 --log-level warning --no-access-log"]
