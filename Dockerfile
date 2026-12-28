FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY postgres.sql ledger.py server.py stack.py smoke.py ./
COPY web/index.html web/
USER 10001
CMD ["python", "-u", "server.py"]

