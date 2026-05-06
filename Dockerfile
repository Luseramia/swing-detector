FROM python:3.12-slim

WORKDIR /app

# ติดตั้ง dependencies ก่อน (cache layer)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# copy source
COPY main.py .

# run as non-root
RUN useradd -m -u 1000 appuser
USER appuser

CMD ["python", "-u", "main.py"]
