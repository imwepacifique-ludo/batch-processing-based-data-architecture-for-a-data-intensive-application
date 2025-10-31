FROM python:3.11-slim
WORKDIR /app
# Installation of  Java for PySpark
RUN apt-get update && apt-get install -y openjdk-11-jre-headless gcc g++ python3-dev && rm -rf /var/lib/apt/lists/*
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY process.py ./
EXPOSE 8001
CMD ["uvicorn", "process:app", "--host", "0.0.0.0", "--port", "8001"]
