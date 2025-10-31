import os, time, logging
from fastapi import FastAPI, HTTPException
import boto3
from botocore.client import Config

logging.basicConfig(level=logging.INFO)
app = FastAPI(title="Ingestion Service")

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')
BUCKET_RAW = os.getenv('BUCKET_RAW', 'raw-data')
LOCAL_DATA_PATH = os.getenv('LOCAL_DATA_PATH', '/data/flight_delays.csv')

s3 = boto3.resource('s3', endpoint_url=f'http://{MINIO_ENDPOINT}', aws_access_key_id=MINIO_ACCESS_KEY,
                    aws_secret_access_key=MINIO_SECRET_KEY, config=Config(signature_version='s3v4'))

@app.on_event('startup')
def startup():
    client = s3.meta.client
    try:
        client.head_bucket(Bucket=BUCKET_RAW)
        logging.info(f"Bucket {BUCKET_RAW} exists")
    except Exception:
        client.create_bucket(Bucket=BUCKET_RAW)
        logging.info(f"Created bucket {BUCKET_RAW}")

@app.post('/ingest')
def ingest():
    if not os.path.exists(LOCAL_DATA_PATH):
        raise HTTPException(status_code=400, detail=f"Local file cannot be found: {LOCAL_DATA_PATH}")
    key = f"flight_delays_raw_{int(time.time())}.csv"
    try:
        s3.Bucket(BUCKET_RAW).upload_file(LOCAL_DATA_PATH, key)
        logging.info(f"Uploaded {LOCAL_DATA_PATH} to {BUCKET_RAW}/{key}")
        return {"Status":"Ok","key":key}
    except Exception as e:
        logging.exception('Upload failed')
        raise HTTPException(status_code=500, detail=str(e))

@app.get('/health')
def health():
    return {"status":"ok"}
