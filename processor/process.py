import os, tempfile, logging, json, glob
from datetime import datetime
from fastapi import FastAPI, HTTPException
import boto3
from botocore.client import Config
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_timestamp, col, year, month

logging.basicConfig(level=logging.INFO)
app = FastAPI(title="Processor Service")

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')
BUCKET_RAW = os.getenv('BUCKET_RAW', 'raw-data')
BUCKET_PROCESSED = os.getenv('BUCKET_PROCESSED', 'processed-data')

s3_client = boto3.client('s3', endpoint_url=f'http://{MINIO_ENDPOINT}',
                         aws_access_key_id=MINIO_ACCESS_KEY,
                         aws_secret_access_key=MINIO_SECRET_KEY,
                         config=Config(signature_version='s3v4'))

def run_job():
    # Initiation and creation of the Spark session
    spark = SparkSession.builder.master('local[*]').appName('batch_processor').getOrCreate()
    resp = s3_client.list_objects_v2(Bucket=BUCKET_RAW)
    keys = [o['Key'] for o in resp.get('Contents', [])] if resp.get('Contents') else []
    logging.info(f"Found raw objects: {keys}")
    if not keys:
        logging.info('No raw files found; exiting')
        spark.stop()
        return {"status":"no_data"}
    latest_key = sorted(keys)[-1]
    logging.info(f"Processing latest key: {latest_key}")
    with tempfile.TemporaryDirectory() as td:
        local_path = os.path.join(td, 'raw.csv')
        s3_client.download_file(BUCKET_RAW, latest_key, local_path)
        logging.info(f"Downloaded to {local_path}")
        df = spark.read.option('header', True).csv(local_path)
        count = df.count()
        logging.info(f"Read {count} rows")
        ts_candidates = [c for c in df.columns if 'time' in c.lower() or 'date' in c.lower()]
        logging.info(f"Timestamp candidates: {ts_candidates}")
        if ts_candidates:
            ts_col = ts_candidates[0]
            df = df.withColumn('parsed_ts', to_timestamp(col(ts_col)))
        else:
            df = df.withColumn('parsed_ts', to_timestamp(col(df.columns[0])))
        df = df.dropna()
        if 'arr_delay' in df.columns:
            agg = df.withColumn('year', year(col('parsed_ts'))).withColumn('month', month(col('parsed_ts')))
            	agg = agg.groupBy('year', 'month').avg('arr_delay').withColumnRenamed('avg(arr_delay)', 'avg_arr_delay')
        else:
            agg = df.withColumn('year', year(col('parsed_ts'))).withColumn('month', month(col('parsed_ts')))
            agg = agg.groupBy('year', 'month').count()
        out_path = os.path.join(td, 'agg.parquet')
        agg.coalesce(1).write.mode('overwrite').parquet(out_path)
        part = glob.glob(os.path.join(out_path, 'part-*.parquet'))[0]
        out_key = f"snapshot_{datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')}.parquet"
        s3_client.upload_file(part, BUCKET_PROCESSED, out_key)
        logging.info(f"Uploaded aggregated snapshot to {BUCKET_PROCESSED}/{out_key}")
        # Creating an update of the metadata to a form of small file in the processed bucket and local metadata folder
        meta = {"latest_raw": latest_key, "latest_snapshot": out_key, "processed_at": datetime.utcnow().isoformat()}
        try:
            s3_client.put_object(Bucket=BUCKET_PROCESSED, Key='metadata.json', Body=json.dumps(meta).encode('utf-8'))
        except Exception:
            logging.exception('Writing Metadata to Processed Bucked Failed')
    spark.stop()
    return {"Status":"Ok", "snapshot": out_key, "rows": count}

@app.post('/process')
def process_endpoint():
    try:
        result = run_job()
        return result
    except Exception as e:
        logging.exception('Processing failed')
        raise HTTPException(status_code=500, detail=str(e))

@app.get('/health')
def health():
    return {"status":"ok"}
