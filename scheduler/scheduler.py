import os, time, logging, requests
from apscheduler.schedulers.blocking import BlockingScheduler

logging.basicConfig(level=logging.INFO)
INGESTION_HOST = os.getenv('INGESTION_HOST', 'localhost')
PROCESSOR_HOST = os.getenv('PROCESSOR_HOST', 'localhost')
INGESTION_URL = f'http://{INGESTION_HOST}:8000/ingest'
PROCESS_URL = f'http://{PROCESSOR_HOST}:8001/process'
SCHEDULE_INTERVAL_SECONDS = int(os.getenv('SCHEDULE_INTERVAL_SECONDS', '7776000'))

scheduler = BlockingScheduler()

def run_batch():
    logging.info('Triggering ingestion...')
    try:
        r = requests.post(INGESTION_URL, timeout=60)
        logging.info(f'Ingestion response: {r.json()}')
    except Exception:
        logging.exception('Ingestion failed')
        return
    # Shortening delay for ingestion
    time.sleep(3)
    logging.info('Triggering processor...')
    try:
        r2 = requests.post(PROCESS_URL, timeout=600)
        logging.info(f'Processor response: {r2.json()}')
    except Exception:
        logging.exception('Processor trigger failed')

@scheduler.scheduled_job('interval', seconds=SCHEDULE_INTERVAL_SECONDS)
def scheduled_job():
    run_batch()

if __name__ == '__main__':
    logging.info(f'Starting scheduler with interval {SCHEDULE_INTERVAL_SECONDS}s')
    run_batch()
    scheduler.start()
