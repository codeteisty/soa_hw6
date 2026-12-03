from contextlib import asynccontextmanager
import threading

from fastapi import FastAPI, Response
from prometheus_client import Gauge, generate_latest, CONTENT_TYPE_LATEST

from warehouse.kafka import observer, lag

gauge = Gauge("consumer_lag", "HEAD minus committed offset, independent of consumer process", ["partition"])
available = Gauge("lag_observer_up", "Whether the latest observation succeeded")
stop = threading.Event()


def observe():
    client = observer()
    try:
        while not stop.is_set():
            try:
                for item in lag(client):
                    gauge.labels(str(item["partition"])).set(item["lag"])
                available.set(1)
            except Exception:
                available.set(0)
            stop.wait(2)
    finally:
        client.close()


@asynccontextmanager
async def lifespan(app):
    stop.clear()
    worker = threading.Thread(target=observe, daemon=True)
    worker.start()
    yield
    stop.set()
    worker.join(timeout=15)


app = FastAPI(lifespan=lifespan)


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
