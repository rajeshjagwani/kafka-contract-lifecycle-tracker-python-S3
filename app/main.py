"""FastAPI application wiring (S3 data-lake sink).

On startup we ensure the topic exists, start the producer, the live
event-sourcing consumer, and the S3 sink consumer (its own consumer group).
On shutdown we stop both consumers cleanly. Run with: uvicorn app.main:app --reload
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .api import router
from .consumer import ContractEventConsumer
from .producer import ContractEventProducer
from .s3_sink import S3SinkConsumer
from .topics import ensure_topic

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s | %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_topic()
    app.state.producer = ContractEventProducer()
    app.state.consumer = ContractEventConsumer()     # live projection (group A)
    app.state.consumer.start()
    app.state.s3_sink = S3SinkConsumer()             # batches to S3 (group B)
    app.state.s3_sink.start()
    yield
    app.state.consumer.stop()
    app.state.s3_sink.stop()


app = FastAPI(title="Kafka Contract Lifecycle Tracker (Python) — S3 sink", lifespan=lifespan)
app.include_router(router)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
