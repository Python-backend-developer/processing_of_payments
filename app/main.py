import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.v1.payment_endpoints import router as payments_router
from app.core.config import get_settings
from app.infrastructure.rabbitmq.broker import broker
from app.services.outbox_dispatcher import outbox_dispatch_loop


@asynccontextmanager
async def lifespan(_: FastAPI):
    stop_event = asyncio.Event()
    await broker.connect()
    dispatcher_task = asyncio.create_task(outbox_dispatch_loop(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        await dispatcher_task
        await broker.close()


app = FastAPI(title=get_settings().app_name, lifespan=lifespan)
app.include_router(payments_router, prefix="/api/v1")
