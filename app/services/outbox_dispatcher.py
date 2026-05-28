import asyncio
import logging

from app.core.config import get_settings
from app.infrastructure.database.session import SessionLocal
from app.infrastructure.rabbitmq.broker import broker
from app.infrastructure.rabbitmq.queues import NEW_PAYMENT_QUEUE
from app.repositories.outbox_repository import OutboxRepository

logger = logging.getLogger(__name__)


async def dispatch_outbox_batch() -> None:
    async with SessionLocal() as session:
        outbox_repository = OutboxRepository(session)
        pending_events = await outbox_repository.get_pending(limit=100)
        if not pending_events:
            return

        for outbox_event in pending_events:
            try:
                await broker.publish(outbox_event.payload, queue=NEW_PAYMENT_QUEUE)
                await outbox_repository.mark_published(outbox_event)
            except Exception as exc:  # noqa: BLE001
                await outbox_repository.mark_failed(outbox_event, str(exc))
                logger.exception("Failed to dispatch outbox event %s", outbox_event.id)

        await session.commit()


async def outbox_dispatch_loop(stop_event: asyncio.Event) -> None:
    interval = get_settings().outbox_publish_interval_seconds
    while not stop_event.is_set():
        await dispatch_outbox_batch()
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except TimeoutError:
            continue
