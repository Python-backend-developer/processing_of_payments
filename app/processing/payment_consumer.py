import asyncio
from datetime import datetime, timezone
from uuid import UUID

from faststream import FastStream
from faststream.rabbit import RabbitMessage

from app.infrastructure.database.session import SessionLocal
from app.infrastructure.rabbitmq.broker import broker
from app.infrastructure.rabbitmq.queues import (
    NEW_PAYMENT_QUEUE,
    PAYMENT_DEAD_LETTER_EXCHANGE,
    PAYMENT_DEAD_LETTER_QUEUE,
)
from app.models import PaymentStatus
from app.repositories.payment_repository import PaymentRepository
from app.services.gateway_emulator import run_gateway_emulation
from app.services.webhook_delivery import deliver_webhook_with_retry

app = FastStream(broker)


@broker.subscriber(NEW_PAYMENT_QUEUE)
async def handle_payment_event(event_payload: dict, _message: RabbitMessage) -> None:
    payment_id = UUID(event_payload["payment_id"])
    processing_attempt = int(event_payload.get("retry_attempt", 0))

    try:
        async with SessionLocal() as session:
            payment_repository = PaymentRepository(session)
            payment = await payment_repository.get_by_id_for_update(payment_id)
            if payment is None:
                raise RuntimeError(f"Payment not found: {payment_id}")

            if payment.processed_at is None:
                is_successful = await run_gateway_emulation()
                payment.status = PaymentStatus.succeeded if is_successful else PaymentStatus.failed
                payment.processed_at = datetime.now(timezone.utc)

            await session.commit()

            if payment.webhook_delivered_at is None:
                webhook_payload = {
                    "payment_id": str(payment.id),
                    "status": payment.status.value,
                    "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
                }
                await deliver_webhook_with_retry(payment.webhook_url, webhook_payload)
                payment.webhook_delivered_at = datetime.now(timezone.utc)
                await session.commit()

    except Exception as exc:  # noqa: BLE001
        if processing_attempt >= 2:
            dead_letter_payload = {
                "payment_id": str(payment_id),
                "error": str(exc),
                "failed_attempts": processing_attempt + 1,
            }
            await broker.publish(
                dead_letter_payload,
                exchange=PAYMENT_DEAD_LETTER_EXCHANGE,
                queue=PAYMENT_DEAD_LETTER_QUEUE,
            )
            return

        retry_payload = {"payment_id": str(payment_id), "retry_attempt": processing_attempt + 1}
        await asyncio.sleep(2**processing_attempt)
        await broker.publish(retry_payload, queue=NEW_PAYMENT_QUEUE)


if __name__ == "__main__":
    asyncio.run(app.run())
