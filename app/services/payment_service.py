from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.contracts.payment_contracts import PaymentCreateRequest
from app.models import OutboxEvent, Payment, PaymentStatus
from app.repositories.outbox_repository import OutboxRepository
from app.repositories.payment_repository import PaymentRepository


class PaymentService:
    def __init__(self, session: AsyncSession):
        self.session = session
        self.payment_repository = PaymentRepository(session)
        self.outbox_repository = OutboxRepository(session)

    async def create_payment(self, request_data: PaymentCreateRequest, idempotency_key: str) -> Payment:
        existing_payment = await self.payment_repository.get_by_idempotency_key(idempotency_key)
        if existing_payment:
            return existing_payment

        try:
            payment = Payment(
                amount=request_data.amount,
                currency=request_data.currency,
                description=request_data.description,
                metadata_json=request_data.metadata,
                status=PaymentStatus.pending,
                idempotency_key=idempotency_key,
                webhook_url=str(request_data.webhook_url),
            )
            await self.payment_repository.add(payment)
            await self.session.flush()

            payment_created_event = OutboxEvent(
                aggregate_type="payment",
                aggregate_id=str(payment.id),
                event_type="payment.created",
                payload={"payment_id": str(payment.id)},
            )
            await self.outbox_repository.add(payment_created_event)
            await self.session.commit()
            await self.session.refresh(payment)
        except IntegrityError:
            await self.session.rollback()
            existing_payment = await self.payment_repository.get_by_idempotency_key(idempotency_key)
            if existing_payment:
                return existing_payment
            raise

        return payment
