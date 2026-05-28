from faststream.rabbit import RabbitExchange, RabbitQueue

NEW_PAYMENT_QUEUE_NAME = "payments.new"
PAYMENT_DEAD_LETTER_QUEUE_NAME = "payments.dlq"
PAYMENT_DEAD_LETTER_EXCHANGE_NAME = "payments.dlx"

PAYMENT_DEAD_LETTER_EXCHANGE = RabbitExchange(PAYMENT_DEAD_LETTER_EXCHANGE_NAME, durable=True)

NEW_PAYMENT_QUEUE = RabbitQueue(
    NEW_PAYMENT_QUEUE_NAME,
    durable=True,
    arguments={
        "x-dead-letter-exchange": PAYMENT_DEAD_LETTER_EXCHANGE_NAME,
        "x-dead-letter-routing-key": PAYMENT_DEAD_LETTER_QUEUE_NAME,
    },
)
PAYMENT_DEAD_LETTER_QUEUE = RabbitQueue(
    PAYMENT_DEAD_LETTER_QUEUE_NAME,
    durable=True,
    routing_key=PAYMENT_DEAD_LETTER_QUEUE_NAME,
)
