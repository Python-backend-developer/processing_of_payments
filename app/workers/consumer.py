import asyncio

from app.processing.payment_consumer import app


if __name__ == "__main__":
    asyncio.run(app.run())
