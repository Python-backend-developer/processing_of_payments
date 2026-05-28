import asyncio
import random


async def run_gateway_emulation() -> bool:
    await asyncio.sleep(random.uniform(2, 5))
    return random.random() < 0.9
