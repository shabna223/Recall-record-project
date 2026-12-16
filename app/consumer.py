"""Compatibility wrapper for app.streaming.consumer."""

import asyncio

from app.streaming.consumer import start_consumer

__all__ = ["start_consumer"]

if __name__ == "__main__":
    try:
        asyncio.run(start_consumer())
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
