"""Compatibility wrapper for app.streaming.producer."""

from app.streaming.producer import (
    AsyncKafkaProducer,
    JsonSerializer,
    StringKeySerializer,
)

__all__ = ["AsyncKafkaProducer", "JsonSerializer", "StringKeySerializer"]
