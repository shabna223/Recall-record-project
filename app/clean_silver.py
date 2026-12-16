"""Compatibility entrypoint for Silver cleaning pipeline."""

from app.services.silver_service import run_silver_pipeline

__all__ = ["run_silver_pipeline"]

if __name__ == "__main__":
    run_silver_pipeline()
