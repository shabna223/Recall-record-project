"""Command-line entry point for the Prefect recall pipeline."""

import argparse
import asyncio

from orchestration.pipeline_flow import recall_pipeline


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Recall data pipeline")
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Start a local Prefect deployment instead of a one-shot run.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.serve:
        recall_pipeline.serve(
            name="recall-pipeline-local",
            interval=86400,
            tags=["recall", "local"],
        )
        return
    asyncio.run(recall_pipeline())


if __name__ == "__main__":
    main()
