"""Despliega un worker y un Event Source Mapping aislados para P11."""

import sys

from ingestion_lab.config import P11_BATCH_SIZE, P11_BUCKET, P11_QUEUE, P11_WORKER
from scripts.deploy_lambda import deploy


def main() -> int:
    return deploy(
        function_name=P11_WORKER,
        bucket_name=P11_BUCKET,
        queue_name=P11_QUEUE,
        batch_size=P11_BATCH_SIZE,
        report_batch_item_failures=True,
        batch_window_seconds=1,
    )


if __name__ == "__main__":
    sys.exit(main())
