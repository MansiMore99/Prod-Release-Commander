"""Release Commander worker: runs DeployWorkflow and its activities. Kill it any time; Temporal keeps the state."""

import asyncio
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from temporalio.client import Client  # noqa: E402
from temporalio.worker import Worker  # noqa: E402

import settings  # noqa: E402
from activities import agent_step, check_health, deploy, notify  # noqa: E402
from workflow import DeployWorkflow  # noqa: E402


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s', datefmt='%H:%M:%S')
    for noisy in ('temporalio', 'rocketride', 'websockets'):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    # A failed attempt is expected here (the deploy API's 503); the activity logs one line, not a traceback.
    logging.getLogger('temporalio.activity').setLevel(logging.ERROR)
    settings.LOGS.mkdir(parents=True, exist_ok=True)
    settings.WORKER_PIDFILE.write_text(str(os.getpid()))
    client = await Client.connect(settings.TEMPORAL)
    worker = Worker(
        client,
        task_queue=settings.TASK_QUEUE,
        workflows=[DeployWorkflow],
        activities=[agent_step, deploy, check_health, notify],
    )
    logging.info('Worker running on task queue %r (pid %s)', settings.TASK_QUEUE, os.getpid())
    logging.getLogger('release-commander').info('polling for deploy work; workflow state comes from Temporal history')
    await worker.run()


if __name__ == '__main__':
    asyncio.run(main())
