"""
Celery configuration for honeyspeak-builder.
Shared configuration between celery_gpu.py and celery_cpu.py modules.
"""

import os
import logging
from pathlib import Path
from celery import Celery, Task
from celery.utils.log import get_task_logger
from datetime import datetime

# Setup logging directory
STORAGE_DIRECTORY = os.getenv("STORAGE_DIRECTORY", str(Path(__file__).parent.parent))
LOGS_DIR = Path(STORAGE_DIRECTORY) / "logs"
LOGS_DIR.mkdir(exist_ok=True, parents=True)

logger = get_task_logger(__name__)


class LoggingTask(Task):
    """Base task class that adds file logging."""

    def __call__(self, *args, **kwargs):
        # Setup task-specific log file
        task_name = self.name.split(".")[-1]
        log_file = LOGS_DIR / f"{task_name}_{datetime.now().strftime('%Y%m%d')}.log"

        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(
            logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        )
        logger.addHandler(file_handler)

        try:
            return super().__call__(*args, **kwargs)
        finally:
            logger.removeHandler(file_handler)


# Initialize Celery app
celery_app = Celery(
    "honeyspeak_tasks",
    broker=os.getenv("CELERY_BROKER_URL", "amqp://guest:guest@localhost:5672//"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0"),
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    broker_transport_options={
        "priority_steps": list(range(6)),  # 0-5
        "queue_order_strategy": "priority",
        "max_priority": 5,
        "visibility_timeout": 3600,
        "queue_arguments": {"x-max-priority": 5},
    },
    # Include task modules so they're registered with the worker
    include=["scripts.celery_gpu", "scripts.celery_cpu", "scripts.automod"],
    # Task routing: GPU tasks go to 'gpu' queue, all others go to 'cpu' queue
    task_routes={
        "scripts.automod.audio_mod_short": {"queue": "gpu"},
        "scripts.automod.automod_image": {"queue": "gpu"},
        "scripts.celery_gpu.generate_definition_audio_task": {"queue": "gpu"},
        "scripts.celery_gpu.generate_definition_image_task": {"queue": "gpu"},
        "scripts.celery_gpu.generate_story_audio_task": {"queue": "gpu"},
        "scripts.celery_gpu.generate_story_image_task": {"queue": "gpu"},
        "scripts.celery_gpu.generate_word_audio_task": {"queue": "gpu"},
    },
    task_default_queue="cpu",
    task_create_missing_queues=True,
)

# Export for use in task modules
__all__ = ["celery_app", "LoggingTask", "LOGS_DIR"]
