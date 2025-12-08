"""
Shared utilities for Celery tasks (both GPU and CPU).
Used by both celery_gpu.py and celery_cpu.py modules.
"""

import os
import logging
from pathlib import Path
from typing import Optional, Dict, Any
from contextlib import contextmanager

logger = logging.getLogger(__name__)


def get_redis_client_for_cache():
    """
    Get Redis client for cache invalidation operations.
    Used by tasks that need to invalidate Redis caches.

    Returns:
        Redis client or None if Redis is unavailable
    """
    try:
        import redis as redis_module

        broker_url = os.getenv("CELERY_BROKER_URL")
        if broker_url and broker_url.startswith("redis://"):
            redis_client = redis_module.from_url(broker_url, decode_responses=True)
        else:
            # Handle cases where port might be a URL or invalid value
            redis_host = os.getenv("REDIS_HOST", "localhost")
            redis_port = os.getenv("REDIS_PORT", "6379")
            redis_db = os.getenv("REDIS_DB", "0")

            # Extract port number if it's a URL (e.g., tcp://host:port)
            if "://" in str(redis_port):
                import re

                port_match = re.search(r":(\d+)$", redis_port)
                if port_match:
                    redis_port = port_match.group(1)
                else:
                    redis_port = "6379"  # Default fallback

            try:
                port_int = int(redis_port)
                db_int = int(redis_db)
            except (ValueError, TypeError):
                logger.warning(
                    f"Invalid Redis port/db: port={redis_port}, db={redis_db}, using defaults"
                )
                port_int = 6379
                db_int = 0

            redis_client = redis_module.Redis(
                host=redis_host, port=port_int, db=db_int, decode_responses=True
            )

        # Test connection
        redis_client.ping()
        return redis_client

    except Exception as e:
        logger.warning(f"Redis not available for cache invalidation: {e}")
        return None


def get_postgres_dict():
    """
    Factory function for getting PostgresDictionary instance.
    Handles connection pooling and initialization.

    Returns:
        PostgresDictionary instance
    """
    from libs.pg_dictionary import PostgresDictionary

    return PostgresDictionary()


@contextmanager
def letter_log_file(letter: str, logs_dir: Path):
    """
    Context manager for letter-specific log files.
    Sets up and tears down letter-specific logging.

    Args:
        letter: Letter group identifier (e.g., 'a', 'bc', etc.)
        logs_dir: Directory for log files

    Example:
        with letter_log_file('a', LOGS_DIR):
            logger.info("Processing letter A")
    """
    letter_log_path = logs_dir / f"{letter}.txt"
    file_handler = logging.FileHandler(letter_log_path)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    )

    # Add handler
    logger.addHandler(file_handler)

    try:
        yield letter_log_path
    finally:
        # Clean up handler
        logger.removeHandler(file_handler)
        file_handler.close()


def update_task_progress(task, current: int, total: int, **extra_meta) -> None:
    """
    Helper to update Celery task progress with consistent formatting.

    Args:
        task: Celery task instance (self)
        current: Current progress count
        total: Total items to process
        **extra_meta: Additional metadata to include in progress update

    Example:
        update_task_progress(self, 10, 100, word="example", status="processing")
    """
    meta = {"current": current, "total": total, **extra_meta}
    task.update_state(state="PROGRESS", meta=meta)


def format_task_duration(seconds: float) -> str:
    """
    Format task duration in human-readable format.

    Args:
        seconds: Duration in seconds

    Returns:
        Formatted string (e.g., "2h 15m 30s", "45s", "1m 23s")
    """
    if seconds < 60:
        return f"{seconds:.0f}s"
    elif seconds < 3600:
        minutes = int(seconds // 60)
        secs = int(seconds % 60)
        return f"{minutes}m {secs}s"
    else:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        secs = int(seconds % 60)
        return f"{hours}h {minutes}m {secs}s"


def get_storage_directory() -> Path:
    """
    Get the main storage directory path.

    Returns:
        Path to storage directory
    """
    storage_dir = os.getenv(
        "STORAGE_DIRECTORY", str(Path(__file__).parent.parent.parent)
    )
    return Path(storage_dir)


def get_asset_directory() -> Path:
    """
    Get the high-resolution assets directory path.

    Returns:
        Path to assets directory
    """
    storage_dir = get_storage_directory()
    asset_dir = os.getenv(
        "ASSET_DIRECTORY", str(storage_dir / "asset_library" / "hires")
    )
    return Path(asset_dir)


def get_logs_directory() -> Path:
    """
    Get the logs directory path, creating it if needed.

    Returns:
        Path to logs directory
    """
    storage_dir = get_storage_directory()
    logs_dir = storage_dir / "logs"
    logs_dir.mkdir(exist_ok=True, parents=True)
    return logs_dir
