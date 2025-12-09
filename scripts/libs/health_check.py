"""
Health check utilities for verifying service connectivity.
Extracted from app.py to keep health route clean.
"""

import os
import logging
from typing import Dict
from urllib.parse import urlparse

logger = logging.getLogger(__name__)


def check_postgres_connection(connection_string: str = None) -> bool:
    """
    Check PostgreSQL database connectivity.

    Args:
        connection_string: PostgreSQL connection string (defaults to env var)

    Returns:
        True if connection successful, False otherwise
    """
    import psycopg2

    conn_str = connection_string or os.getenv("POSTGRES_CONNECTION")
    if not conn_str:
        logger.warning("POSTGRES_CONNECTION not set")
        return False

    try:
        conn = psycopg2.connect(conn_str, connect_timeout=1)
        conn.close()
        return True
    except Exception as e:
        logger.error(f"PostgreSQL connection failed: {e}")
        return False


def check_redis_connection(redis_url: str = None) -> bool:
    """
    Check Redis connectivity.

    Args:
        redis_url: Redis URL (defaults to CELERY_RESULT_BACKEND env var)

    Returns:
        True if connection successful, False otherwise
    """
    import redis

    url = redis_url or os.getenv("CELERY_RESULT_BACKEND")
    if not url or "redis" not in url:
        logger.warning(f"Redis URL not set or invalid: {url}")
        return False

    try:
        r = redis.from_url(url, socket_timeout=1)
        r.ping()
        r.close()
        return True
    except Exception as e:
        logger.error(f"Redis connection failed: {e}")
        return False


def check_rabbitmq_connection(broker_url: str = None) -> bool:
    """
    Check RabbitMQ connectivity.

    Args:
        broker_url: RabbitMQ broker URL (defaults to CELERY_BROKER_URL env var)

    Returns:
        True if connection successful, False otherwise
    """
    import pika

    url = broker_url or os.getenv("CELERY_BROKER_URL")
    if not url or "amqp://" not in url:
        logger.warning(f"RabbitMQ URL not set or invalid: {url}")
        return False

    try:
        parsed = urlparse(url)
        credentials = pika.PlainCredentials(
            parsed.username or "guest", parsed.password or "guest"
        )
        parameters = pika.ConnectionParameters(
            host=parsed.hostname or "localhost",
            port=parsed.port or 5672,
            virtual_host=parsed.path.lstrip("/") or "/",
            credentials=credentials,
            connection_attempts=1,
            socket_timeout=1,
        )
        connection = pika.BlockingConnection(parameters)
        connection.close()
        return True
    except Exception as e:
        logger.error(f"RabbitMQ connection failed: {e}")
        return False


def check_comfy_server(server_url: str = None) -> bool:
    """
    Check ComfyUI server accessibility.

    Args:
        server_url: ComfyUI server URL (defaults to COMFYUI_SERVER env var)

    Returns:
        True if server accessible, False otherwise
    """
    import requests

    url = server_url or os.getenv("COMFYUI_SERVER")
    if not url:
        logger.warning("COMFYUI_SERVER not set")
        return False

    try:
        resp = requests.get(url, timeout=1)
        return resp.status_code == 200
    except Exception as e:
        logger.error(f"ComfyUI server check failed: {e}")
        return False


def check_local_llm(llm_url: str = None) -> bool:
    """
    Check local LLM server accessibility.

    Args:
        llm_url: Local LLM URL (defaults to LOCAL_LLM_URL env var)

    Returns:
        True if server accessible, False otherwise
    """
    import requests

    url = llm_url or os.getenv("LOCAL_LLM_URL")
    if not url:
        logger.warning("LOCAL_LLM_URL not set")
        return False

    try:
        resp = requests.get(f"http://{url}/", timeout=1)
        return resp.status_code == 200
    except Exception as e:
        logger.error(f"Local LLM check failed: {e}")
        return False


def check_storage_directory(storage_dir: str = None) -> bool:
    """
    Check if storage directory is writable.

    Args:
        storage_dir: Storage directory path (defaults to STORAGE_DIRECTORY env var)

    Returns:
        True if writable, False otherwise
    """
    path = storage_dir or os.getenv("STORAGE_DIRECTORY")
    if not path:
        logger.warning("STORAGE_DIRECTORY not set")
        return False

    return os.access(path, os.W_OK)


def check_api_keys() -> Dict[str, bool]:
    """
    Check if required API keys are set.

    Returns:
        Dict with keys: DICTIONARY_API_KEY, OPENAI_API_KEY
    """
    return {
        "DICTIONARY_API_KEY": bool(os.getenv("DICTIONARY_API_KEY")),
        "OPENAI_API_KEY": bool(os.getenv("OPENAI_API_KEY")),
    }


def check_broker_backend() -> Dict[str, any]:
    """
    Check Celery broker and result backend connectivity.

    Returns:
        Dict with keys: CELERY_BROKER_URL, CELERY_RESULT_BACKEND
        Values are either "redis", "rabbitmq", True, or False
    """
    results = {}

    # Check broker
    broker_url = os.getenv("CELERY_BROKER_URL")
    if broker_url:
        if "amqp://" in broker_url:
            results["CELERY_BROKER_URL"] = (
                "rabbitmq" if check_rabbitmq_connection(broker_url) else False
            )
        elif "redis" in broker_url:
            import redis

            try:
                r = redis.from_url(broker_url, socket_timeout=1)
                r.ping()
                r.close()
                results["CELERY_BROKER_URL"] = "redis"
            except:
                results["CELERY_BROKER_URL"] = False
        else:
            results["CELERY_BROKER_URL"] = False
    else:
        results["CELERY_BROKER_URL"] = False
        logger.warning("CELERY_BROKER_URL not set")

    # Check backend
    backend_url = os.getenv("CELERY_RESULT_BACKEND")
    if backend_url and "redis" in backend_url:
        results["CELERY_RESULT_BACKEND"] = (
            "redis" if check_redis_connection(backend_url) else False
        )
    else:
        results["CELERY_RESULT_BACKEND"] = False
        if not backend_url:
            logger.warning("CELERY_RESULT_BACKEND not set")

    return results


def get_all_health_checks(test_client=None) -> Dict[str, any]:
    """
    Run all health checks and return results.

    Args:
        test_client: Flask test client for endpoint checks (optional)

    Returns:
        Dict with all health check results
    """
    results = {}

    # Check Flask endpoints if test client provided
    if test_client:
        endpoints = [
            "/build_dictionary",
            "/build_assets",
            "/moderator/",
            "/packages/build",
            "/stories/build",
            "/stories/view",
            "/database",
            "/celery_status",
            "/logs",
            "/tests/build",
            "/tests/view",
            "/migration",
        ]

        for ep in endpoints:
            try:
                resp = test_client.get(ep)
                results[ep] = resp.status_code == 200
            except Exception as e:
                logger.error(f"Health check failed for {ep}: {e}")
                results[ep] = False

    # Check external services
    results["LOCAL_LLM_URL"] = check_local_llm()
    results["COMFYUI_SERVER"] = check_comfy_server()

    # Check connections
    results["POSTGRES_CONNECTION"] = check_postgres_connection()
    results.update(check_broker_backend())
    results["STORAGE_DIRECTORY"] = check_storage_directory()

    # Check API keys
    results.update(check_api_keys())

    # Add debug settings
    results["DEBUG_TIMING"] = os.getenv("DEBUG_TIMING", "0")
    results["CELERYD_LOG_LEVEL"] = os.getenv("CELERYD_LOG_LEVEL", "DEBUG")

    return results
