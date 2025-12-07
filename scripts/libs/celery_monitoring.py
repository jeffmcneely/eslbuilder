"""
Celery monitoring utilities for queue inspection, task tracking, and queue management.
Extracted from app.py to reduce file size and improve maintainability.
"""

import time
from typing import Dict, List, Any, Tuple


def get_celery_status(celery_app) -> Tuple[Dict[str, Any], int]:
    """
    Get comprehensive Celery queue status including workers, tasks, and timing estimates.

    Args:
        celery_app: Celery application instance

    Returns:
        Tuple of (response_dict, status_code)
    """
    try:
        # Inspect Celery workers
        inspect = celery_app.control.inspect()

        # Get active tasks
        active_tasks = inspect.active() or {}

        # Get scheduled tasks
        scheduled_tasks = inspect.scheduled() or {}

        # Get reserved tasks
        reserved_tasks = inspect.reserved() or {}

        # Get registered tasks
        registered_tasks = inspect.registered() or {}

        # Get stats
        stats = inspect.stats() or {}

        # Count tasks
        active_count = sum(len(tasks) for tasks in active_tasks.values())
        scheduled_count = sum(len(tasks) for tasks in scheduled_tasks.values())
        reserved_count = sum(len(tasks) for tasks in reserved_tasks.values())

        # Get actual pending tasks count from broker (RabbitMQ or Redis)
        # Reserved tasks are limited by prefetch, so we need to check the broker queue
        pending_count = 0
        pending_cpu = 0
        pending_gpu = 0
        redis_client = None

        try:
            broker_url = celery_app.conf.broker_url

            # Check if using RabbitMQ
            if broker_url and "amqp://" in broker_url:
                import pika
                from urllib.parse import urlparse

                # Parse RabbitMQ URL
                parsed = urlparse(broker_url)
                credentials = pika.PlainCredentials(
                    parsed.username or "guest", parsed.password or "guest"
                )
                parameters = pika.ConnectionParameters(
                    host=parsed.hostname or "localhost",
                    port=parsed.port or 5672,
                    virtual_host=parsed.path.lstrip("/") or "/",
                    credentials=credentials,
                )

                connection = pika.BlockingConnection(parameters)
                channel = connection.channel()

                # Check both 'cpu' and 'gpu' queues
                for queue_name in ["cpu", "gpu"]:
                    try:
                        method = channel.queue_declare(
                            queue=queue_name, durable=True, passive=True
                        )
                        count = method.method.message_count
                        if queue_name == "cpu":
                            pending_cpu = count
                        else:
                            pending_gpu = count
                    except Exception as q_error:
                        print(
                            f"[celery_monitoring] Queue {queue_name} not found: {q_error}"
                        )

                pending_count = pending_cpu + pending_gpu
                connection.close()

            # Check if using Redis
            elif broker_url and "redis" in broker_url:
                import redis

                # Parse Redis URL
                redis_client = redis.from_url(broker_url)
                # Check both cpu and gpu queues
                pending_cpu = redis_client.llen("cpu")
                pending_gpu = redis_client.llen("gpu")
                pending_count = pending_cpu + pending_gpu

        except Exception as broker_error:
            # If broker inspection fails, fall back to 0
            print(f"[celery_monitoring] Broker queue inspection failed: {broker_error}")
            import traceback

            traceback.print_exc()
            pending_count = 0
            pending_cpu = 0
            pending_gpu = 0

        # Get timing stats for later use
        avg_audio_time = 0
        avg_image_time = 0

        # Try to get timing from Redis result backend
        try:
            import redis

            result_backend = celery_app.conf.result_backend
            if result_backend and "redis" in result_backend:
                redis_client = redis.from_url(result_backend)
                # Get average times from stored timings
                audio_times = redis_client.lrange(
                    "task_times:generate_definition_audio", 0, -1
                )
                if audio_times:
                    avg_audio_time = sum(float(t) for t in audio_times) / len(
                        audio_times
                    )

                image_times = redis_client.lrange(
                    "task_times:generate_definition_image", 0, -1
                )
                if image_times:
                    avg_image_time = sum(float(t) for t in image_times) / len(
                        image_times
                    )
                redis_client.close()
        except Exception as timing_error:
            print(f"[celery_monitoring] Error fetching timing stats: {timing_error}")

        # Format active tasks for display
        formatted_active = []
        for worker, tasks in active_tasks.items():
            for task in tasks:
                task_id = task.get("id", "unknown")
                task_info = {
                    "worker": worker,
                    "name": task.get("name", "unknown"),
                    "id": task_id,
                    "args": str(task.get("args", [])),
                    "kwargs": str(task.get("kwargs", {})),
                    "time_start": task.get("time_start", 0),
                    "progress": None,
                }

                # Try to get progress info for this task
                try:
                    if task_id != "unknown":
                        res = celery_app.AsyncResult(task_id)
                        if res.state == "PROGRESS" and res.info:
                            task_info["progress"] = {
                                "current": res.info.get("current", 0),
                                "total": res.info.get("total", 0),
                                "percent": (
                                    int(
                                        (
                                            res.info.get("current", 0)
                                            / res.info.get("total", 1)
                                        )
                                        * 100
                                    )
                                    if res.info.get("total", 0) > 0
                                    else 0
                                ),
                                "word": res.info.get("word", ""),
                            }
                except Exception as progress_error:
                    # If we can't get progress, just continue without it
                    pass

                formatted_active.append(task_info)

        # Format scheduled tasks
        formatted_scheduled = []
        for worker, tasks in scheduled_tasks.items():
            for task in tasks:
                formatted_scheduled.append(
                    {
                        "worker": worker,
                        "name": task.get("request", {}).get("name", "unknown"),
                        "id": task.get("request", {}).get("id", "unknown"),
                        "eta": task.get("eta", "unknown"),
                    }
                )

        # Limit to first 10 scheduled tasks
        formatted_scheduled = formatted_scheduled[:10]

        # Format reserved/pending tasks
        formatted_reserved = []
        for worker, tasks in reserved_tasks.items():
            for task in tasks:
                formatted_reserved.append(
                    {
                        "worker": worker,
                        "name": task.get("name", "unknown"),
                        "id": task.get("id", "unknown"),
                        "args": str(task.get("args", [])),
                        "kwargs": str(task.get("kwargs", {})),
                    }
                )

        # Get worker info
        workers = []
        for worker, worker_stats in stats.items():
            workers.append(
                {
                    "name": worker,
                    "status": "online",
                    "pool": worker_stats.get("pool", {}).get(
                        "implementation", "unknown"
                    ),
                    "max_concurrency": worker_stats.get("pool", {}).get(
                        "max-concurrency", 0
                    ),
                }
            )

        # Format registered tasks
        formatted_registered = {}
        for worker, tasks in registered_tasks.items():
            formatted_registered[worker] = sorted(tasks) if tasks else []

        # Calculate estimate time remaining
        estimated_time_remaining = 0
        task_breakdown = {"audio": 0, "image": 0, "other": 0}

        try:
            # Count task types in pending + reserved
            all_waiting_tasks = []
            for tasks in reserved_tasks.values():
                all_waiting_tasks.extend(tasks)

            # Use task names from active/reserved to estimate distribution
            for task in all_waiting_tasks:
                task_name = task.get("name", "")
                if "audio" in task_name.lower():
                    task_breakdown["audio"] += 1
                elif "image" in task_name.lower():
                    task_breakdown["image"] += 1
                else:
                    task_breakdown["other"] += 1

            # Estimate remaining time based on pending count and task distribution
            if pending_count > 0:
                # If we have task breakdown, use weighted average
                if task_breakdown["audio"] + task_breakdown["image"] > 0:
                    total_tasks = (
                        task_breakdown["audio"]
                        + task_breakdown["image"]
                        + task_breakdown["other"]
                    )
                    if total_tasks > 0:
                        audio_ratio = task_breakdown["audio"] / total_tasks
                        image_ratio = task_breakdown["image"] / total_tasks
                        other_ratio = task_breakdown["other"] / total_tasks

                        # Estimate average time per task
                        avg_task_time = (
                            audio_ratio * (avg_audio_time if avg_audio_time > 0 else 5)
                            + image_ratio
                            * (avg_image_time if avg_image_time > 0 else 10)
                            + other_ratio * 3  # Default 3s for other tasks
                        )
                    else:
                        avg_task_time = 5  # Default fallback
                else:
                    # No breakdown available, use simple average
                    if avg_audio_time > 0 and avg_image_time > 0:
                        avg_task_time = (avg_audio_time + avg_image_time) / 2
                    elif avg_audio_time > 0:
                        avg_task_time = avg_audio_time
                    elif avg_image_time > 0:
                        avg_task_time = avg_image_time
                    else:
                        avg_task_time = 5  # Default fallback

                # Calculate estimated time for pending tasks
                # Adjust for concurrent workers
                worker_count = len(workers) if workers else 1
                max_concurrency = (
                    sum(w.get("max_concurrency", 1) for w in workers) if workers else 1
                )

                # Time = (pending tasks / worker concurrency) * avg time per task
                estimated_time_remaining = (
                    pending_count / max_concurrency
                ) * avg_task_time

        except Exception as timing_error:
            print(f"[celery_monitoring] Error calculating timing: {timing_error}")

        # Create pending_by_priority dict with all pending tasks under priority 0
        pending_by_priority = {"0": pending_count}

        # Separate workers by queue
        cpu_workers = [w for w in workers if "cpu-celery" in w.get("name", "")]
        gpu_workers = [w for w in workers if "gpu-celery" in w.get("name", "")]

        # Separate active tasks by queue (infer from worker name)
        cpu_active = [
            t for t in formatted_active if "cpu-celery" in t.get("worker", "")
        ]
        gpu_active = [
            t for t in formatted_active if "gpu-celery" in t.get("worker", "")
        ]

        # Separate reserved tasks by queue
        cpu_reserved = [
            t for t in formatted_reserved if "cpu-celery" in t.get("worker", "")
        ]
        gpu_reserved = [
            t for t in formatted_reserved if "gpu-celery" in t.get("worker", "")
        ]

        response = {
            "success": True,
            "workers": workers,
            "active_count": active_count,
            "scheduled_count": scheduled_count,
            "reserved_count": reserved_count,
            "pending_count": pending_count,
            "pending_by_priority": pending_by_priority,
            "active_tasks": formatted_active,
            "scheduled_tasks": formatted_scheduled,
            "reserved_tasks": formatted_reserved,
            "registered_tasks": formatted_registered,
            "timestamp": time.time(),
            "timing": {
                "avg_audio_time": round(avg_audio_time, 2),
                "avg_image_time": round(avg_image_time, 2),
                "estimated_time_remaining": round(estimated_time_remaining, 1),
                "task_breakdown": task_breakdown,
            },
            # Per-queue metrics
            "queues": {
                "cpu": {
                    "pending": pending_cpu,
                    "active": len(cpu_active),
                    "reserved": len(cpu_reserved),
                    "workers": cpu_workers,
                    "active_tasks": cpu_active,
                    "reserved_tasks": cpu_reserved,
                },
                "gpu": {
                    "pending": pending_gpu,
                    "active": len(gpu_active),
                    "reserved": len(gpu_reserved),
                    "workers": gpu_workers,
                    "active_tasks": gpu_active,
                    "reserved_tasks": gpu_reserved,
                },
            },
        }

        return response, 200

    except Exception as e:
        error_response = {
            "success": False,
            "error": str(e),
            "workers": [],
            "active_count": 0,
            "scheduled_count": 0,
            "reserved_count": 0,
            "pending_count": 0,
            "pending_by_priority": {"0": 0},
            "active_tasks": [],
            "scheduled_tasks": [],
            "reserved_tasks": [],
            "registered_tasks": {},
        }
        return error_response, 500


def clear_celery_queues(celery_app) -> Tuple[Dict[str, Any], int]:
    """
    Clear all pending tasks from Celery queues and revoke scheduled tasks.

    Args:
        celery_app: Celery application instance

    Returns:
        Tuple of (response_dict, status_code)
    """
    try:
        broker_url = celery_app.conf.broker_url
        purged_count = 0
        revoked_count = 0

        # First, revoke all scheduled tasks
        try:
            inspect = celery_app.control.inspect()
            scheduled_tasks = inspect.scheduled() or {}

            # Revoke each scheduled task
            for worker, tasks in scheduled_tasks.items():
                for task in tasks:
                    task_id = task.get("request", {}).get("id")
                    if task_id:
                        celery_app.control.revoke(task_id, terminate=True)
                        revoked_count += 1
        except Exception as revoke_error:
            print(f"[celery_monitoring] Error revoking scheduled tasks: {revoke_error}")

        # Check if using RabbitMQ
        if broker_url and "amqp://" in broker_url:
            try:
                import pika
                from urllib.parse import urlparse

                # Parse RabbitMQ URL
                parsed = urlparse(broker_url)
                credentials = pika.PlainCredentials(
                    parsed.username or "guest", parsed.password or "guest"
                )
                parameters = pika.ConnectionParameters(
                    host=parsed.hostname or "localhost",
                    port=parsed.port or 5672,
                    virtual_host=parsed.path.lstrip("/") or "/",
                    credentials=credentials,
                )

                connection = pika.BlockingConnection(parameters)
                channel = connection.channel()

                # Purge both 'cpu' and 'gpu' queues
                for queue_name in ["cpu", "gpu"]:
                    try:
                        method = channel.queue_purge(queue=queue_name)
                        purged_count += method.method.message_count
                    except Exception as q_error:
                        print(
                            f"[celery_monitoring] Error purging queue {queue_name}: {q_error}"
                        )

                connection.close()

                message = f"Purged {purged_count} pending tasks from RabbitMQ queue"
                if revoked_count > 0:
                    message += f" and revoked {revoked_count} scheduled tasks"

                return (
                    {
                        "success": True,
                        "purged_count": purged_count,
                        "revoked_count": revoked_count,
                        "message": message,
                    },
                    200,
                )
            except ImportError:
                return (
                    {
                        "success": False,
                        "error": "pika library not installed. Install with: pip install pika",
                    },
                    500,
                )
            except Exception as rmq_error:
                return (
                    {
                        "success": False,
                        "error": f"RabbitMQ error: {str(rmq_error)}",
                    },
                    500,
                )

        # Check if using Redis
        elif broker_url and "redis" in broker_url:
            try:
                import redis

                redis_client = redis.from_url(broker_url)

                # Purge both 'cpu' and 'gpu' queues
                for queue_name in ["cpu", "gpu"]:
                    try:
                        count = redis_client.llen(queue_name)
                        redis_client.delete(queue_name)
                        purged_count += count
                    except Exception as q_error:
                        print(
                            f"[celery_monitoring] Error purging queue {queue_name}: {q_error}"
                        )

                redis_client.close()

                message = f"Purged {purged_count} pending tasks from Redis queue"
                if revoked_count > 0:
                    message += f" and revoked {revoked_count} scheduled tasks"

                return (
                    {
                        "success": True,
                        "purged_count": purged_count,
                        "revoked_count": revoked_count,
                        "message": message,
                    },
                    200,
                )
            except ImportError:
                return (
                    {
                        "success": False,
                        "error": "redis library not installed. Install with: pip install redis",
                    },
                    500,
                )
            except Exception as redis_error:
                return (
                    {
                        "success": False,
                        "error": f"Redis error: {str(redis_error)}",
                    },
                    500,
                )
        else:
            return (
                {
                    "success": False,
                    "error": "Unsupported broker type. Only RabbitMQ (amqp://) and Redis are supported.",
                },
                400,
            )

    except Exception as e:
        import traceback

        traceback.print_exc()
        return (
            {
                "success": False,
                "error": str(e),
            },
            500,
        )
