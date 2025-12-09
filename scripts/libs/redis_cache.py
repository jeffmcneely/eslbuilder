"""
Redis caching utilities for moderator asset discovery.
Extracted from moderator.py to improve maintainability.
"""

import os
import re
import time
import datetime
import logging
from pathlib import Path
from typing import Set

# Get logger
logger = logging.getLogger(__name__)

# Performance debugging flag
DEBUG_TIMING = os.getenv("DEBUG_TIMING", "0") in ("1", "true", "True")

# Redis connection - make it lazy to avoid import-time errors
redis_client = None
redis_connection_attempted = False  # Track if we've already tried to connect


def get_redis_client():
    """Get or create Redis client lazily. Only logs connection failure once."""
    global redis_client, redis_connection_attempted

    # If we've already tried and failed, return None immediately
    if redis_connection_attempted and redis_client is None:
        return None

    if redis_client is None and not redis_connection_attempted:
        redis_connection_attempted = True  # Mark that we've tried
        try:
            import redis as redis_module

            # Try to use CELERY_RESULT_BACKEND if available (preferred for Redis)
            result_backend = os.getenv("CELERY_RESULT_BACKEND")
            if result_backend and result_backend.startswith("redis://"):
                # Parse redis://host:port/db format
                redis_client = redis_module.from_url(
                    result_backend, decode_responses=True
                )
            else:
                # Try to use CELERY_BROKER_URL if available (from Kubernetes/Docker env)
                broker_url = os.getenv("CELERY_BROKER_URL")
                if broker_url and broker_url.startswith("redis://"):
                    # Parse redis://host:port/db format
                    redis_client = redis_module.from_url(
                        broker_url, decode_responses=True
                    )
                else:
                    # Fall back to individual env vars with robust parsing
                    redis_host = os.getenv("REDIS_HOST", "redis")
                    redis_port = os.getenv("REDIS_PORT", "6379")
                    redis_db = os.getenv("REDIS_DB", "0")

                    # Handle cases where port/db might be URLs or invalid values
                    try:
                        # Extract port number if it's a URL (e.g., tcp://host:port)
                        if "://" in redis_port:
                            # Extract port from URL format
                            port_match = re.search(r":(\d+)$", redis_port)
                            if port_match:
                                redis_port = port_match.group(1)
                            else:
                                redis_port = "6379"  # Default fallback

                        port_int = int(redis_port)
                        db_int = int(redis_db)
                    except (ValueError, TypeError):
                        logger.info(
                            f"[REDIS_CACHE] Invalid Redis port/db values: port={redis_port}, db={redis_db}, using defaults"
                        )
                        port_int = 6379
                        db_int = 0

                    redis_client = redis_module.Redis(
                        host=redis_host, port=port_int, db=db_int, decode_responses=True
                    )

            # Test connection
            redis_client.ping()
            logger.info("[REDIS_CACHE] Redis connection established")
        except Exception as e:
            # Log once, then use filesystem fallback silently
            logger.info(
                f"[REDIS_CACHE] Redis not available, using filesystem fallback for image lookups"
            )
            if DEBUG_TIMING:
                logger.debug(f"[REDIS_CACHE DEBUG] Redis error details: {e}")
            redis_client = None

    return redis_client


# Redis key for the asset cache
REDIS_ASSETS_KEY = "moderator:assets:all"

# Allowed image extensions and safe filename pattern
ALLOWED_EXTS = {".png", ".jpg", ".heic"}
SAFE_IMAGE_RE = re.compile(r"^image_[0-9a-fA-F\-]+_\d+(?:_\d+)?\.(?:png|jpg|heic)$")

# Allowed audio extensions and safe filename patterns
ALLOWED_AUDIO_EXTS = {".mp3", ".wav", ".m4a", ".ogg", ".aac"}
SAFE_WORD_AUDIO_RE = re.compile(r"^word_[0-9a-fA-F\-]+_0\.(?:mp3|wav|m4a|ogg|aac)$")
SAFE_DEF_AUDIO_RE = re.compile(
    r"^shortdef_[0-9a-fA-F\-]+_\d+_\d+\.(?:mp3|wav|m4a|ogg|aac)$"
)
SAFE_STORY_AUDIO_RE = re.compile(r"^story_[0-9a-fA-F\-]+_\d+\.(?:mp3|wav|m4a|ogg|aac)$")


def scan_asset_directory_to_redis(
    asset_dir: str, save_subdirectories: bool, log_dir: str = None
) -> int:
    """Scan asset directory and populate Redis cache with all asset filenames (images and audio).

    Args:
        asset_dir: Path to asset directory to scan
        save_subdirectories: Whether to save relative paths with subdirectories
        log_dir: Directory for cache dump files (optional)

    Returns:
        Number of asset files found and cached
    """
    t0 = time.time() if DEBUG_TIMING else None

    logger.debug(
        f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Starting scan for asset_dir={asset_dir}"
    )

    redis = get_redis_client()
    if not redis:
        logger.debug(
            f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Redis not available, skipping cache"
        )
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] scan_asset_directory_to_redis: Redis not available, skipping cache"
            )
        return 0

    p = Path(asset_dir)
    if not p.exists():
        logger.debug(
            f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: asset_dir does not exist: {asset_dir}"
        )
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] scan_asset_directory_to_redis: asset_dir not found: {asset_dir}"
            )
        return 0

    logger.debug(
        f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Directory exists, starting file scan"
    )

    # Find all asset files matching the pattern (recursively scan subdirectories)
    asset_files = set()
    try:
        logger.debug(
            f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Scanning all files with rglob('*')"
        )
        for asset_path in p.rglob("*"):
            # Skip files in directories containing "temp"
            path_parts = asset_path.parts
            if any("temp" in part.lower() for part in path_parts):
                continue

            if (
                SAFE_IMAGE_RE.match(asset_path.name)
                or SAFE_WORD_AUDIO_RE.match(asset_path.name)
                or SAFE_DEF_AUDIO_RE.match(asset_path.name)
                or SAFE_STORY_AUDIO_RE.match(asset_path.name)
            ):

                # Store relative path from asset_dir to support subdirectories
                if save_subdirectories:
                    rel_path = str(asset_path.relative_to(p))
                    asset_files.add(rel_path)
                else:
                    asset_files.add(asset_path.name)

        logger.debug(
            f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: File scanning complete, found {len(asset_files)} total asset files"
        )

    except Exception as e:
        logger.error(
            f"[REDIS_CACHE ERROR] scan_asset_directory_to_redis: Exception during asset directory scan: {e}"
        )
        if DEBUG_TIMING:
            import traceback

            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Scan traceback: {traceback.format_exc()}"
            )
        return 0

    logger.debug(
        f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Preparing to populate Redis cache with {len(asset_files)} files"
    )

    # Dump asset_files to log file if log_dir provided
    if log_dir:
        try:
            timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M")
            cache_dump_path = os.path.join(log_dir, f"{timestamp}-cache.txt")
            with open(cache_dump_path, "w") as f:
                f.write(f"# Asset cache dump - {datetime.datetime.now().isoformat()}\n")
                f.write(f"# Total files: {len(asset_files)}\n")
                f.write(f"# Asset directory: {asset_dir}\n\n")
                for asset_file in sorted(asset_files):
                    f.write(f"{asset_file}\n")
            logger.info(
                f"[REDIS_CACHE] Dumped {len(asset_files)} asset files to {cache_dump_path}"
            )
        except Exception as dump_error:
            logger.error(
                f"[REDIS_CACHE ERROR] Failed to dump cache to file: {dump_error}"
            )

    # Store as a Redis set for O(1) membership checks
    try:
        if asset_files:
            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Clearing existing Redis cache"
            )
            redis.delete(REDIS_ASSETS_KEY)  # Clear existing
            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Adding {len(asset_files)} files to Redis cache"
            )
            redis.sadd(REDIS_ASSETS_KEY, *asset_files)
            # Set expiry to 1 hour
            redis.expire(REDIS_ASSETS_KEY, 3600)
            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Redis cache populated successfully"
            )
        else:
            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: No asset files found, skipping Redis population"
            )
    except Exception as e:
        logger.error(
            f"[REDIS_CACHE ERROR] scan_asset_directory_to_redis: Exception during Redis cache population: {e}"
        )
        if DEBUG_TIMING:
            import traceback

            logger.debug(
                f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Redis traceback: {traceback.format_exc()}"
            )
        return 0

    logger.debug(
        f"[REDIS_CACHE DEBUG] scan_asset_directory_to_redis: Scan and cache population complete"
    )

    if DEBUG_TIMING:
        scan_time = time.time() - t0
        logger.info(
            f"[TIMING] scan_asset_directory_to_redis: found {len(asset_files)} assets in {scan_time:.4f}s"
        )

    return len(asset_files)


def get_cached_assets() -> Set[str]:
    """Get all asset filenames from Redis cache.

    Returns:
        Set of asset filenames (or empty set if Redis unavailable)
    """
    redis = get_redis_client()
    if not redis:
        return set()

    try:
        members = redis.smembers(REDIS_ASSETS_KEY)
        return members if members else set()
    except Exception as e:
        logger.warning(f"[REDIS_CACHE] Failed to get cached assets: {e}")
        return set()
