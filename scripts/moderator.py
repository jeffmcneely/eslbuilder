import os
import re
import time
import json
from pathlib import Path
from typing import List, Dict, Set, Any

from dotenv import load_dotenv
from flask import (
    Blueprint,
    Flask,
    jsonify,
    request,
    url_for,
    send_from_directory,
    render_template,
    abort,
    current_app,
)

load_dotenv()

import logging
import datetime

# Logging setup
storage_dir = os.getenv("STORAGE_DIRECTORY", "asset_library")
log_dir = os.path.join(storage_dir, "logs")
os.makedirs(log_dir, exist_ok=True)
log_file = os.path.join(log_dir, "moderator.log")
logger = logging.getLogger(__name__)
handler = logging.FileHandler(log_file)
formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)
logger.addHandler(handler)
logger.setLevel(logging.DEBUG)
logger.propagate = False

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
                            import re

                            port_match = re.search(r":(\d+)$", redis_port)
                            if port_match:
                                redis_port = port_match.group(1)
                            else:
                                redis_port = "6379"  # Default fallback

                        port_int = int(redis_port)
                        db_int = int(redis_db)
                    except (ValueError, TypeError):
                        logger.info(
                            f"[MODERATOR] Invalid Redis port/db values: port={redis_port}, db={redis_db}, using defaults"
                        )
                        port_int = 6379
                        db_int = 0

                    redis_client = redis_module.Redis(
                        host=redis_host, port=port_int, db=db_int, decode_responses=True
                    )

            # Test connection
            redis_client.ping()
            logger.info("[MODERATOR] Redis connection established")
        except Exception as e:
            # Log once, then use filesystem fallback silently
            logger.info(
                f"[MODERATOR] Redis not available, using filesystem fallback for image lookups"
            )
            if DEBUG_TIMING:
                logger.debug(f"[MODERATOR DEBUG] Redis error details: {e}")
            redis_client = None

    return redis_client


# Redis key for the image cache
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

# Blueprint used by the main Flask app
moderator_bp = Blueprint("moderator", __name__, template_folder="templates")


def discover_asset_path(filename: str, asset_dir: str) -> Path:
    """Discover the actual filesystem path for an asset file.

    Tries multiple locations in order:
    1. image/ subdirectory (for image_* files)
    2. Root of asset_dir (legacy structure)
    3. As-is if filename contains subdirectory path

    Args:
        filename: Filename or relative path to find
        asset_dir: Base asset directory

    Returns:
        Resolved Path object if file exists

    Raises:
        FileNotFoundError: If file not found in any location (includes attempted paths in message)
        ValueError: If path is outside asset_dir (path traversal attempt)
    """
    attempted_paths = []
    assets_root = Path(asset_dir).resolve()

    # Path 1: Check if file is in image/ subdirectory (new structure)
    if filename.startswith("image_"):
        image_subdir_path = Path(asset_dir) / "image" / filename
        attempted_paths.append(str(image_subdir_path))
        if image_subdir_path.exists():
            # Verify path is within asset_dir
            try:
                image_subdir_path.resolve().relative_to(assets_root)
                logger.debug(
                    f"[DISCOVER_ASSET] Found in image/ subdirectory: {filename}"
                )
                return image_subdir_path
            except ValueError:
                logger.warning(f"[DISCOVER_ASSET] Path traversal attempt: {filename}")
                raise ValueError(f"Path outside asset directory: {filename}")
    elif (
        filename.startswith("word_")
        or filename.startswith("shortdef_")
        or filename.startswith("story_")
    ):
        audio_subdir_path = Path(asset_dir) / "audio" / filename
        attempted_paths.append(str(audio_subdir_path))
        if audio_subdir_path.exists():
            # Verify path is within asset_dir
            try:
                audio_subdir_path.resolve().relative_to(assets_root)
                logger.debug(
                    f"[DISCOVER_ASSET] Found in audio/ subdirectory: {filename}"
                )
                return audio_subdir_path
            except ValueError:
                logger.warning(f"[DISCOVER_ASSET] Path traversal attempt: {filename}")
                raise ValueError(f"Path outside asset directory: {filename}")
    # Path 2: Check root of asset_dir (legacy structure)
    root_path = Path(asset_dir) / filename
    attempted_paths.append(str(root_path))
    if root_path.exists():
        # Verify path is within asset_dir
        try:
            root_path.resolve().relative_to(assets_root)
            logger.debug(f"[DISCOVER_ASSET] Found in root: {filename}")
            return root_path
        except ValueError:
            logger.warning(f"[DISCOVER_ASSET] Path traversal attempt: {filename}")
            raise ValueError(f"Path outside asset directory: {filename}")

    # Path 3: If filename contains subdirectory (e.g., "image/filename.png"), try as-is
    if "/" in filename:
        subdir_path = Path(asset_dir) / filename
        attempted_paths.append(str(subdir_path))
        if subdir_path.exists():
            try:
                subdir_path.resolve().relative_to(assets_root)
                logger.debug(f"[DISCOVER_ASSET] Found at subdirectory path: {filename}")
                return subdir_path
            except ValueError:
                logger.warning(f"[DISCOVER_ASSET] Path traversal attempt: {filename}")
                raise ValueError(f"Path outside asset directory: {filename}")

    # File not found - raise with attempted paths
    logger.warning(f"[DISCOVER_ASSET] File not found: {filename}")
    logger.warning(f"[DISCOVER_ASSET] Attempted paths: {', '.join(attempted_paths)}")
    raise FileNotFoundError(
        f"Asset not found: {filename}. Tried: {', '.join(attempted_paths)}"
    )


def scan_asset_directory_to_redis(asset_dir: str, save_subdirectories: bool) -> int:
    """Scan asset directory and populate Redis cache with all asset filenames (images and audio).

    Returns:
        Number of asset files found and cached
    """
    t0 = time.time() if DEBUG_TIMING else None

    logger.debug(
        f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Starting scan for asset_dir={asset_dir}"
    )

    redis = get_redis_client()
    if not redis:
        logger.debug(
            f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis not available, skipping cache"
        )
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] scan_asset_directory_to_redis: Redis not available, skipping cache"
            )
        return 0

    p = Path(asset_dir)
    if not p.exists():
        logger.debug(
            f"[MODERATOR DEBUG] scan_asset_directory_to_redis: asset_dir does not exist: {asset_dir}"
        )
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] scan_asset_directory_to_redis: asset_dir not found: {asset_dir}"
            )
        return 0

    logger.debug(
        f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Directory exists, starting file scan"
    )

    # Find all asset files matching the pattern (recursively scan subdirectories)
    asset_files = set()
    try:
        logger.debug(
            f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scanning all files with rglob('*')"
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
            f"[MODERATOR DEBUG] scan_asset_directory_to_redis: File scanning complete, found {len(asset_files)} total asset files"
        )

    except Exception as e:
        logger.error(
            f"[MODERATOR ERROR] scan_asset_directory_to_redis: Exception during asset directory scan: {e}"
        )
        if DEBUG_TIMING:
            import traceback

            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scan traceback: {traceback.format_exc()}"
            )
        return 0

    logger.debug(
        f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Preparing to populate Redis cache with {len(asset_files)} files"
    )

    # Dump asset_files to log file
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
            f"[MODERATOR] Dumped {len(asset_files)} asset files to {cache_dump_path}"
        )
    except Exception as dump_error:
        logger.error(f"[MODERATOR ERROR] Failed to dump cache to file: {dump_error}")

    # Store as a Redis set for O(1) membership checks
    try:
        if asset_files:
            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Clearing existing Redis cache"
            )
            redis.delete(REDIS_ASSETS_KEY)  # Clear existing
            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Adding {len(asset_files)} files to Redis cache"
            )
            redis.sadd(REDIS_ASSETS_KEY, *asset_files)
            # Set expiry to 1 hour
            redis.expire(REDIS_ASSETS_KEY, 3600)
            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis cache populated successfully"
            )
        else:
            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: No asset files found, skipping Redis population"
            )
    except Exception as e:
        logger.error(
            f"[MODERATOR ERROR] scan_asset_directory_to_redis: Exception during Redis cache population: {e}"
        )
        if DEBUG_TIMING:
            import traceback

            logger.debug(
                f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis traceback: {traceback.format_exc()}"
            )
        return 0

    logger.debug(
        f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scan and cache population complete"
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
        Set of asset filenames, or empty set if cache is empty or Redis unavailable
    """
    redis = get_redis_client()
    if not redis:
        return set()
    try:
        return redis.smembers(REDIS_ASSETS_KEY)
    except Exception as e:
        if DEBUG_TIMING:
            logger.info(f"[TIMING] get_cached_assets: Redis error: {e}")
        return set()


def list_images_for(uuid: str, sid: int, asset_dir: str = None) -> List[str]:
    """Return filenames matching image_{uuid}_{sid}.* from Redis cache or filesystem.

    Matches both image_{uuid}_{sid}.ext and image_{uuid}_{sid}_N.ext variants.

    Args:
        uuid: Word UUID
        sid: Definition ID
        asset_dir: Asset directory path (used for filesystem fallback)
    """
    t0 = time.time() if DEBUG_TIMING else None

    # DEBUG: Always log what we're searching for
    logger.debug(
        f"[MODERATOR DEBUG] list_images_for: uuid={uuid}, sid={sid}, asset_dir={asset_dir}"
    )

    # Try to get all images from Redis cache first
    all_images = get_cached_assets()

    # If Redis cache is empty, fall back to filesystem scan
    if not all_images:
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] list_images_for({uuid[:8]}, {sid}): Redis cache empty, falling back to filesystem"
            )

        # Need asset_dir for filesystem fallback
        if not asset_dir:
            asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
                "ASSET_DIRECTORY", "assets_hires"
            )

        logger.debug(f"[MODERATOR DEBUG] Filesystem fallback: asset_dir={asset_dir}")

        # Direct filesystem check for this specific uuid/sid
        p = Path(asset_dir)
        if not p.exists():
            logger.debug(
                f"[MODERATOR DEBUG] Asset directory does not exist: {asset_dir}"
            )
            return []

        logger.debug(
            f"[MODERATOR DEBUG] Asset directory exists, searching for image_{uuid}_{sid}.*"
        )

        files = []
        base = f"image_{uuid}_{sid}"

        # Check exact matches (search recursively in subdirectories)
        for ext in ALLOWED_EXTS:
            fname = f"{base}{ext}"
            for img_path in p.rglob(fname):
                if SAFE_IMAGE_RE.match(img_path.name):
                    rel_path = str(img_path.relative_to(p))
                    files.append(rel_path)

        # Check numbered variants (e.g., image_uuid_sid_1.png)
        prefix = f"{base}_"
        for img_path in p.rglob(f"{prefix}*"):
            if SAFE_IMAGE_RE.match(img_path.name):
                rel_path = str(img_path.relative_to(p))
                if rel_path not in files:
                    files.append(rel_path)

        logger.debug(
            f"[MODERATOR DEBUG] Filesystem scan found {len(files)} images for {uuid}_{sid}"
        )
        if files:
            logger.debug(f"[MODERATOR DEBUG] Found files: {files}")

        if DEBUG_TIMING:
            total_time = time.time() - t0
            logger.info(
                f"[TIMING] list_images_for({uuid[:8]}, {sid}): found {len(files)} images in {total_time:.4f}s (filesystem fallback)"
            )

        return sorted(files)

    # Redis cache available - use it for fast lookups
    base = f"image_{uuid}_{sid}"
    files = []

    # Check all cached paths (could be just filename or path with subdirs)
    for cached_path in all_images:
        # Extract just the filename from the path
        cached_filename = Path(cached_path).name

        # Exact matches
        for ext in ALLOWED_EXTS:
            target_fname = f"{base}{ext}"
            if cached_filename == target_fname and cached_path not in files:
                files.append(cached_path)

        # Numbered variants
        prefix = f"{base}_"
        if (
            cached_filename.startswith(prefix)
            and SAFE_IMAGE_RE.match(cached_filename)
            and cached_path not in files
        ):
            files.append(cached_path)

    if DEBUG_TIMING:
        total_time = time.time() - t0
        logger.info(
            f"[TIMING] list_images_for({uuid[:8]}, {sid}): found {len(files)} images in {total_time:.4f}s (Redis lookup)"
        )

    return sorted(files)


def collect_rows_with_images(
    asset_dir: str,
    starting_letter: str = None,
    level: str = None,
    function_label: str = None,
    min_score: int = 0,
    page: int = 1,
    limit: int = 500,
) -> Dict[str, Any]:
    """Collect definitions that have images from the database and Redis cache (or filesystem fallback).

    Args:
        asset_dir: Directory containing image assets (used for cache warming and filesystem fallback)
        starting_letter: Filter words by starting letter (case-insensitive). Use '-' for non-alphabetic.
        level: Filter by CEFR level (e.g., 'a1', 'a2', 'b1', 'b2', 'c1', 'c2')
        function_label: Filter by function label (e.g., noun, verb, adjective, adverb)
        min_score: Minimum image score to include (default: 0)
        page: Page number for pagination (1-based)
        limit: Number of items per page

    Returns:
        Dict with 'rows': list of rows, 'total_count': total number of rows, 'total_pages': total pages
    """
    overall_start = time.time() if DEBUG_TIMING else None

    logger.debug(
        f"[MODERATOR DEBUG] collect_rows_with_images: asset_dir={asset_dir}, starting_letter={starting_letter}, level={level}, function_label={function_label}, min_score={min_score}"
    )

    # OPTIMIZATION: When min_score > 0, we're filtering by moderation_results.image_score
    # so we know images exist in the database. Skip Redis cache and filesystem scans.
    # The client will attempt to fetch images directly via /asset/ endpoint.
    skip_image_lookup = min_score > 0

    if skip_image_lookup:
        logger.info(
            f"[MODERATOR] min_score={min_score} > 0, skipping Redis cache and filesystem scans"
        )
        using_redis = False
    else:
        # Try to ensure Redis cache is populated (if Redis is available)
        redis = get_redis_client()
        cache_size = 0
        using_redis = False

        if redis:
            try:
                cache_size = redis.scard(REDIS_ASSETS_KEY)
            except Exception:
                cache_size = 0

            if cache_size == 0:
                if DEBUG_TIMING:
                    logger.info(
                        f"[TIMING] Redis cache empty, scanning asset directory..."
                    )
                scan_asset_directory_to_redis(asset_dir, True)
                try:
                    cache_size = redis.scard(REDIS_ASSETS_KEY)
                    using_redis = cache_size > 0
                except Exception:
                    cache_size = 0
                if DEBUG_TIMING:
                    logger.info(f"[TIMING] Cache populated with {cache_size} assets")
            else:
                using_redis = True
                if DEBUG_TIMING:
                    logger.info(f"[TIMING] Using Redis cache ({cache_size} files)")
        else:
            if DEBUG_TIMING:
                logger.info(
                    f"[TIMING] Redis not available, will use filesystem fallback for each definition"
                )
            using_redis = False

    # Import the unified Dictionary factory at runtime to avoid import-time side-effects
    from libs.dictionary import Dictionary
    from libs.sqlite_dictionary import Flags

    db = Dictionary
    rows: List[Dict] = []
    total_count = 0
    total_pages = 0
    paginated_rows = []
    try:
        # Calculate offset for database-level pagination
        offset = (page - 1) * limit

        # Get total count for pagination info (without limit/offset)
        count_query_start = time.time() if DEBUG_TIMING else None
        total_count = db.count_definitions_with_words(
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_score=min_score,
        )
        count_query_time = time.time() - count_query_start if DEBUG_TIMING else 0

        # Get paginated results from database
        query_start = time.time() if DEBUG_TIMING else None
        results = db.get_all_definitions_with_words(
            limit=limit,
            offset=offset,
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_score=min_score,
        )
        query_time = time.time() - query_start if DEBUG_TIMING else 0
        logger.debug(f"[MODERATOR DEBUG] SQL query returned {len(results)} definitions")
        if results and len(results) > 0:
            logger.debug(
                f"[MODERATOR DEBUG] First result: word={results[0]['word']}, uuid={results[0]['uuid']}, def_id={results[0]['def_id']}"
            )
        if DEBUG_TIMING:
            logger.info(
                f"[TIMING] Count query returned {total_count} total definitions in {count_query_time:.4f}s"
            )
            logger.info(
                f"[TIMING] Paginated query returned {len(results)} definitions in {query_time:.4f}s"
            )

        total_pages = (total_count + limit - 1) // limit  # Ceiling division
        lookup_start = time.time() if DEBUG_TIMING else None
        lookup_count = 0
        image_found_count = 0

        # Collect all uuid/sid combinations that have images for batch moderation lookup
        moderation_queries = []

        for r in results:
            lookup_count += 1

            # Skip image lookup when min_score > 0 (client will fetch)
            if skip_image_lookup:
                # Return empty images list - client will attempt to fetch
                # based on UUID/def_id naming convention
                images = []
                image_found_count += 1  # Count as found since DB guarantees existence
            else:
                # Pass asset_dir for filesystem fallback
                images = list_images_for(r["uuid"], r["def_id"], asset_dir)
                if images:
                    image_found_count += 1

            if images or skip_image_lookup:
                flags = Flags.from_int(r["flags"])

                # Parse images to collect moderation query params
                for img_filename in images:
                    # Extract uuid, sid, variant from filename like "image_uuid_sid_variant.ext"
                    base_name = Path(img_filename).name
                    match = re.match(
                        r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$",
                        base_name,
                    )
                    if match:
                        img_uuid, img_sid, img_variant = match.groups()
                        moderation_queries.append(
                            (img_uuid, int(img_sid), int(img_variant))
                        )

                rows.append(
                    {
                        "uuid": r["uuid"],
                        "id": r["def_id"],
                        "word": r["word"],
                        "functional_label": r["functional_label"],
                        "flags": {
                            "offensive": flags.offensive,
                            "british": flags.british,
                            "us": flags.us,
                            "old_fashioned": flags.old_fashioned,
                            "informal": flags.informal,
                        },
                        "definition": r["definition"],
                        "images": images,
                        "moderation_results": {},  # Will be populated below
                    }
                )

        # Batch fetch moderation results (when min_score > 0, we need to fetch all variants)
        if skip_image_lookup:
            # When skipping image lookup, query moderation_results for all variants of each definition
            moderation_queries = []
            for row in rows:
                # Query for both variant 0 and 1 for each definition
                for variant in [0, 1]:
                    moderation_queries.append((row["uuid"], row["id"], variant))

        if moderation_queries:
            moderation_results = {}
            try:
                # Build query for all moderation results at once
                placeholders = ",".join(["(%s,%s,%s)"] * len(moderation_queries))
                query_params = []
                for uuid_val, sid_val, variant_val in moderation_queries:
                    query_params.extend([uuid_val, sid_val, variant_val])

                mod_rows = db.execute_fetchall(
                    f"""SELECT word_uuid, sid, variant, represents_word_def, has_multiple_objects, 
                               is_offensive, looks_like_aircraft_carrier, looks_like_british_flag, shows_city_street, image_score, analyzed_at
                        FROM moderation_results 
                        WHERE (word_uuid, sid, variant) IN ({placeholders})""",
                    query_params,
                )

                # Organize by (uuid, sid, variant) key
                for mod_row in mod_rows:
                    key = (mod_row["word_uuid"], mod_row["sid"], mod_row["variant"])
                    moderation_results[key] = {
                        "represents_word_def": mod_row["represents_word_def"],
                        "has_multiple_objects": mod_row["has_multiple_objects"],
                        "is_offensive": mod_row["is_offensive"],
                        "looks_like_aircraft_carrier": mod_row[
                            "looks_like_aircraft_carrier"
                        ],
                        "looks_like_british_flag": mod_row["looks_like_british_flag"],
                        "shows_city_street": mod_row["shows_city_street"],
                        "image_score": mod_row["image_score"],
                        "analyzed_at": (
                            mod_row["analyzed_at"].isoformat()
                            if mod_row["analyzed_at"]
                            else None
                        ),
                    }
            except Exception as e:
                logger.debug(
                    f"[MODERATOR DEBUG] Error fetching moderation results: {e}"
                )
                moderation_results = {}

            # Assign moderation results to each row's images
            for row in rows:
                row_moderation = {}
                if skip_image_lookup:
                    # When skipping image lookup, populate moderation results by variant
                    # Client will construct filenames as: image_{uuid}_{def_id}_{variant}.{ext}
                    for variant in [0, 1]:
                        key = (row["uuid"], row["id"], variant)
                        if key in moderation_results:
                            # Store with predictable filename pattern for client
                            img_filename = (
                                f"image_{row['uuid']}_{row['id']}_{variant}.png"
                            )
                            row_moderation[img_filename] = moderation_results[key]
                else:
                    for img_filename in row["images"]:
                        base_name = Path(img_filename).name
                        match = re.match(
                            r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$",
                            base_name,
                        )
                        if match:
                            img_uuid, img_sid, img_variant = match.groups()
                            key = (img_uuid, int(img_sid), int(img_variant))
                            row_moderation[img_filename] = moderation_results.get(
                                key, {}
                            )
                row["moderation_results"] = row_moderation

        if DEBUG_TIMING:
            lookup_time = time.time() - lookup_start
            total_time = time.time() - overall_start
            mode = "Redis" if using_redis else "filesystem"
            logger.info(
                f"[TIMING] Image lookups: {lookup_count} definitions checked, {image_found_count} with images, took {lookup_time:.4f}s ({mode})"
            )
            logger.info(
                f"[TIMING] Total collect_rows_with_images: {total_time:.4f}s (count_query={count_query_time:.4f}s, query={query_time:.4f}s, lookups={lookup_time:.4f}s)"
            )
            logger.info(
                f"[TIMING] Breakdown: Count={count_query_time/total_time*100:.1f}%, Query={query_time/total_time*100:.1f}%, Lookups={lookup_time/total_time*100:.1f}%"
            )

        # No need for Python-side pagination - results are already paginated from database
        paginated_rows = rows
    finally:
        try:
            db.close()
        except Exception:
            pass
    return {
        "rows": paginated_rows,
        "total_count": total_count,
        "total_pages": total_pages,
        "current_page": page,
    }


@moderator_bp.route("/")
def index():
    # Just render the template without data - AJAX will load it
    return render_template("moderator.html")


@moderator_bp.route("/migration")
def migration():
    """Migration tools page for file reorganization."""
    return render_template("migration.html")


@moderator_bp.route("/api/task_result/<task_id>")
def get_task_result(task_id):
    """Get the result of an async task."""
    try:
        from scripts.celery_tasks import app as celery_app

        result = celery_app.AsyncResult(task_id)
        logger.info(f"[MODERATOR] Task {task_id} state: {result.state}")
        if result.state == "PENDING":
            return jsonify({"status": "pending"})
        elif result.state in ["PROGRESS", "STARTED"]:
            return jsonify({"status": "progress", "info": result.info})
        elif result.state == "SUCCESS":
            return jsonify({"status": "success", "result": result.result})
        else:
            return jsonify({"status": "error", "error": str(result.info)}), 500
    except Exception as e:
        logger.error(f"[MODERATOR ERROR] Exception in get_task_result: {e}")
        return jsonify({"status": "error", "error": str(e)}), 500


@moderator_bp.route("/api/definitions")
def get_definitions():
    """API endpoint to get definitions with images via AJAX.
    Query params:
        letter: Filter by starting letter (a-z or '-' for non-alphabetic)
        level: Filter by CEFR level (a1, a2, b1, b2, c1, c2)
        function_label: Filter by function label (e.g., noun, verb, adverb, adjective)
        min_score: Minimum image score to include (default: 0)
        page: Page number for pagination (default: 1)
    """
    from flask import request
    from scripts.celery_tasks import collect_definitions_with_images_task

    request_start = time.time() if DEBUG_TIMING else None
    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
        "ASSET_DIRECTORY", "assets_hires"
    )
    starting_letter = request.args.get("letter", None)
    level = request.args.get("level", None)
    function_label = request.args.get("function_label", None)
    min_score_str = request.args.get("min_score", "0")
    page_str = request.args.get("page", "1")
    try:
        min_score = int(min_score_str)
        page = int(page_str)
        if page < 1:
            page = 1
    except ValueError:
        min_score = 0
        page = 1

    logger.info(
        f"[MODERATOR] API request: letter={starting_letter}, level={level}, function_label={function_label}, min_score={min_score}, page={page}"
    )

    if DEBUG_TIMING:
        logger.info(
            f"\n[TIMING] ========== API REQUEST: /api/definitions?letter={starting_letter}&level={level}&function_label={function_label}&min_score={min_score}&page={page} =========="
        )

    try:
        # OPTIMIZATION: When min_score > 0, skip Celery task and call directly
        # This is fast because we're querying PostgreSQL with indexed image_score
        # and skipping Redis/filesystem scans
        if min_score > 0:
            logger.info(
                f"[MODERATOR] min_score={min_score} > 0, calling collect_rows_with_images directly (no Celery task)"
            )
            result = collect_rows_with_images(
                asset_dir, starting_letter, level, function_label, min_score, page, 500
            )
            if DEBUG_TIMING:
                total_time = time.time() - request_start
                logger.info(f"[TIMING] Direct call completed in {total_time:.4f}s")
                logger.info(f"[TIMING] ========== END REQUEST ==========\n")
            # Return result directly wrapped in success response
            return jsonify({"status": "success", "result": result})

        # Normal path: queue the collection task asynchronously for min_score == 0
        task = collect_definitions_with_images_task.delay(
            asset_dir, starting_letter, level, function_label, min_score, page, 500
        )
        if DEBUG_TIMING:
            total_time = time.time() - request_start
            logger.info(f"[TIMING] Task queued in {total_time:.4f}s, task_id={task.id}")
            logger.info(f"[TIMING] ========== END REQUEST ==========\n")
        return jsonify({"task_id": task.id})
    except Exception as e:
        logger.error(f"[MODERATOR ERROR] Exception in get_definitions: {e}")
        import traceback

        logger.error(f"[MODERATOR ERROR] Traceback: {traceback.format_exc()}")
        return jsonify({"error": str(e)}), 500


@moderator_bp.route("/api/refresh-cache", methods=["POST"])
def refresh_cache():
    """Manually refresh the Redis cache by rescanning the asset directory."""
    try:
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
            "ASSET_DIRECTORY", "assets_hires"
        )
        count = scan_asset_directory_to_redis(asset_dir)
        return jsonify({"ok": True, "assets_cached": count})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/delete-conceptual-images", methods=["POST"])
def delete_conceptual_images_endpoint():
    """Trigger async deletion of conceptual images (non-noun/verb)."""
    try:
        # Import Celery task
        from scripts.celery_tasks import delete_conceptual_images

        # Get paths from config/env
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
            "ASSET_DIRECTORY", "assets_hires"
        )

        # Queue the task
        task = delete_conceptual_images.delay(asset_dir)

        return jsonify(
            {"ok": True, "task_id": task.id, "message": "Deletion task queued"}
        )
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/relocate-files", methods=["POST"])
def relocate_files_endpoint():
    """Trigger async file relocation task."""
    try:
        # Import Celery task
        from scripts.celery_tasks import relocate_files as relocate_files_task

        # Get asset directory from config/env
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
            "ASSET_DIRECTORY", "assets_hires"
        )

        # Queue the task
        task = relocate_files_task.delay(asset_dir)

        return jsonify(
            {"ok": True, "task_id": task.id, "message": "File relocation task queued"}
        )
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/clean-packages", methods=["POST"])
def clean_packages_endpoint():
    """Trigger async package cleanup task."""
    try:
        # Import Celery task
        from scripts.celery_tasks import clean_packages

        # Get directories from config/env
        asset_dir = os.getenv("STORAGE_DIRECTORY", "asset_library")
        package_dir = os.path.join(asset_dir, "packages")

        # Queue the task
        task = clean_packages.delay(asset_dir, package_dir)

        return jsonify(
            {"ok": True, "task_id": task.id, "message": "Package cleanup task queued"}
        )
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/automod/start", methods=["POST"])
def automod_start_endpoint():
    """Trigger automated image moderation task."""
    try:
        from flask import request
        from scripts.automod import moderate_all_images

        # Get max_images from request body
        data = request.get_json() or {}
        max_images = int(data.get("max_images", 0))

        logger.info(f"[moderator] Starting automoderator with max_images={max_images}")

        # Queue the task
        task = moderate_all_images.delay(max_images)

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "message": f"Automoderator started with max_images={max_images}",
            }
        )
    except Exception as e:
        logger.error(f"[moderator] Error starting automoderator: {e}")
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/automod/reset", methods=["POST"])
def automod_reset_endpoint():
    """Reset all automoderation results by deleting all rows from moderation_results table."""
    try:
        from libs.pg_dictionary import PostgresDictionary

        db = PostgresDictionary()
        deleted_count = db.delete_all_moderation_results()

        logger.info(
            f"[moderator] Reset automoderation: deleted {deleted_count} moderation results"
        )

        return jsonify(
            {
                "ok": True,
                "deleted_count": deleted_count,
                "message": f"Deleted {deleted_count} moderation results",
            }
        )
    except Exception as e:
        logger.error(f"[moderator] Error resetting automoderation: {e}")
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/automod/audio/start", methods=["POST"])
def automod_audio_start_endpoint():
    """Start audio automoderator with NeMo Canary ASR."""
    try:
        from automod import moderate_all_audio

        # Get options from request body
        data = request.get_json() or {}
        max_audio = data.get("max_audio", 0)
        include_word = data.get("include_word", True)
        include_shortdef = data.get("include_shortdef", True)
        include_story = data.get("include_story", False)

        logger.info(
            f"[moderator] Starting audio automoderator: max_audio={max_audio}, "
            f"include_word={include_word}, include_shortdef={include_shortdef}, include_story={include_story}"
        )

        # Spawn the moderate_all_audio task
        task = moderate_all_audio.delay(
            max_audio=max_audio,
            include_word=include_word,
            include_shortdef=include_shortdef,
            include_story=include_story,
        )

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "message": f"Audio automoderator started with max_audio={max_audio}",
            }
        )
    except Exception as e:
        logger.error(f"[moderator] Error starting audio automoderator: {e}")
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route(
    "/asset/<path:filename>", methods=["GET"]
)  # serve images from ASSET_DIRECTORY
def serve_asset(filename: str):
    # Extract just the filename from the path for validation
    base_filename = Path(filename).name

    # Prevent directory traversal and enforce naming/extension on the actual filename
    if not SAFE_IMAGE_RE.match(base_filename):
        abort(400, description="Invalid filename")

    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
        "ASSET_DIRECTORY", "assets_hires"
    )

    try:
        asset_path = discover_asset_path(filename, asset_dir)
        # Serve the file from its parent directory
        return send_from_directory(asset_path.parent, asset_path.name)
    except FileNotFoundError as e:
        abort(404, description=str(e))
    except ValueError as e:
        abort(400, description=str(e))


@moderator_bp.route("/asset/<path:filename>", methods=["DELETE"])  # delete an image
def delete_asset(filename: str):
    """Delete an image asset and optionally queue rename task for variant 1->0."""
    logger.debug(f"[DELETE_ASSET] Starting deletion for: {filename}")

    # Extract just the filename from the path for validation (handle subdirectories)
    base_filename = Path(filename).name
    logger.debug(f"[DELETE_ASSET] Base filename: {base_filename}")

    # Validate the actual filename strictly
    if not SAFE_IMAGE_RE.match(base_filename):
        logger.debug(f"[DELETE_ASSET] Invalid filename pattern: {base_filename}")
        return jsonify({"ok": False, "error": "invalid filename"}), 400

    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv(
        "ASSET_DIRECTORY", "assets_hires"
    )
    logger.debug(f"[DELETE_ASSET] Asset directory: {asset_dir}")

    # Use discover_asset_path to find the file
    try:
        target = discover_asset_path(filename, asset_dir)
        logger.debug(f"[DELETE_ASSET] Target path: {target}")
    except FileNotFoundError as e:
        logger.debug(f"[DELETE_ASSET] File not found: {e}")
        return jsonify({"ok": False, "missing": True}), 404
    except ValueError as e:
        logger.debug(f"[DELETE_ASSET] Path validation failed: {e}")
        return jsonify({"ok": False, "error": "unsafe path"}), 400

    try:
        # Parse filename to extract moderation_results info
        # Pattern: image_{uuid}_{def_id}_{variant}.{ext}
        image_match = re.match(
            r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$", base_filename
        )

        if image_match:
            word_uuid = image_match.group(1)
            sid = int(image_match.group(2))
            variant = int(image_match.group(3))
            logger.debug(
                f"[DELETE_ASSET] Parsed image: uuid={word_uuid}, sid={sid}, variant={variant}"
            )

            # Delete from moderation_results table
            try:
                from libs.pg_dictionary import PostgresDictionary

                db = PostgresDictionary()
                db.delete_moderation_result(word_uuid, sid, variant)
                logger.debug(f"[DELETE_ASSET] Deleted moderation result from database")
            except Exception as e:
                logger.error(f"[DELETE_ASSET] Failed to delete moderation result: {e}")
                # Continue with file deletion even if database deletion fails
        else:
            logger.debug(
                f"[DELETE_ASSET] Could not parse image filename for moderation_results deletion"
            )

        # Check if this is a variant 0 image (for rename logic)
        variant_0_match = re.match(
            r"^image_([0-9a-fA-F\-]+)_(\d+)_0\.(?:png|jpg|heic)$", base_filename
        )

        if variant_0_match:
            logger.debug(
                f"[DELETE_ASSET] Detected variant 0 image: uuid={variant_0_match.group(1)}, def_id={variant_0_match.group(2)}"
            )
        else:
            logger.debug(f"[DELETE_ASSET] Not a variant 0 image (or different pattern)")

        # Remove from Redis cache FIRST (assume cache is correct)
        redis = get_redis_client()
        if redis:
            try:
                removed_from_cache = redis.srem(REDIS_ASSETS_KEY, filename)
                logger.debug(
                    f"[DELETE_ASSET] Removed from Redis cache: {removed_from_cache > 0}"
                )
            except Exception as e:
                logger.debug(f"[DELETE_ASSET] Redis error during cache removal: {e}")
        else:
            logger.debug(f"[DELETE_ASSET] Redis not available, skipping cache removal")

        # Then delete the file
        logger.debug(f"[DELETE_ASSET] Deleting file: {target}")
        target.unlink()
        logger.debug(f"[DELETE_ASSET] File deleted successfully")

        # If variant 0 was deleted, queue task to rename variant 1 to variant 0 after 30 seconds
        if variant_0_match:
            uuid = variant_0_match.group(1)
            def_id = int(variant_0_match.group(2))

            logger.debug(
                f"[DELETE_ASSET] Queueing rename task for uuid={uuid}, def_id={def_id}"
            )

            try:
                from scripts.celery_tasks import rename_image_variant

                # Queue task with 30 second countdown
                task = rename_image_variant.apply_async(
                    args=(asset_dir, uuid, def_id), countdown=30
                )
                logger.debug(
                    f"[DELETE_ASSET] Rename task queued successfully: task_id={task.id}, countdown=30s"
                )
                logger.debug(
                    f"[DELETE_ASSET] Task args: asset_dir={asset_dir}, uuid={uuid}, def_id={def_id}"
                )
            except Exception as e:
                # Fail silently - don't block the delete operation
                logger.error(f"[DELETE_ASSET] ERROR: Failed to queue rename task: {e}")
                import traceback

                logger.error(f"[DELETE_ASSET] Traceback: {traceback.format_exc()}")

        logger.debug(f"[DELETE_ASSET] Deletion completed successfully")
        return jsonify({"ok": True})
    except Exception as e:
        logger.error(f"[DELETE_ASSET] ERROR during deletion: {e}")
        import traceback

        logger.error(f"[DELETE_ASSET] Traceback: {traceback.format_exc()}")
        return jsonify({"ok": False, "error": str(e)}), 500


if __name__ == "__main__":
    # Allow running this module standalone for development
    temp_app = Flask(__name__)
    temp_app.register_blueprint(moderator_bp, url_prefix="/moderator")
    asset_dir = os.getenv("ASSET_DIRECTORY", "assets_hires")
    Path(asset_dir).mkdir(parents=True, exist_ok=True)
    temp_app.run(
        host="0.0.0.0",
        port=int(os.getenv("PORT", "5001")),
        debug=os.getenv("FLASK_DEBUG", "0") in ("1", "true", "True"),
    )
