import os
import re
import time
import json
from pathlib import Path
from typing import List, Dict, Set

from dotenv import load_dotenv
from flask import Blueprint, Flask, jsonify, url_for, send_from_directory, render_template, abort, current_app

load_dotenv()

import logging
import datetime

# Logging setup
storage_dir = os.getenv("STORAGE_DIRECTORY", "asset_library")
log_dir = os.path.join(storage_dir, "logs")
os.makedirs(log_dir, exist_ok=True)
date_str = datetime.date.today().strftime("%Y%m%d")
log_file = os.path.join(log_dir, f"{date_str}.log")
logger = logging.getLogger(__name__)
handler = logging.FileHandler(log_file)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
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
            
            # Try to use CELERY_BROKER_URL if available (from Kubernetes/Docker env)
            broker_url = os.getenv("CELERY_BROKER_URL")
            if broker_url and broker_url.startswith("redis://"):
                # Parse redis://host:port/db format
                redis_client = redis_module.from_url(broker_url, decode_responses=True)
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
                        port_match = re.search(r':(\d+)$', redis_port)
                        if port_match:
                            redis_port = port_match.group(1)
                        else:
                            redis_port = "6379"  # Default fallback
                    
                    port_int = int(redis_port)
                    db_int = int(redis_db)
                except (ValueError, TypeError):
                    logger.info(f"[MODERATOR] Invalid Redis port/db values: port={redis_port}, db={redis_db}, using defaults")
                    port_int = 6379
                    db_int = 0
                
                redis_client = redis_module.Redis(
                    host=redis_host,
                    port=port_int,
                    db=db_int,
                    decode_responses=True
                )
            
            # Test connection
            redis_client.ping()
            logger.info("[MODERATOR] Redis connection established")
        except Exception as e:
            # Log once, then use filesystem fallback silently
            logger.info(f"[MODERATOR] Redis not available, using filesystem fallback for image lookups")
            if DEBUG_TIMING:
                logger.debug(f"[MODERATOR DEBUG] Redis error details: {e}")
            redis_client = None
    
    return redis_client

# Redis key for the image cache
REDIS_IMAGES_KEY = "moderator:images:all"

# Allowed image extensions and safe filename pattern
ALLOWED_EXTS = {".png", ".jpg", ".heic"}
SAFE_IMAGE_RE = re.compile(r"^image_[0-9a-fA-F\-]+_\d+(?:_\d+)?\.(?:png|jpg|heic)$")

# Blueprint used by the main Flask app
moderator_bp = Blueprint("moderator", __name__, template_folder="templates")


def scan_asset_directory_to_redis(asset_dir: str) -> int:
    """Scan asset directory and populate Redis cache with all image filenames.
    
    Returns:
        Number of image files found and cached
    """
    t0 = time.time() if DEBUG_TIMING else None
    
    logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Starting scan for asset_dir={asset_dir}")
    
    redis = get_redis_client()
    if not redis:
        logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis not available, skipping cache")
        if DEBUG_TIMING:
            logger.info(f"[TIMING] scan_asset_directory_to_redis: Redis not available, skipping cache")
        return 0
    
    p = Path(asset_dir)
    if not p.exists():
        logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: asset_dir does not exist: {asset_dir}")
        if DEBUG_TIMING:
            logger.info(f"[TIMING] scan_asset_directory_to_redis: asset_dir not found: {asset_dir}")
        return 0
    
    logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Directory exists, starting file scan")
    
    # Find all image files matching the pattern (recursively scan subdirectories)
    image_files = set()
    try:
        logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scanning all files with rglob('*')")
        for img_path in p.rglob("*"):
            if SAFE_IMAGE_RE.match(img_path.name):
                # Store relative path from asset_dir to support subdirectories
                rel_path = str(img_path.relative_to(p))
                image_files.add(rel_path)
        
        logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: File scanning complete, found {len(image_files)} total image files")
        
    except Exception as e:
        logger.error(f"[MODERATOR ERROR] scan_asset_directory_to_redis: Exception during asset directory scan: {e}")
        if DEBUG_TIMING:
            import traceback
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scan traceback: {traceback.format_exc()}")
        return 0
    
    logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Preparing to populate Redis cache with {len(image_files)} files")
    
    # Store as a Redis set for O(1) membership checks
    try:
        if image_files:
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Clearing existing Redis cache")
            redis.delete(REDIS_IMAGES_KEY)  # Clear existing
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Adding {len(image_files)} files to Redis cache")
            redis.sadd(REDIS_IMAGES_KEY, *image_files)
            # Set expiry to 1 hour
            redis.expire(REDIS_IMAGES_KEY, 3600)
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis cache populated successfully")
        else:
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: No image files found, skipping Redis population")
    except Exception as e:
        logger.error(f"[MODERATOR ERROR] scan_asset_directory_to_redis: Exception during Redis cache population: {e}")
        if DEBUG_TIMING:
            import traceback
            logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Redis traceback: {traceback.format_exc()}")
        return 0
    
    logger.debug(f"[MODERATOR DEBUG] scan_asset_directory_to_redis: Scan and cache population complete")
    
    if DEBUG_TIMING:
        scan_time = time.time() - t0
        logger.info(f"[TIMING] scan_asset_directory_to_redis: found {len(image_files)} images in {scan_time:.4f}s")
    
    return len(image_files)


def get_cached_images() -> Set[str]:
    """Get all image filenames from Redis cache.
    
    Returns:
        Set of image filenames, or empty set if cache is empty or Redis unavailable
    """
    redis = get_redis_client()
    if not redis:
        return set()
    try:
        return redis.smembers(REDIS_IMAGES_KEY)
    except Exception as e:
        if DEBUG_TIMING:
            logger.info(f"[TIMING] get_cached_images: Redis error: {e}")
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
    logger.debug(f"[MODERATOR DEBUG] list_images_for: uuid={uuid}, sid={sid}, asset_dir={asset_dir}")
    
    # Try to get all images from Redis cache first
    all_images = get_cached_images()
    
    # If Redis cache is empty, fall back to filesystem scan
    if not all_images:
        if DEBUG_TIMING:
            logger.info(f"[TIMING] list_images_for({uuid[:8]}, {sid}): Redis cache empty, falling back to filesystem")
        
        # Need asset_dir for filesystem fallback
        if not asset_dir:
            asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
        
        logger.debug(f"[MODERATOR DEBUG] Filesystem fallback: asset_dir={asset_dir}")
        
        # Direct filesystem check for this specific uuid/sid
        p = Path(asset_dir)
        if not p.exists():
            logger.debug(f"[MODERATOR DEBUG] Asset directory does not exist: {asset_dir}")
            return []
        
        logger.debug(f"[MODERATOR DEBUG] Asset directory exists, searching for image_{uuid}_{sid}.*")
        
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
        
        logger.debug(f"[MODERATOR DEBUG] Filesystem scan found {len(files)} images for {uuid}_{sid}")
        if files:
            logger.debug(f"[MODERATOR DEBUG] Found files: {files}")
        
        if DEBUG_TIMING:
            total_time = time.time() - t0
            logger.info(f"[TIMING] list_images_for({uuid[:8]}, {sid}): found {len(files)} images in {total_time:.4f}s (filesystem fallback)")
        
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
        if cached_filename.startswith(prefix) and SAFE_IMAGE_RE.match(cached_filename) and cached_path not in files:
            files.append(cached_path)
    
    if DEBUG_TIMING:
        total_time = time.time() - t0
        logger.info(f"[TIMING] list_images_for({uuid[:8]}, {sid}): found {len(files)} images in {total_time:.4f}s (Redis lookup)")
    
    return sorted(files)


def collect_rows_with_images(asset_dir: str, starting_letter: str = None, level: str = None, function_label: str = None, min_score: int = 5) -> List[Dict]:
    """Collect definitions that have images from the database and Redis cache (or filesystem fallback).
    
    Args:
        asset_dir: Directory containing image assets (used for cache warming and filesystem fallback)
        starting_letter: Filter words by starting letter (case-insensitive). Use '-' for non-alphabetic.
        level: Filter by CEFR level (e.g., 'a1', 'a2', 'b1', 'b2', 'c1', 'c2')
        function_label: Filter by function label (e.g., noun, verb, adjective, adverb)
        min_score: Minimum image score to include (default: 5)
    """
    overall_start = time.time() if DEBUG_TIMING else None
    
    logger.debug(f"[MODERATOR DEBUG] collect_rows_with_images: asset_dir={asset_dir}, starting_letter={starting_letter}, level={level}, function_label={function_label}, min_score={min_score}")
    
    # Try to ensure Redis cache is populated (if Redis is available)
    redis = get_redis_client()
    cache_size = 0
    using_redis = False
    
    if redis:
        try:
            cache_size = redis.scard(REDIS_IMAGES_KEY)
        except Exception:
            cache_size = 0
            
        if cache_size == 0:
            if DEBUG_TIMING:
                logger.info(f"[TIMING] Redis cache empty, scanning asset directory...")
            scan_asset_directory_to_redis(asset_dir)
            try:
                cache_size = redis.scard(REDIS_IMAGES_KEY)
                using_redis = cache_size > 0
            except Exception:
                cache_size = 0
            if DEBUG_TIMING:
                logger.info(f"[TIMING] Cache populated with {cache_size} images")
        else:
            using_redis = True
            if DEBUG_TIMING:
                logger.info(f"[TIMING] Using Redis cache ({cache_size} files)")
    else:
        if DEBUG_TIMING:
            logger.info(f"[TIMING] Redis not available, will use filesystem fallback for each definition")
        using_redis = False
    
    # Import the unified Dictionary factory at runtime to avoid import-time side-effects
    from libs.dictionary import Dictionary
    from libs.sqlite_dictionary import Flags

    db = Dictionary
    rows: List[Dict] = []
    try:
        # Pass function_label and level to DB query if provided
        query_start = time.time() if DEBUG_TIMING else None
        results = db.get_all_definitions_with_words(starting_letter=starting_letter, level=level, function_label=function_label)
        query_time = time.time() - query_start if DEBUG_TIMING else 0
        logger.debug(f"[MODERATOR DEBUG] SQL query returned {len(results)} definitions")
        if results and len(results) > 0:
            logger.debug(f"[MODERATOR DEBUG] First result: word={results[0]['word']}, uuid={results[0]['uuid']}, def_id={results[0]['def_id']}")
        if DEBUG_TIMING:
            logger.info(f"[TIMING] SQL query returned {len(results)} definitions in {query_time:.4f}s")
        lookup_start = time.time() if DEBUG_TIMING else None
        lookup_count = 0
        image_found_count = 0
        
        # Collect all uuid/sid combinations that have images for batch moderation lookup
        moderation_queries = []
        
        for r in results:
            lookup_count += 1
            # Pass asset_dir for filesystem fallback
            images = list_images_for(r['uuid'], r['def_id'], asset_dir)
            if images:
                image_found_count += 1
                flags = Flags.from_int(r['flags'])
                
                # Parse images to collect moderation query params
                for img_filename in images:
                    # Extract uuid, sid, variant from filename like "image_uuid_sid_variant.ext"
                    base_name = Path(img_filename).name
                    match = re.match(r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$", base_name)
                    if match:
                        img_uuid, img_sid, img_variant = match.groups()
                        moderation_queries.append((img_uuid, int(img_sid), int(img_variant)))
                
                rows.append(
                    {
                        "uuid": r['uuid'],
                        "id": r['def_id'],
                        "word": r['word'],
                        "functional_label": r['functional_label'],
                        "flags": {
                            "offensive": flags.offensive,
                            "british": flags.british,
                            "us": flags.us,
                            "old_fashioned": flags.old_fashioned,
                            "informal": flags.informal,
                        },
                        "definition": r['definition'],
                        "images": images,
                        "moderation_results": {}  # Will be populated below
                    }
                )
        
        # Batch fetch moderation results
        if moderation_queries:
            moderation_results = {}
            try:
                # Build query for all moderation results at once
                placeholders = ','.join(['(%s,%s,%s)'] * len(moderation_queries))
                query_params = []
                for uuid_val, sid_val, variant_val in moderation_queries:
                    query_params.extend([uuid_val, sid_val, variant_val])
                
                mod_rows = db.execute_fetchall(
                    f"""SELECT word_uuid, sid, variant, represents_word_def, has_multiple_objects, 
                               is_offensive, looks_like_aircraft_carrier, looks_like_british_flag, image_score, analyzed_at
                        FROM moderation_results 
                        WHERE (word_uuid, sid, variant) IN ({placeholders})""",
                    query_params
                )
                
                # Organize by (uuid, sid, variant) key
                for mod_row in mod_rows:
                    key = (mod_row['word_uuid'], mod_row['sid'], mod_row['variant'])
                    moderation_results[key] = {
                        'represents_word_def': mod_row['represents_word_def'],
                        'has_multiple_objects': mod_row['has_multiple_objects'],
                        'is_offensive': mod_row['is_offensive'],
                        'looks_like_aircraft_carrier': mod_row['looks_like_aircraft_carrier'],
                        'looks_like_british_flag': mod_row['looks_like_british_flag'],
                        'image_score': mod_row['image_score'],
                        'analyzed_at': mod_row['analyzed_at'].isoformat() if mod_row['analyzed_at'] else None
                    }
            except Exception as e:
                logger.debug(f"[MODERATOR DEBUG] Error fetching moderation results: {e}")
                moderation_results = {}
            
            # Assign moderation results to each row's images
            for row in rows:
                row_moderation = {}
                for img_filename in row['images']:
                    base_name = Path(img_filename).name
                    match = re.match(r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$", base_name)
                    if match:
                        img_uuid, img_sid, img_variant = match.groups()
                        key = (img_uuid, int(img_sid), int(img_variant))
                        row_moderation[img_filename] = moderation_results.get(key, {})
                row['moderation_results'] = row_moderation
            
            # Filter images by min_score and remove rows with no qualifying images
            filtered_rows = []
            for row in rows:
                filtered_images = []
                for img_filename in row['images']:
                    mod_result = row['moderation_results'].get(img_filename, {})
                    image_score = mod_result.get('image_score')
                    if image_score is not None and image_score >= min_score:
                        filtered_images.append(img_filename)
                if filtered_images:
                    row['images'] = filtered_images
                    # Also filter moderation_results to only include filtered images
                    row['moderation_results'] = {img: row['moderation_results'][img] for img in filtered_images}
                    filtered_rows.append(row)
            rows = filtered_rows
        
        if DEBUG_TIMING:
            lookup_time = time.time() - lookup_start
            total_time = time.time() - overall_start
            mode = "Redis" if using_redis else "filesystem"
            logger.info(f"[TIMING] Image lookups: {lookup_count} definitions checked, {image_found_count} with images, took {lookup_time:.4f}s ({mode})")
            logger.info(f"[TIMING] Total collect_rows_with_images: {total_time:.4f}s (query={query_time:.4f}s, lookups={lookup_time:.4f}s)")
            logger.info(f"[TIMING] Breakdown: SQL={query_time/total_time*100:.1f}%, Lookups={lookup_time/total_time*100:.1f}%")
    finally:
        try:
            db.close()
        except Exception:
            pass
    return rows


@moderator_bp.route("/")
def index():
    # Just render the template without data - AJAX will load it
    return render_template("moderator.html")


@moderator_bp.route("/migration")
def migration():
    """Migration tools page for file reorganization."""
    return render_template("migration.html")


@moderator_bp.route("/api/definitions")
def get_definitions():
    """API endpoint to get definitions with images via AJAX.
    Query params:
        letter: Filter by starting letter (a-z or '-' for non-alphabetic)
        level: Filter by CEFR level (a1, a2, b1, b2, c1, c2)
        function_label: Filter by function label (e.g., noun, verb, adverb, adjective)
        min_score: Minimum image score to include (default: 5)
    """
    from flask import request
    request_start = time.time() if DEBUG_TIMING else None
    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
    starting_letter = request.args.get("letter", None)
    level = request.args.get("level", None)
    function_label = request.args.get("function_label", None)
    min_score_str = request.args.get("min_score", "5")
    try:
        min_score = int(min_score_str)
    except ValueError:
        min_score = 5
    if DEBUG_TIMING:
        logger.info(f"\n[TIMING] ========== API REQUEST: /api/definitions?letter={starting_letter}&level={level}&function_label={function_label}&min_score={min_score} ==========")
    rows = collect_rows_with_images(asset_dir, starting_letter, level, function_label, min_score)
    if DEBUG_TIMING:
        total_time = time.time() - request_start
        logger.info(f"[TIMING] Total API response time: {total_time:.4f}s for {len(rows)} definitions")
        logger.info(f"[TIMING] ========== END REQUEST ==========\n")
    return jsonify({"definitions": rows})


@moderator_bp.route("/api/refresh-cache", methods=["POST"])
def refresh_cache():
    """Manually refresh the Redis cache by rescanning the asset directory."""
    try:
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
        count = scan_asset_directory_to_redis(asset_dir)
        return jsonify({"ok": True, "images_cached": count})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/delete-conceptual-images", methods=["POST"])
def delete_conceptual_images_endpoint():
    """Trigger async deletion of conceptual images (non-noun/verb)."""
    try:
        # Import Celery task
        from scripts.celery_tasks import delete_conceptual_images
        
        # Get paths from config/env
        db_path = current_app.config.get("DATABASE_PATH") or os.getenv("DATABASE_PATH")
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
        
        # Queue the task
        task = delete_conceptual_images.delay(db_path, asset_dir)
        
        return jsonify({
            "ok": True,
            "task_id": task.id,
            "message": "Deletion task queued"
        })
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/api/relocate-files", methods=["POST"])
def relocate_files_endpoint():
    """Trigger async file relocation task."""
    try:
        # Import Celery task
        from scripts.celery_tasks import relocate_files as relocate_files_task
        
        # Get asset directory from config/env
        asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
        
        # Queue the task
        task = relocate_files_task.delay(asset_dir)
        
        return jsonify({
            "ok": True,
            "task_id": task.id,
            "message": "File relocation task queued"
        })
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
        
        return jsonify({
            "ok": True,
            "task_id": task.id,
            "message": "Package cleanup task queued"
        })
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
        
        return jsonify({
            "ok": True,
            "task_id": task.id,
            "message": f"Automoderator started with max_images={max_images}"
        })
    except Exception as e:
        logger.error(f"[moderator] Error starting automoderator: {e}")
        return jsonify({"ok": False, "error": str(e)}), 500


@moderator_bp.route("/asset/<path:filename>", methods=["GET"])  # serve images from ASSET_DIRECTORY
def serve_asset(filename: str):
    # Extract just the filename from the path for validation
    base_filename = Path(filename).name
    
    # Prevent directory traversal and enforce naming/extension on the actual filename
    if not SAFE_IMAGE_RE.match(base_filename):
        abort(400, description="Invalid filename")
    
    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
    full = Path(asset_dir) / filename
    
    # Ensure the resolved path is within asset_dir (prevent directory traversal)
    try:
        full.resolve().relative_to(Path(asset_dir).resolve())
    except ValueError:
        abort(400, description="Invalid path")
    
    if not full.exists():
        abort(404)
    
    # Serve from the parent directory, with the relative path
    return send_from_directory(asset_dir, filename)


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

    asset_dir = current_app.config.get("ASSET_DIRECTORY") or os.getenv("ASSET_DIRECTORY", "assets_hires")
    logger.debug(f"[DELETE_ASSET] Asset directory: {asset_dir}")
    
    target = (Path(asset_dir) / filename).resolve()
    assets_root = Path(asset_dir).resolve()
    logger.debug(f"[DELETE_ASSET] Target path: {target}")
    logger.debug(f"[DELETE_ASSET] Assets root: {assets_root}")
    
    try:
        # Ensure target is within assets_root
        target.relative_to(assets_root)
        logger.debug(f"[DELETE_ASSET] Path validation passed")
    except Exception as e:
        logger.debug(f"[DELETE_ASSET] Path validation failed: {e}")
        return jsonify({"ok": False, "error": "unsafe path"}), 400

    if not target.exists():
        logger.debug(f"[DELETE_ASSET] File does not exist: {target}")
        return jsonify({"ok": False, "missing": True}), 404

    try:
        # Check if this is a variant 0 image before deletion
        # Pattern: image_{uuid}_{def_id}_0.{ext}
        variant_0_match = re.match(r"^image_([0-9a-fA-F\-]+)_(\d+)_0\.(?:png|jpg|heic)$", base_filename)
        
        if variant_0_match:
            logger.debug(f"[DELETE_ASSET] Detected variant 0 image: uuid={variant_0_match.group(1)}, def_id={variant_0_match.group(2)}")
        else:
            logger.debug(f"[DELETE_ASSET] Not a variant 0 image (or different pattern)")
        
        # Remove from Redis cache FIRST (assume cache is correct)
        redis = get_redis_client()
        if redis:
            try:
                removed_from_cache = redis.srem(REDIS_IMAGES_KEY, filename)
                logger.debug(f"[DELETE_ASSET] Removed from Redis cache: {removed_from_cache > 0}")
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
            
            logger.debug(f"[DELETE_ASSET] Queueing rename task for uuid={uuid}, def_id={def_id}")
            
            try:
                from scripts.celery_tasks import rename_image_variant
                # Queue task with 30 second countdown
                task = rename_image_variant.apply_async(
                    args=(asset_dir, uuid, def_id),
                    countdown=30
                )
                logger.debug(f"[DELETE_ASSET] Rename task queued successfully: task_id={task.id}, countdown=30s")
                logger.debug(f"[DELETE_ASSET] Task args: asset_dir={asset_dir}, uuid={uuid}, def_id={def_id}")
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
    temp_app.run(host="0.0.0.0", port=int(os.getenv("PORT", "5001")), debug=os.getenv("FLASK_DEBUG", "0") in ("1", "true", "True"))
