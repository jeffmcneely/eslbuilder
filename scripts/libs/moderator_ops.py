"""
Moderator operations for collecting and analyzing definition images.
Extracted from celery_tasks.py to reduce file size.
"""

import logging
import time
import re
import os
from pathlib import Path
from typing import Dict, Optional, List, Tuple, Any

logger = logging.getLogger(__name__)


def collect_definitions_with_images(
    asset_dir: str,
    starting_letter: Optional[str] = None,
    level: Optional[str] = None,
    function_label: Optional[str] = None,
    min_score: int = 5,
    page: int = 1,
    limit: int = 500,
) -> Dict[str, Any]:
    """
    Collect definitions that have images from the database and Redis cache (or filesystem fallback).

    This function performs the core business logic for the moderator interface,
    querying the database for definitions and checking which ones have associated images.

    Args:
        asset_dir: Directory containing asset files
        starting_letter: Filter by word starting letter
        level: Filter by CEFR level (a1, a2, b1, b2, c1)
        function_label: Filter by functional label (noun, verb, adjective, etc.)
        min_score: Minimum image quality score
        page: Page number for pagination
        limit: Results per page

    Returns:
        Dict containing:
            - rows: List of definitions with images
            - total_count: Total number of matching definitions
            - total_pages: Total number of pages
            - current_page: Current page number
    """
    from libs.dictionary import Dictionary
    from libs.sqlite_dictionary import Flags
    from scripts.moderator import (
        get_redis_client,
        list_images_for,
        scan_asset_directory_to_redis,
        REDIS_ASSETS_KEY,
    )

    overall_start = time.time()

    logger.info(
        f"[COLLECT_DEFINITIONS] Starting collection: asset_dir={asset_dir}, "
        f"starting_letter={starting_letter}, level={level}, function_label={function_label}, "
        f"min_score={min_score}, page={page}, limit={limit}"
    )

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
            logger.info(
                "[COLLECT_DEFINITIONS] Redis cache empty, scanning asset directory..."
            )
            scan_asset_directory_to_redis(
                asset_dir, True, os.path.join(os.getenv("STORAGE_DIRECTORY"), "logs")
            )
            try:
                cache_size = redis.scard(REDIS_ASSETS_KEY)
                using_redis = cache_size > 0
            except Exception:
                cache_size = 0
            logger.info(
                f"[COLLECT_DEFINITIONS] Cache populated with {cache_size} assets"
            )
        else:
            using_redis = True
            logger.info(f"[COLLECT_DEFINITIONS] Using Redis cache ({cache_size} files)")
    else:
        logger.info(
            "[COLLECT_DEFINITIONS] Redis not available, will use filesystem fallback"
        )

    db = Dictionary
    rows = []
    total_count = 0
    total_pages = 0

    try:
        # Calculate offset for database-level pagination
        offset = (page - 1) * limit

        # Get total count for pagination info (without limit/offset)
        count_query_start = time.time()
        total_count = db.count_definitions_with_words(
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_score=min_score,
        )
        count_query_time = time.time() - count_query_start

        # Get paginated results from database
        query_start = time.time()
        results = db.get_all_definitions_with_words(
            limit=limit,
            offset=offset,
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_score=min_score,
        )
        query_time = time.time() - query_start
        logger.info(
            f"[COLLECT_DEFINITIONS] SQL query returned {len(results)} definitions"
        )

        total_pages = (total_count + limit - 1) // limit  # Ceiling division
        lookup_start = time.time()
        lookup_count = 0
        image_found_count = 0

        # Collect all uuid/sid combinations that have images for batch moderation lookup
        moderation_queries: List[Tuple[str, int, int]] = []

        for r in results:
            lookup_count += 1
            # Pass asset_dir for filesystem fallback
            images = list_images_for(r["uuid"], r["def_id"], asset_dir)
            if images:
                image_found_count += 1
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

        # Batch fetch moderation results
        if moderation_queries:
            moderation_results = _fetch_moderation_results(db, moderation_queries)
            _assign_moderation_results(rows, moderation_results)

        lookup_time = time.time() - lookup_start
        total_time = time.time() - overall_start

        logger.info(
            f"[COLLECT_DEFINITIONS] Image lookups: {lookup_count} definitions checked, "
            f"{image_found_count} with images, took {lookup_time:.4f}s "
            f"({'Redis' if using_redis else 'filesystem'})"
        )
        logger.info(
            f"[COLLECT_DEFINITIONS] Total time: {total_time:.4f}s "
            f"(count_query={count_query_time:.4f}s, query={query_time:.4f}s, "
            f"lookups={lookup_time:.4f}s)"
        )

    finally:
        try:
            db.close()
        except Exception:
            pass

    return {
        "rows": rows,
        "total_count": total_count,
        "total_pages": total_pages,
        "current_page": page,
    }


def _fetch_moderation_results(
    db, moderation_queries: List[Tuple[str, int, int]]
) -> Dict[Tuple[str, int, int], Dict[str, Any]]:
    """
    Batch fetch moderation results for multiple images.

    Args:
        db: Database instance
        moderation_queries: List of (uuid, sid, variant) tuples

    Returns:
        Dict mapping (uuid, sid, variant) to moderation result dict
    """
    moderation_results = {}
    try:
        # Build query for all moderation results at once
        placeholders = ",".join(["(%s,%s,%s)"] * len(moderation_queries))
        query_params = []
        for uuid_val, sid_val, variant_val in moderation_queries:
            query_params.extend([uuid_val, sid_val, variant_val])

        mod_rows = db.execute_fetchall(
            f"""SELECT word_uuid, sid, variant, represents_word_def, has_multiple_objects, 
                       is_offensive, looks_like_aircraft_carrier, looks_like_british_flag, 
                       shows_city_street, image_score, analyzed_at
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
                "looks_like_aircraft_carrier": mod_row["looks_like_aircraft_carrier"],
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
        logger.debug(f"[COLLECT_DEFINITIONS] Error fetching moderation results: {e}")
        moderation_results = {}

    return moderation_results


def _assign_moderation_results(
    rows: List[Dict[str, Any]],
    moderation_results: Dict[Tuple[str, int, int], Dict[str, Any]],
) -> None:
    """
    Assign moderation results to rows in-place.

    Args:
        rows: List of definition rows with images
        moderation_results: Dict mapping (uuid, sid, variant) to moderation data
    """
    for row in rows:
        row_moderation = {}
        for img_filename in row["images"]:
            base_name = Path(img_filename).name
            match = re.match(
                r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$",
                base_name,
            )
            if match:
                img_uuid, img_sid, img_variant = match.groups()
                key = (img_uuid, int(img_sid), int(img_variant))
                row_moderation[img_filename] = moderation_results.get(key, {})
        row["moderation_results"] = row_moderation
