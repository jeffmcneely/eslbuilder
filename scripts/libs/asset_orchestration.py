"""
Asset generation orchestration logic.
Coordinates the discovery and dispatching of asset generation tasks.

This module contains CPU-only orchestration code that:
1. Discovers which assets need to be generated
2. Loads existing assets from Redis cache or filesystem
3. Dispatches GPU-intensive generation tasks
4. Tracks progress and provides estimates

All asset generation tasks are dispatched to the GPU queue.
"""

import os
import logging
from pathlib import Path
from typing import Dict, List, Set, Optional, Tuple
from scripts.libs.openai_helpers import strip_tags_smart
from scripts.libs.pg_dictionary import PostgresDictionary

logger = logging.getLogger(__name__)


def load_existing_assets(output_dir: str, use_redis: bool = True) -> Set[str]:
    """
    Load existing asset filenames from Redis cache or filesystem.

    Args:
        output_dir: Directory containing assets
        use_redis: Whether to try loading from Redis cache

    Returns:
        Set of filenames (without paths)
    """
    existing_files = set()

    if use_redis:
        try:
            from scripts.moderator import (
                scan_asset_directory_to_redis,
                get_cached_assets,
            )

            logger.info("Loading existing assets from Redis cache...")
            scan_asset_directory_to_redis(
                output_dir, False, os.path.join(os.getenv("STORAGE_DIRECTORY"), "logs")
            )
            existing_files = get_cached_assets()
            logger.info(f"Found {len(existing_files)} existing asset files in cache")
            return existing_files
        except Exception as e:
            logger.warning(
                f"Error loading from Redis cache: {e}, falling back to directory scan"
            )

    # Fallback to filesystem scan
    if os.path.exists(output_dir):
        existing_files = {
            f
            for f in os.listdir(output_dir)
            if os.path.isfile(os.path.join(output_dir, f))
        }

        # Also scan for story audio files in audio subdirectory if it exists
        audio_dir = os.path.join(output_dir, "audio")
        if os.path.exists(audio_dir):
            for f in os.listdir(audio_dir):
                if f.startswith("story_") and os.path.isfile(
                    os.path.join(audio_dir, f)
                ):
                    existing_files.add(f)

        logger.info(
            f"Found {len(existing_files)} existing asset files via filesystem scan"
        )

    return existing_files


def discover_word_assets_needed(
    db: PostgresDictionary,
    words: List,
    existing_files: Set[str],
    generate_audio: bool,
    generate_images: bool,
) -> Tuple[List[Dict], int, int]:
    """
    Discover which word assets need to be generated.

    Args:
        db: Database connection
        words: List of word objects to process
        existing_files: Set of existing asset filenames
        generate_audio: Whether to generate audio assets
        generate_images: Whether to generate image assets

    Returns:
        Tuple of (asset_plan, tasks_needed, tasks_skipped)
        where asset_plan is a list of dicts describing what to generate
    """
    asset_plan = []
    tasks_needed = 0
    tasks_skipped = 0

    for word in words:
        uuids = db.get_uuids(word.word)

        for uuid in uuids:
            definitions = db.get_shortdefs(uuid)

            word_plan = {
                "word": word.word,
                "uuid": uuid,
                "functional_label": word.functional_label,
                "needs_word_audio": False,
                "definitions": [],
            }

            # Check word audio
            word_audio_file = f"word_{uuid}_0.aac"
            if generate_audio and word_audio_file not in existing_files:
                word_plan["needs_word_audio"] = True
                tasks_needed += 1
            else:
                tasks_skipped += 1

            # Check definition assets
            for defn in definitions:
                def_plan = {
                    "id": defn.id,
                    "definition": defn.definition,
                    "needs_audio": False,
                    "needs_images": [],  # List of variant indices (0, 1)
                }

                # Check if definition is too short
                if len(strip_tags_smart(defn.definition)) < 10:
                    tasks_skipped += 1  # Audio
                    if word.functional_label in ["noun", "verb"]:
                        tasks_skipped += 2  # Two image variants
                    word_plan["definitions"].append(def_plan)
                    continue

                # Check definition audio
                def_audio_file = f"shortdef_{uuid}_{defn.id}.aac"
                if generate_audio and def_audio_file not in existing_files:
                    def_plan["needs_audio"] = True
                    tasks_needed += 1
                else:
                    tasks_skipped += 1

                # Check definition images (2 variants for nouns and verbs)
                if generate_images and word.functional_label in ["noun", "verb"]:
                    for variant_i in range(2):
                        def_image_file = f"image_{uuid}_{defn.id}_{variant_i}.png"
                        if def_image_file not in existing_files:
                            def_plan["needs_images"].append(variant_i)
                            tasks_needed += 1
                        else:
                            tasks_skipped += 1

                word_plan["definitions"].append(def_plan)

            asset_plan.append(word_plan)

    return asset_plan, tasks_needed, tasks_skipped


def discover_story_assets_needed(
    db: PostgresDictionary,
    existing_files: Set[str],
) -> Tuple[List[Dict], int, int]:
    """
    Discover which story audio assets need to be generated.

    Args:
        db: Database connection
        existing_files: Set of existing asset filenames

    Returns:
        Tuple of (story_plan, tasks_needed, tasks_skipped)
        where story_plan is a list of dicts describing stories with missing audio
    """
    story_plan = []
    tasks_needed = 0
    tasks_skipped = 0

    stories = db.get_all_stories()
    logger.info(f"Found {len(stories)} stories to check for audio")

    for story in stories:
        paragraphs = db.get_story_paragraphs(story.uuid)

        # Skip stories with no paragraphs
        if not paragraphs:
            logger.debug(f"Skipping story {story.uuid} ({story.title}): no paragraphs")
            continue

        # Check if any audio files are missing
        missing_files = []
        for paragraph in paragraphs:
            audio_file = f"story_{story.uuid}_{paragraph.paragraph_index}.aac"
            if audio_file not in existing_files:
                missing_files.append(audio_file)

        if missing_files:
            story_plan.append(
                {
                    "uuid": story.uuid,
                    "title": story.title,
                    "missing_count": len(missing_files),
                    "total_paragraphs": len(paragraphs),
                }
            )
            tasks_needed += 1
        else:
            tasks_skipped += 1

    return story_plan, tasks_needed, tasks_skipped


def dispatch_word_asset_tasks(
    asset_plan: List[Dict],
    output_dir: str,
    audio_model: str,
    audio_voice: str,
    image_model: str,
    image_size: str,
    task_callbacks: Dict,
    dry_run: bool = False,
) -> Tuple[List[Dict], int, int]:
    """
    Dispatch asset generation tasks based on the asset plan.

    Args:
        asset_plan: List of dicts describing what assets to generate
        output_dir: Base output directory
        audio_model: Audio model to use
        audio_voice: Audio voice to use
        image_model: Image model to use
        image_size: Image size preset
        task_callbacks: Dict with task functions (generate_word_audio_task, etc.)
        dry_run: If True, don't actually queue tasks

    Returns:
        Tuple of (results, tasks_queued, tasks_skipped)
    """
    from pathlib import Path

    results = []
    tasks_queued = 0
    tasks_skipped = 0

    audio_output_dir = os.path.join(output_dir, "audio")
    image_output_dir = os.path.join(output_dir, "image")

    for word_plan in asset_plan:
        word_result = {
            "word": word_plan["word"],
            "uuid": word_plan["uuid"],
            "word_audio": None,
            "definitions": [],
        }

        # Dispatch word audio task
        if word_plan["needs_word_audio"]:
            logger.debug(f"Queuing word audio task: word_{word_plan['uuid']}_0.aac")
            if not dry_run:
                audio_task = task_callbacks["generate_word_audio_task"].apply_async(
                    args=(
                        word_plan["word"],
                        word_plan["uuid"],
                        audio_output_dir,
                        audio_model,
                        audio_voice,
                    ),
                    priority=3,
                )
                word_result["word_audio"] = {
                    "task_id": audio_task.id,
                    "status": "queued",
                }
            else:
                word_result["word_audio"] = {"status": "would_queue"}
            tasks_queued += 1
        else:
            word_result["word_audio"] = {"status": "skipped", "reason": "exists"}
            tasks_skipped += 1

        # Dispatch definition tasks
        for def_plan in word_plan["definitions"]:
            def_result = {"id": def_plan["id"], "audio_tasks": [], "image_tasks": []}

            # Dispatch definition audio task
            if def_plan["needs_audio"]:
                logger.debug(
                    f"Queuing definition audio task: shortdef_{word_plan['uuid']}_{def_plan['id']}.aac"
                )
                if not dry_run:
                    audio_task = task_callbacks[
                        "generate_definition_audio_task"
                    ].apply_async(
                        args=(
                            def_plan["definition"],
                            word_plan["uuid"],
                            def_plan["id"],
                            audio_output_dir,
                            audio_model,
                            audio_voice,
                        ),
                        priority=3,
                    )
                    def_result["audio_tasks"].append(
                        {
                            "sid": def_plan["id"],
                            "task_id": audio_task.id,
                            "status": "queued",
                        }
                    )
                else:
                    def_result["audio_tasks"].append(
                        {"sid": def_plan["id"], "status": "would_queue"}
                    )
                tasks_queued += 1
            else:
                def_result["audio_tasks"].append(
                    {
                        "sid": def_plan["id"],
                        "status": "skipped",
                        "reason": (
                            "exists" if not def_plan["needs_audio"] else "too_short"
                        ),
                    }
                )
                tasks_skipped += 1

            # Dispatch definition image tasks
            for variant_i in def_plan["needs_images"]:
                logger.debug(
                    f"Queuing definition image task: image_{word_plan['uuid']}_{def_plan['id']}_{variant_i}.png"
                )
                if not dry_run:
                    image_task = task_callbacks[
                        "generate_definition_image_task"
                    ].apply_async(
                        args=(
                            def_plan["definition"],
                            word_plan["uuid"],
                            def_plan["id"],
                            image_output_dir,
                            word_plan["word"],
                            variant_i,
                            image_model,
                            image_size,
                        ),
                        priority=2,
                    )
                    def_result["image_tasks"].append(
                        {"i": variant_i, "task_id": image_task.id, "status": "queued"}
                    )
                else:
                    def_result["image_tasks"].append(
                        {"i": variant_i, "status": "would_queue"}
                    )
                tasks_queued += 1

            # Add skipped image tasks
            for variant_i in range(2):
                if variant_i not in def_plan["needs_images"]:
                    def_result["image_tasks"].append(
                        {"i": variant_i, "status": "skipped", "reason": "exists"}
                    )
                    tasks_skipped += 1

            word_result["definitions"].append(def_result)

        results.append(word_result)

    return results, tasks_queued, tasks_skipped


def dispatch_story_asset_tasks(
    story_plan: List[Dict],
    output_dir: str,
    audio_model: str,
    audio_voice: str,
    task_callbacks: Dict,
    dry_run: bool = False,
) -> Tuple[int, int]:
    """
    Dispatch story audio generation tasks based on the story plan.

    Args:
        story_plan: List of dicts describing stories with missing audio
        output_dir: Base output directory
        audio_model: Audio model to use
        audio_voice: Audio voice to use
        task_callbacks: Dict with task functions
        dry_run: If True, don't actually queue tasks

    Returns:
        Tuple of (tasks_queued, tasks_skipped)
    """
    tasks_queued = 0
    tasks_skipped = 0

    audio_output_dir = os.path.join(output_dir, "audio")

    for story_info in story_plan:
        logger.info(
            f"Queueing story audio task for {story_info['uuid']} ({story_info['title']}): "
            f"{story_info['missing_count']} missing files"
        )
        if not dry_run:
            story_task = task_callbacks["generate_story_audio_task"].apply_async(
                args=(
                    story_info["uuid"],
                    audio_output_dir,
                    audio_model,
                    audio_voice,
                ),
                priority=4,
            )
        tasks_queued += 1

    return tasks_queued, tasks_skipped


def orchestrate_asset_generation(
    output_dir: str,
    generate_audio: bool = True,
    generate_images: bool = True,
    generate_story_audio: bool = True,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
    image_model: str = "gpt-image-1",
    image_size: str = "vertical",
    limit: int = 0,
    dry_run: bool = False,
    task_callbacks: Dict = None,
    progress_callback=None,
) -> Dict:
    """
    Main orchestration function for asset generation.

    This is CPU-only orchestration that:
    1. Loads existing assets from Redis/filesystem
    2. Discovers what assets need to be generated
    3. Dispatches GPU tasks for generation
    4. Tracks progress and provides estimates

    Args:
        output_dir: Base output directory for assets
        generate_audio: Whether to generate audio assets
        generate_images: Whether to generate image assets
        generate_story_audio: Whether to generate story audio
        audio_model: Audio model to use
        audio_voice: Audio voice to use
        image_model: Image model to use
        image_size: Image size preset
        limit: Max number of words to process (0 = unlimited)
        dry_run: If True, don't actually queue tasks
        task_callbacks: Dict with task functions (required if not dry_run)
        progress_callback: Optional callback for progress updates

    Returns:
        Dict with orchestration results
    """
    logger.info("Starting asset generation orchestration")
    logger.info(f"Generate audio: {generate_audio}, Generate images: {generate_images}")

    # Create output directory
    Path(output_dir).mkdir(exist_ok=True, parents=True)

    # Get database connection
    db = PostgresDictionary()
    words = db.get_all_words()

    # Apply limit if specified
    total_words = len(words)
    if limit > 0 and limit < total_words:
        words = words[:limit]
        logger.info(f"Limited to {limit} words (total available: {total_words})")

    logger.info(f"Processing {len(words)} words")

    # Load existing assets
    existing_files = load_existing_assets(output_dir, use_redis=True)

    # Discover what needs to be generated
    logger.info("Discovering assets that need to be generated...")
    asset_plan, tasks_needed, tasks_skipped = discover_word_assets_needed(
        db, words, existing_files, generate_audio, generate_images
    )

    logger.info(
        f"Asset discovery complete: {tasks_needed} tasks needed, {tasks_skipped} already exist"
    )

    # Dispatch word asset tasks
    results = []
    total_queued = 0
    total_skipped = 0

    if task_callbacks and not dry_run:
        logger.info("Dispatching word asset tasks...")
        results, queued, skipped = dispatch_word_asset_tasks(
            asset_plan,
            output_dir,
            audio_model,
            audio_voice,
            image_model,
            image_size,
            task_callbacks,
            dry_run,
        )
        total_queued += queued
        total_skipped += skipped

        # Update progress
        if progress_callback:
            for i, word_plan in enumerate(asset_plan):
                progress_callback(i + 1, len(words), word_plan["word"])
    else:
        # Dry run - just count
        total_queued = tasks_needed
        total_skipped = tasks_skipped

    # Discover and dispatch story audio tasks
    story_tasks_queued = 0
    story_tasks_skipped = 0

    if generate_story_audio:
        logger.info("Discovering story audio that needs to be generated...")
        story_plan, story_needed, story_skipped = discover_story_assets_needed(
            db, existing_files
        )
        logger.info(
            f"Story discovery complete: {story_needed} tasks needed, {story_skipped} already exist"
        )

        if task_callbacks and not dry_run:
            logger.info("Dispatching story audio tasks...")
            story_tasks_queued, story_tasks_skipped = dispatch_story_asset_tasks(
                story_plan,
                output_dir,
                audio_model,
                audio_voice,
                task_callbacks,
                dry_run,
            )
        else:
            story_tasks_queued = story_needed
            story_tasks_skipped = story_skipped

    # Close database connection
    db.close()

    logger.info(f"Asset generation orchestration complete")
    logger.info(f"Word tasks: {total_queued} queued, {total_skipped} skipped")
    logger.info(
        f"Story tasks: {story_tasks_queued} queued, {story_tasks_skipped} skipped"
    )

    return {
        "status": "success",
        "words_processed": len(words),
        "entries_processed": len(asset_plan),
        "tasks_queued": total_queued,
        "tasks_skipped": total_skipped,
        "story_tasks_queued": story_tasks_queued,
        "story_tasks_skipped": story_tasks_skipped,
        "output_dir": output_dir,
        "dry_run": dry_run,
    }
