"""
CPU-only Celery tasks for honeyspeak-builder.
Contains tasks that don't require GPU resources (dictionary API, file operations, packaging).
"""

import os
import sys
import logging
from pathlib import Path
from typing import Dict, List, Optional
import json
import re

from celery_config import celery_app, LoggingTask

# Import libraries
from libs.celery_utils import (
    get_redis_client_for_cache,
    get_postgres_dict,
    letter_log_file,
    update_task_progress,
    get_storage_directory,
    get_asset_directory,
    get_logs_directory,
)
from libs.dictionary_ops import (
    fetch_word_from_api,
    process_api_entry,
    increment_api_usage,
    get_word_count,
    update_word_levels,
    parse_function_label_abbr,
)
from libs.package_ops import encode_audio_file, encode_image_file, add_file_to_package
from libs.dictionary import Dictionary
from libs.pg_dictionary import PostgresDictionary
from libs.file_operations import (
    relocate_asset_files,
    delete_conceptual_images_workflow,
    delete_word_audio_files,
    clean_package_artifacts,
    rename_image_variant_file,
)
from libs.asset_orchestration import orchestrate_asset_generation
from libs.packaging_orchestration import (
    discover_files_for_letter,
    process_packaging_batch,
    parse_chord_results,
    clean_existing_bundles,
    create_zip_bundle,
)
from libs.moderator_ops import collect_definitions_with_images
from libs.database_export import export_postgres_to_sqlite

logger = logging.getLogger(__name__)


# ===== Dictionary Building Tasks =====


@celery_app.task(
    name="scripts.celery_cpu.fetch_and_process_word", base=LoggingTask, bind=True
)
def fetch_and_process_word(
    self,
    word: str,
    function_label: str,
    level: str,
    api_key: str,
    usage_file: Optional[str] = None,
) -> Dict:
    """
    Fetch a word from the dictionary API and process all entries.

    Args:
        word: Word to fetch
        function_label: Functional label (noun, verb, etc.)
        level: CEFR level (a1, a2, b1, etc.)
        api_key: Dictionary API key
        usage_file: API usage tracking file (defaults to STORAGE_DIRECTORY/api_usage.txt)

    Returns:
        Dict with processing results
    """
    logger.info(f"Fetching word: {word}")
    logger.info(
        f"[CELERY DEBUG] STORAGE_DIRECTORY env: {os.getenv('STORAGE_DIRECTORY', 'NOT SET')}"
    )

    data = fetch_word_from_api(word, api_key)
    if not data:
        logger.error(f"Failed to fetch word: {word}")
        return {"status": "error", "word": word, "error": "API fetch failed"}

    # Increment API usage
    new_count = increment_api_usage(usage_file)
    logger.info(f"API usage count: {new_count}")

    # Process each entry
    results = []
    for entry in data:
        if isinstance(entry, dict):
            success, message = process_api_entry(entry, function_label, level, word)
            results.append({"success": success, "message": message})
            logger.info(f"Entry result: {message}")

    success_count = sum(1 for r in results if r["success"])

    return {
        "status": "success",
        "word": word,
        "entries_processed": len(results),
        "entries_success": success_count,
        "api_usage": new_count,
        "results": results,
    }


@celery_app.task(
    name="scripts.celery_cpu.process_wordlist", base=LoggingTask, bind=True
)
def process_wordlist(
    self, wordlist: List[str], api_key: str, level: str = "A1"
) -> Dict:
    """
    Process a list of words.

    Args:
        wordlist: List of words to process
        api_key: Dictionary API key
        level: CEFR level (default: A1)

    Returns:
        Dict with overall results
    """
    logger.info(f"Processing {len(wordlist)} words")

    results = []
    for i, line in enumerate(wordlist):
        word = line.strip()
        match = re.match(r"^([a-zA-Z ]+) ([a-z./, ]+)$", word)
        if not match:
            continue
        word = match.group(1)
        for function_label_abbreviation in match.group(2).split(","):
            fun_label = parse_function_label_abbr(function_label_abbreviation)

            logger.info(f"Progress: {i+1}/{len(wordlist)} - {word}")
            result = fetch_and_process_word(word, fun_label, level, api_key)
            results.append(result)

            # Update task progress
            update_task_progress(self, i + 1, len(wordlist), word)

    total_count = get_word_count()

    return {
        "status": "success",
        "words_processed": len(wordlist),
        "total_words_in_db": total_count,
        "results": results,
    }


@celery_app.task(
    name="scripts.celery_cpu.update_word_levels_from_list", base=LoggingTask, bind=True
)
def update_word_levels_from_list(self, wordlist: List[str], level: str = "A1") -> Dict:
    """Update word levels from a wordlist file. Thin wrapper around dictionary_ops.update_word_levels()."""
    logger.info(f"Updating levels for {len(wordlist)} words to level={level}")

    def progress_callback(current, total, word):
        update_task_progress(self, current, total, word)

    result = update_word_levels(wordlist, level, progress_callback)
    logger.info(
        f"Level update complete: matched={result['matched']}, not_found={result['not_found']}"
    )
    return result


# ===== Story Asset Tasks =====


@celery_app.task(
    name="scripts.celery_cpu.delete_story_assets_task", base=LoggingTask, bind=True
)
def delete_story_assets_task(self, story_uuid: str) -> Dict:
    """Delete all audio assets for a story."""
    logger.info(f"Deleting story assets: {story_uuid}")

    try:
        # Get asset directory from environment
        asset_dir = get_asset_directory()
        audio_dir = os.path.join(asset_dir, "audio")

        logger.info(f"Asset directory: {asset_dir}")
        logger.info(f"Audio directory: {audio_dir}")

        if not os.path.exists(audio_dir):
            logger.warning(f"Audio directory does not exist: {audio_dir}")
            return {
                "status": "success",
                "story_uuid": story_uuid,
                "deleted_files": 0,
                "message": "Audio directory does not exist",
            }

        # Find all story audio files matching pattern: story_{uuid}_*.aac
        import glob

        pattern = os.path.join(audio_dir, f"story_{story_uuid}_*.aac")
        story_files = glob.glob(pattern)

        logger.info(f"Found {len(story_files)} story audio files to delete")

        deleted_count = 0
        errors = []

        for file_path in story_files:
            try:
                os.remove(file_path)
                filename = os.path.basename(file_path)
                logger.info(f"Deleted story audio file: {filename}")
                deleted_count += 1
            except Exception as e:
                error_msg = f"Failed to delete {file_path}: {e}"
                logger.error(error_msg)
                errors.append(error_msg)

        result = {
            "status": "success",
            "story_uuid": story_uuid,
            "deleted_files": deleted_count,
            "errors": errors,
        }

        logger.info(f"Story asset deletion complete: {deleted_count} files deleted")
        return result

    except Exception as e:
        logger.error(f"Error deleting story assets for {story_uuid}: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "story_uuid": story_uuid, "error": str(e)}


# ===== Asset Generation Orchestration Task =====


@celery_app.task(
    name="scripts.celery_cpu.generate_all_assets", base=LoggingTask, bind=True
)
def generate_all_assets(
    self,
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
) -> Dict:
    """
    Generate all assets for all words in database.
    This is a thin wrapper around asset_orchestration.orchestrate_asset_generation().
    The orchestration module handles all CPU logic; this task just provides
    the Celery task interface and progress tracking.

    Args:
        limit: Number of words to process (0 = unlimited)
        dry_run: If True, only plan without executing

    Returns:
        Dict with overall results
    """
    # Import GPU tasks
    from celery_gpu import (
        generate_word_audio_task,
        generate_definition_audio_task,
        generate_definition_image_task,
        generate_story_audio_task,
    )

    # Progress callback that updates Celery task state
    def progress_callback(current, total, word):
        update_task_progress(self, current, total, word=word)

    # Task callbacks for dispatching GPU tasks
    task_callbacks = {
        "generate_word_audio_task": generate_word_audio_task,
        "generate_definition_audio_task": generate_definition_audio_task,
        "generate_definition_image_task": generate_definition_image_task,
        "generate_story_audio_task": generate_story_audio_task,
    }

    # Call orchestration library
    result_dict = orchestrate_asset_generation(
        output_dir=output_dir,
        generate_audio=generate_audio,
        generate_images=generate_images,
        generate_story_audio=generate_story_audio,
        audio_model=audio_model,
        audio_voice=audio_voice,
        image_model=image_model,
        image_size=image_size,
        limit=limit,
        dry_run=dry_run,
        task_callbacks=task_callbacks,
        progress_callback=progress_callback,
    )

    # Save dry run results to file
    if dry_run:
        logs_dir = get_logs_directory()
        dry_run_file = logs_dir / "dry_run.json"
        try:
            with open(dry_run_file, "w") as f:
                json.dump(result_dict, f, indent=2)
            logger.info(f"Dry run results saved to {dry_run_file}")
        except Exception as e:
            logger.error(f"Failed to save dry run results: {e}")

    return result_dict


# ===== Packaging Tasks =====


@celery_app.task(
    name="scripts.celery_cpu.package_asset_group", base=LoggingTask, bind=True
)
def package_asset_group(
    self, letter: str, asset_dir: str, package_dir: str, db_path: str = None
) -> Dict:
    """
    Package all assets for a specific letter group (a-f, 0-9).
    Finds hires files matching the letter pattern, encodes them, and packages them.
    Does NOT write to external_assets table - that table is deprecated.

    Args:
        letter: Single character (a-f, 0-9) to filter files by UUID first letter
        asset_dir: Directory containing hires assets (expects audio/ and image/ subdirs)
        package_dir: Directory for output package files
        db_path: (Unused, kept for backwards compatibility)

    Returns:
        Dict with packaging results
    """
    logs_dir = get_logs_directory()
    with letter_log_file(letter, logs_dir) as letter_log_path:
        logger.info(f"Starting asset packaging for letter group: {letter}")

        # Discover files for this letter
        files_to_process = discover_files_for_letter(letter, asset_dir)

        # Define progress callback
        def progress_callback(current, total, meta):
            self.update_state(
                state="PROGRESS",
                meta={
                    "letter": letter,
                    "current": current,
                    "total": total,
                    **meta,
                },
            )

        # Process packaging batch
        result = process_packaging_batch(
            files_to_process=files_to_process,
            asset_dir=asset_dir,
            package_dir=package_dir,
            letter=letter,
            encode_audio_fn=encode_and_package_audio,
            encode_image_fn=encode_and_package_image,
            progress_callback=progress_callback,
        )

        return result


@celery_app.task(
    name="scripts.celery_cpu.encode_and_package_audio", base=LoggingTask, bind=True
)
def encode_and_package_audio(
    self,
    input_file: str,
    output_dir: str,
    package_dir: str,
    uuid: str,
    assetgroup: str,
    defn_id: int,
    variant: int,
    bitrate: int = 32,
) -> Dict:
    """
    Encode an audio file and add it to a package.
    Does NOT store metadata - caller is responsible for batching metadata storage.

    Args:
        output_dir: Base temp directory (will create subdirs by UUID first letter)
        defn_id: Definition ID (0 for word audio)
        variant: Variant number (0 or 1)

    Returns:
        Dict with encoding and packaging results
    """
    # Create output directory: temp/{first_letter_of_uuid}/audio/
    first_letter = uuid[0] if uuid else "0"
    specific_output_dir = os.path.join(output_dir, first_letter, "audio")
    os.makedirs(specific_output_dir, exist_ok=True)

    # Encode
    encode_result = encode_audio_file(input_file, output_dir, bitrate)

    if encode_result["status"] not in ["success", "skipped"]:
        logger.warning(
            f"Audio encoding failed: {input_file} - {encode_result.get('error')}"
        )
        return encode_result

    if encode_result["status"] == "skipped":
        logger.debug(f"Skipped already-encoded audio: {encode_result['output_file']}")

    # Package
    package_id = add_file_to_package(encode_result["output_file"], package_dir)

    if not package_id:
        logger.error(f"Failed to add to package: {encode_result['output_file']}")
        return {"status": "error", "error": "Failed to add to package"}

    filename = os.path.basename(encode_result["output_file"])
    logger.debug(f"Packaged audio: {filename} -> {package_id}")

    return {
        "status": "success",
        "input_file": input_file,
        "output_file": encode_result["output_file"],
        "package_id": package_id,
        "filename": filename,
    }


@celery_app.task(
    name="scripts.celery_cpu.encode_and_package_image", base=LoggingTask, bind=True
)
def encode_and_package_image(
    self,
    input_file: str,
    output_dir: str,
    package_dir: str,
    uuid: str,
    assetgroup: str,
    defn_id: int,
    variant: int,
    quality: int = 25,
) -> Dict:
    """
    Encode an image file and add it to a package.
    Does NOT store metadata - caller is responsible for batching metadata storage.

    Args:
        output_dir: Base temp directory (will create subdirs by UUID first letter)
        defn_id: Definition ID (0 for word images)
        variant: Variant number (0 or 1)

    Returns:
        Dict with encoding and packaging results
    """
    # Create output directory: temp/{first_letter_of_uuid}/image/
    first_letter = uuid[0] if uuid else "0"
    specific_output_dir = os.path.join(output_dir, first_letter, "image")
    os.makedirs(specific_output_dir, exist_ok=True)

    # Encode
    encode_result = encode_image_file(input_file, output_dir, quality)

    if encode_result["status"] not in ["success", "skipped"]:
        logger.warning(
            f"Image encoding failed: {input_file} - {encode_result.get('error')}"
        )
        return encode_result

    if encode_result["status"] == "skipped":
        logger.debug(f"Skipped already-encoded image: {encode_result['output_file']}")

    # Package
    package_id = add_file_to_package(encode_result["output_file"], package_dir)

    if not package_id:
        logger.error(f"Failed to add to package: {encode_result['output_file']}")
        return {"status": "error", "error": "Failed to add to package"}

    filename = os.path.basename(encode_result["output_file"])
    logger.debug(f"Packaged image: {filename} -> {package_id}")

    return {
        "status": "success",
        "input_file": input_file,
        "output_file": encode_result["output_file"],
        "package_id": package_id,
        "filename": filename,
    }


@celery_app.task(name="scripts.celery_cpu.relocate_files", base=LoggingTask, bind=True)
def relocate_files(self, asset_dir: str) -> Dict:
    """
    Relocate files in asset directory into organized subdirectories.
    Thin wrapper around file_operations.relocate_asset_files().
    """
    return relocate_asset_files(asset_dir)


@celery_app.task(
    name="scripts.celery_cpu.delete_conceptual_images", base=LoggingTask, bind=True
)
def delete_conceptual_images(self, asset_dir: str) -> Dict:
    """
    Delete image assets where functional_label is NOT 'noun' or 'verb'.
    Thin wrapper around file_operations.delete_conceptual_images_workflow().
    """

    def progress_callback(current, total, deleted_files, deleted_db_records):
        self.update_state(
            state="PROGRESS",
            meta={
                "current": current,
                "total": total,
                "deleted_files": deleted_files,
                "deleted_db_records": deleted_db_records,
            },
        )

    return delete_conceptual_images_workflow(asset_dir, progress_callback)


@celery_app.task(
    name="scripts.celery_cpu.package_all_assets", base=LoggingTask, bind=True
)
def package_all_assets(
    self, db_path: str = None, asset_dir: str = None, package_dir: str = None
) -> Dict:
    """
    Package all assets by launching 16 parallel tasks for letter groups [a-f, 0-9].
    After all packaging tasks complete, automatically triggers bundle creation.
    Returns task IDs immediately - caller must poll for completion.
    Does NOT use external_assets table - that table is deprecated.

    Returns:
        Dict with task IDs for each letter group
    """
    import time
    from celery import chord

    # Use environment defaults if not provided
    if not asset_dir:
        asset_dir = get_asset_directory()
    if not package_dir:
        storage_dir = get_storage_directory()
        package_dir = os.path.join(storage_dir, "asset_library", "packages")

    start_time = time.time()
    logger.info("Starting parallel asset packaging for all letter groups")

    # Clean package directory - remove all existing package files
    logger.info(f"Cleaning package directory: {package_dir}")
    if os.path.exists(package_dir):
        for file in os.listdir(package_dir):
            file_path = os.path.join(package_dir, file)
            if os.path.isfile(file_path):
                try:
                    os.remove(file_path)
                    logger.debug(f"Removed package file: {file}")
                except Exception as e:
                    logger.warning(f"Failed to remove {file}: {e}")

    # Launch 16 parallel tasks for [a-f, 0-9]
    letter_groups = list("abcdef0123456789")
    tasks = {}

    logger.info(f"Launching {len(letter_groups)} parallel packaging tasks")

    # Collect all subtasks for the chord
    packaging_tasks = []
    for letter in letter_groups:
        task = package_asset_group.signature((letter, asset_dir, package_dir, db_path))
        packaging_tasks.append(task)
        logger.info(f"Queued packaging task for letter '{letter}'")

    # Also include database export task
    logger.info("Queuing database export task (PostgreSQL -> SQLite)")
    export_task = celery_app.signature("scripts.celery_cpu.export_database_tables")
    packaging_tasks.append(export_task)

    # Use chord to run all packaging tasks in parallel, then create bundle when all complete
    logger.info(
        f"Creating chord with {len(packaging_tasks)} tasks, followed by bundle creation"
    )
    callback = create_bundle_task.s(package_dir).set(priority=5)
    chord_result = chord(packaging_tasks)(callback)

    logger.info(
        f"All {len(letter_groups)} packaging tasks + database export launched with bundle creation callback"
    )
    logger.info(f"Chord callback task ID: {chord_result.id}")

    # Store task IDs for reference (extract from signatures)
    for i, letter in enumerate(letter_groups):
        tasks[letter] = f"chord-{i}"

    return {
        "status": "started",
        "message": f"Launched {len(letter_groups)} packaging tasks + 1 database export task + bundle creation",
        "start_time": start_time,
        "letter_groups": letter_groups,
        "tasks": tasks,
        "export_task_id": "chord-export",
        "bundle_task_id": chord_result.id,
    }


@celery_app.task(name="scripts.celery_cpu.clean_packages", base=LoggingTask, bind=True)
def clean_packages(self, asset_dir: str, package_dir: str) -> Dict:
    """
    Clean up packaging artifacts.
    Thin wrapper around file_operations.clean_package_artifacts().
    """
    return clean_package_artifacts(asset_dir, package_dir)


@celery_app.task(
    name="scripts.celery_cpu.delete_word_audio", base=LoggingTask, bind=True
)
def delete_word_audio(self, asset_dir: str) -> Dict:
    """
    Delete all word audio files (word_*.aac) from the asset directory.
    Thin wrapper around file_operations.delete_word_audio_files().
    """
    from scripts.moderator import scan_asset_directory_to_redis, get_cached_assets

    logger.info(f"Starting deletion of word audio files in {asset_dir}")
    scan_asset_directory_to_redis(
        asset_dir, False, os.path.join(os.getenv("STORAGE_DIRECTORY"), "logs")
    )
    all_files = get_cached_assets()

    return delete_word_audio_files(asset_dir, all_files)


@celery_app.task(
    name="scripts.celery_cpu.export_database_tables", base=LoggingTask, bind=True
)
def export_database_tables(self, db_path: str = None, output_dir: str = None) -> Dict:
    """
    Export PostgreSQL database to three SQLite files: worddb.sqlite, storydb.sqlite, testdb.sqlite.
    Thin wrapper around database_export.export_postgres_to_sqlite().

    Args:
        db_path: (Unused, kept for backwards compatibility)
        output_dir: Directory for SQLite files (defaults to STORAGE_DIRECTORY/assets)
    """
    # Use output_dir or default to assets directory
    if not output_dir:
        storage_dir = get_storage_directory()
        output_dir = os.path.join(storage_dir, "assets")

    def progress_callback(stage, message):
        self.update_state(
            state="PROGRESS",
            meta={
                "stage": stage,
                "message": message,
            },
        )

    return export_postgres_to_sqlite(output_dir, progress_callback)


@celery_app.task(
    name="scripts.celery_cpu.rename_image_variant", base=LoggingTask, bind=True
)
def rename_image_variant(self, asset_dir: str, uuid: str, def_id: int) -> Dict:
    """
    Rename image variant 1 to variant 0 after a delay.
    Used when variant 0 is deleted - promotes variant 1 to primary.
    Fails silently if variant 1 does not exist.

    Args:
        asset_dir: Base asset directory (images are in asset_dir/image/)
        uuid: Word UUID
        def_id: Definition ID

    Returns:
        Dict with rename results
    """
    logger.info(f"[RENAME_VARIANT] Task started for {uuid}_{def_id}")

    try:
        redis_client = get_redis_client_for_cache()
        result = rename_image_variant_file(asset_dir, uuid, def_id, redis_client)
        logger.info(f"[RENAME_VARIANT] Task completed: {result.get('status')}")
        return result

    except Exception as e:
        logger.error(f"[RENAME_VARIANT] ERROR in rename_image_variant: {e}")
        import traceback

        logger.error(f"[RENAME_VARIANT] Traceback: {traceback.format_exc()}")
        # Fail silently - return success status to avoid alerting
        return {
            "status": "error",
            "error": str(e),
            "silent_failure": True,
            "uuid": uuid,
            "def_id": def_id,
        }


@celery_app.task(
    name="scripts.celery_cpu.create_bundle_task", base=LoggingTask, bind=True
)
def create_bundle_task(self, chord_results=None, package_dir=None) -> Dict:
    """
    Create a timestamped zip bundle of all files in PACKAGE_DIR.
    This runs as a background task to avoid blocking the Flask worker.

    Args:
        chord_results: Results from the chord tasks (packaging tasks) - passed as list by Celery.
                       When called as a chord callback, this will be the list of results.
                       When called directly, pass None or omit this parameter.
        package_dir: Path to the package directory to bundle.
                     When called as a chord callback, chord_results contains this value.
                     When called directly, pass this explicitly.

    Returns:
        Dict with bundle creation results
    """
    # Handle both chord callback and direct invocation
    package_dir, chord_results_list = parse_chord_results(chord_results, package_dir)

    if not package_dir:
        logger.error("No package_dir provided")
        return {"status": "error", "error": "No package_dir provided"}

    logger.info(f"Starting bundle creation for: {package_dir}")

    # Clean up any existing bundle files first
    clean_existing_bundles(package_dir)

    # Define progress callback
    def progress_callback(current, total_bytes):
        self.update_state(
            state="PROGRESS",
            meta={"current": current, "total_bytes": total_bytes},
        )

    # Create the bundle
    result = create_zip_bundle(package_dir, progress_callback)

    if result["status"] == "error":
        logger.error(f"Bundle creation failed: {result.get('error')}")

    return result


# ===== Moderator Tasks =====


@celery_app.task(
    name="scripts.celery_cpu.collect_definitions_with_images_task",
    base=LoggingTask,
    bind=True,
)
def collect_definitions_with_images_task(
    self,
    asset_dir: str,
    starting_letter: str = None,
    level: str = None,
    function_label: str = None,
    min_score: int = 5,
    page: int = 1,
    limit: int = 500,
) -> Dict:
    """
    Collect definitions that have images from the database and Redis cache (or filesystem fallback).
    Thin wrapper around moderator_ops.collect_definitions_with_images().
    """

    def progress_callback(current, total, meta):
        self.update_state(
            state="PROGRESS",
            meta={"current": current, "total": total, **meta},
        )

    return collect_definitions_with_images(
        asset_dir=asset_dir,
        starting_letter=starting_letter,
        level=level,
        function_label=function_label,
        min_score=min_score,
        page=page,
        limit=limit,
        progress_callback=progress_callback,
    )
