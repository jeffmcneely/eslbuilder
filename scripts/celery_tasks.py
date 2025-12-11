"""
Celery tasks for honeyspeak-builder.
All tasks are granular and write to structured log files.
"""

import os
import sys
import logging
from pathlib import Path
from typing import Dict, List, Optional
from celery import Celery, Task
from celery.utils.log import get_task_logger
from datetime import datetime
from scripts.celery_gpu import (
    generate_audio_via_xtts,
    generate_definition_audio,
    generate_definition_image,
)
from scripts.moderator import scan_asset_directory_to_redis, get_cached_assets

import json
import re

from scripts.libs.openai_helpers import strip_tags_smart

# Add scripts directory to path so we can import libs
script_dir = Path(__file__).parent
if str(script_dir) not in sys.path:
    sys.path.insert(0, str(script_dir))

# Import from libs directory
from libs.dictionary_ops import (
    fetch_word_from_api,
    process_api_entry,
    increment_api_usage,
    get_word_count,
)
from scripts.celery_gpu import (
    generate_word_audio,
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

# Use RabbitMQ for broker, Redis for result backend
app = Celery(
    "honeyspeak_tasks",
    broker=os.getenv("CELERY_BROKER_URL", "amqp://guest:guest@localhost:5672//"),
    backend=os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0"),
)

app.conf.update(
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
    # Include automod tasks so they're registered with the worker
    include=["scripts.automod"],
    # Task routing: GPU tasks go to 'gpu' queue, all others go to 'cpu' queue
    task_routes={
        "scripts.automod.audio_mod_short": {"queue": "gpu"},
        "scripts.automod.automod_image": {"queue": "gpu"},
        "scripts.celery_tasks.generate_definition_audio_task": {"queue": "gpu"},
        "scripts.celery_tasks.generate_definition_image_task": {"queue": "gpu"},
        "scripts.celery_tasks.generate_story_audio_task": {"queue": "gpu"},
        "scripts.celery_tasks.generate_story_image_task": {"queue": "gpu"},
        "scripts.celery_tasks.generate_word_audio_task": {"queue": "gpu"},
    },
    task_default_queue="cpu",
    task_create_missing_queues=True,
)


# ===== Model Loading Tasks =====


@app.task(
    name="scripts.celery_tasks.fetch_and_process_word", base=LoggingTask, bind=True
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


@app.task(name="scripts.celery_tasks.process_wordlist", base=LoggingTask, bind=True)
def process_wordlist(
    self, wordlist: List[str], api_key: str, level: str = "A1"
) -> Dict:
    """
    Process a list of words.

    Args:
        wordlist: List of words to process
        api_key: Dictionary API key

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
            match function_label_abbreviation:
                case "n.":
                    fun_label = "noun"
                case "v.":
                    fun_label = "verb"
                case "adj.":
                    fun_label = "adjective"
                case "adv.":
                    fun_label = "adverb"
                case "prep.":
                    fun_label = "preposition"
                case "conj.":
                    fun_label = "conjunction"
                case "interj.":
                    fun_label = "interjection"
                case "pron.":
                    fun_label = "pronoun"
                case _:
                    fun_label = function_label_abbreviation
            logger.info(f"Progress: {i+1}/{len(wordlist)} - {word}")
            result = fetch_and_process_word(word, fun_label, level, api_key)
            results.append(result)

            # Update task progress
            self.update_state(
                state="PROGRESS",
                meta={"current": i + 1, "total": len(wordlist), "word": word},
            )

    total_count = get_word_count()

    return {
        "status": "success",
        "words_processed": len(wordlist),
        "total_words_in_db": total_count,
        "results": results,
    }


@app.task(
    name="scripts.celery_tasks.update_word_levels_from_list",
    base=LoggingTask,
    bind=True,
)
def update_word_levels_from_list(self, wordlist: List[str], level: str) -> Dict:
    """
    Update CEFR levels for existing words based on a wordlist.
    Uses the same regex and parsing logic as process_wordlist.

    Args:
        wordlist: List of word lines (e.g., "apple n." or "run v.")
        level: CEFR level to assign (a1, a2, b1, b2, c1, c2)

    Returns:
        Dict with update results
    """
    logger.info(f"Updating word levels to '{level}' for {len(wordlist)} words")

    def parse_function_label(abbr: str) -> str:
        """Parse function label abbreviation."""
        match abbr:
            case "n.":
                return "noun"
            case "v.":
                return "verb"
            case "adj.":
                return "adjective"
            case "adv.":
                return "adverb"
            case "prep.":
                return "preposition"
            case "conj.":
                return "conjunction"
            case "interj.":
                return "interjection"
            case "pron.":
                return "pronoun"
            case _:
                return abbr

    try:
        db = PostgresDictionary()

        updated_count = 0
        not_found_count = 0
        not_found_words = []

        for i, line in enumerate(wordlist):
            word_text = line.strip()
            if not word_text:
                continue

            # Parse word and function labels using same regex as process_wordlist
            match = re.match(r"^([a-zA-Z ]+) ([a-z./, ]+)$", word_text)
            if not match:
                logger.warning(f"Could not parse line: {word_text}")
                continue

            word = match.group(1).strip()
            function_labels_str = match.group(2)

            # Debug logging for 'airport'
            if word.lower() == "airport":
                logger.info(f"[AIRPORT DEBUG] Raw line: {repr(line)}")
                logger.info(f"[AIRPORT DEBUG] Stripped word_text: {repr(word_text)}")
                logger.info(f"[AIRPORT DEBUG] Parsed word: {repr(word)}")
                logger.info(
                    f"[AIRPORT DEBUG] Function labels string: {repr(function_labels_str)}"
                )

            # Process each function label (split by comma)
            for function_label_abbr in function_labels_str.split(","):
                function_label = parse_function_label(function_label_abbr.strip())

                # Debug logging for 'airport'
                if word.lower() == "airport":
                    logger.info(
                        f"[AIRPORT DEBUG] Processing function_label_abbr: {repr(function_label_abbr)}"
                    )
                    logger.info(
                        f"[AIRPORT DEBUG] Parsed function_label: {repr(function_label)}"
                    )
                    logger.info(f"[AIRPORT DEBUG] Level to update: {repr(level)}")
                    logger.info(
                        f"[AIRPORT DEBUG] SQL query: UPDATE words SET level = {repr(level)} WHERE word = {repr(word)} AND functional_label = {repr(function_label)} RETURNING uuid"
                    )

                # Find matching word in database and update its level
                # Use direct connection management to ensure commit
                conn = db._get_connection()
                try:
                    cursor = conn.cursor()
                    cursor.execute(
                        "UPDATE words SET level = %s WHERE word = %s AND functional_label = %s RETURNING uuid",
                        (level, word, function_label),
                    )
                    result = cursor.fetchone()
                    conn.commit()  # Explicitly commit the transaction
                    cursor.close()
                except Exception as e:
                    conn.rollback()
                    conn.close()
                    raise e
                finally:
                    conn.close()

                if word.lower() == "airport":
                    logger.info(f"[AIRPORT DEBUG] Query result: {repr(result)}")

                if result:
                    updated_count += 1
                    logger.debug(f"Updated: {word} ({function_label}) -> {level}")
                else:
                    not_found_count += 1
                    not_found_words.append(f"{word} ({function_label})")
                    logger.debug(f"Not found: {word} ({function_label})")

                    # Extra debug for 'airport' - check if word exists at all
                    if word.lower() == "airport":
                        check_result = db.execute_fetchone(
                            "SELECT uuid, word, functional_label, level FROM words WHERE word = %s",
                            (word,),
                        )
                        logger.info(
                            f"[AIRPORT DEBUG] Word lookup in DB: {repr(check_result)}"
                        )

                        # Also check for case-insensitive match
                        check_result_ci = db.execute_fetchone(
                            "SELECT uuid, word, functional_label, level FROM words WHERE LOWER(word) = LOWER(%s)",
                            (word,),
                        )
                        logger.info(
                            f"[AIRPORT DEBUG] Case-insensitive word lookup: {repr(check_result_ci)}"
                        )

            # Update task progress
            if i % 100 == 0:
                self.update_state(
                    state="PROGRESS",
                    meta={
                        "current": i + 1,
                        "total": len(wordlist),
                        "updated": updated_count,
                        "not_found": not_found_count,
                    },
                )

        # Note: PostgresDictionary.execute_fetchone() auto-commits each UPDATE
        # No need to call db.commit() or db.close() since each query manages its own connection

        logger.info(
            f"Update complete: {updated_count} updated, {not_found_count} not found"
        )

        return {
            "status": "success",
            "words_processed": len(wordlist),
            "words_updated": updated_count,
            "words_not_found": not_found_count,
            "not_found_words": not_found_words[
                :50
            ],  # Limit to first 50 for readability
            "level": level,
            "message": f"Successfully updated {updated_count} words to level '{level}'",
        }

    except Exception as e:
        logger.error(f"Error updating word levels: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


# ===== Asset Generation Tasks =====


@app.task(
    name="scripts.celery_tasks.generate_word_audio_task", base=LoggingTask, bind=True
)
def generate_word_audio_task(
    self,
    word: str,
    uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
) -> Dict:
    """Generate audio for a word."""
    logger.info(f"Generating word audio: {word} ({uuid})")
    logger.info(f"[CELERY DEBUG] Word audio output_dir: {output_dir}")
    logger.info(f"[CELERY DEBUG] output_dir exists: {os.path.exists(output_dir)}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)
    logger.info(
        f"[CELERY DEBUG] Created/verified output_dir: {os.path.exists(output_dir)}"
    )
    #                generate_audio_via_xtts(word)
    result = generate_word_audio(word, uuid, output_dir, audio_model, audio_voice)
    logger.info(f"Word audio result: {result['status']}")

    if result.get("file"):
        logger.info(f"[CELERY DEBUG] Generated file: {result['file']}")
        logger.info(f"[CELERY DEBUG] File exists: {os.path.exists(result['file'])}")

    return result


# @app.task(
#     name="scripts.celery_tasks.generate_definition_audio_task",
#     base=LoggingTask,
#     bind=True,
# )
# def generate_definition_audio_task(
#     self,
#     definition: str,
#     uuid: str,
#     sid: int,
#     output_dir: str,
#     audio_model: str = "comfy-tts",
#     audio_voice: str = "alloy",
# ) -> Dict:
#     """Generate audio for a definition. Uses sid (shortdef.id) directly without variants."""
#     import time

#     start_time = time.time()

#     logger.info(f"Generating definition audio: {uuid}_{sid}")
#     result = generate_definition_audio(
#         definition, uuid, sid, output_dir, audio_model, audio_voice
#     )

#     elapsed_time = time.time() - start_time
#     result["elapsed_time"] = elapsed_time
#     logger.info(
#         f"Definition audio result: {result['status']} (took {elapsed_time:.2f}s)"
#     )

#     # Store timing in Redis for estimations
#     try:
#         from celery import current_app

#         redis_client = current_app.broker_connection().channel().client
#         redis_client.lpush("task_times:generate_definition_audio", elapsed_time)
#         redis_client.ltrim(
#             "task_times:generate_definition_audio", 0, 99
#         )  # Keep last 100
#     except Exception as e:
#         logger.debug(f"Could not store timing: {e}")

#     return result


# @app.task(
#     name="scripts.celery_tasks.generate_definition_image_task",
#     base=LoggingTask,
#     bind=True,
# )
# def generate_definition_image_task(
#     self,
#     definition: str,
#     uuid: str,
#     def_id: int,
#     output_dir: str,
#     word: str = "",
#     i: int = 0,
#     image_model: str = "gpt-image-1",
#     image_size: str = "vertical",
# ) -> Dict:
#     """Generate image for a definition."""
#     import time

#     start_time = time.time()

#     logger.info(f"Generating definition image: {uuid}_{def_id}_{i}")
#     result = generate_definition_image(
#         definition, uuid, def_id, output_dir, word, i, image_model, image_size
#     )

#     elapsed_time = time.time() - start_time
#     result["elapsed_time"] = elapsed_time
#     logger.info(
#         f"Definition image result: {result['status']} (took {elapsed_time:.2f}s)"
#     )

#     # Store timing in Redis for estimations
#     try:
#         from celery import current_app

#         redis_client = current_app.broker_connection().channel().client
#         redis_client.lpush("task_times:generate_definition_image", elapsed_time)
#         redis_client.ltrim(
#             "task_times:generate_definition_image", 0, 99
#         )  # Keep last 100
#     except Exception as e:
#         logger.debug(f"Could not store timing: {e}")

#     return result


# @app.task(
#     name="scripts.celery_tasks.generate_story_audio_task", base=LoggingTask, bind=True
# )
# def generate_story_audio_task(
#     self,
#     story_uuid: str,
#     output_dir: str,
#     audio_model: str = "comfy-tts",
#     audio_voice: str = "alloy",
# ) -> Dict:
#     """Generate audio for all paragraphs of a story."""
#     logger.info(f"Generating story audio: {story_uuid}")

#     from libs import asset_ops

#     result = asset_ops.generate_story_audio(
#         story_uuid, output_dir, audio_model, audio_voice
#     )

#     logger.info(
#         f"Story audio result: {result['status']} (generated={result['generated']}, skipped={result['skipped']}, errors={result['errors']})"
#     )
#     return result


# @app.task(
#     name="scripts.celery_tasks.generate_story_image_task", base=LoggingTask, bind=True
# )
# def generate_story_image_task(
#     self, story_uuid: str, story_text: str, output_dir: str
# ) -> Dict:
#     """Generate a cover image for a story using ComfyUI."""
#     logger.info(f"Generating story image: {story_uuid}")

#     try:
#         from libs.comfy import generate_image_via_comfy
#         from pathlib import Path

#         # Ensure output directory exists
#         Path(output_dir).mkdir(parents=True, exist_ok=True)

#         # Generate output filename
#         output_path = str(Path(output_dir) / f"story_{story_uuid}.png")

#         logger.info(f"Output path: {output_path}")

#         # Call ComfyUI to generate image
#         result = generate_image_via_comfy(
#             word=story_text[:100],  # Use first 100 chars as word/title
#             text=story_text,
#             output_path=output_path,
#         )

#         logger.info(f"Story image result: {result['status']}")

#         if result.get("file"):
#             logger.info(f"Generated story image: {result['file']}")

#         return result

#     except Exception as e:
#         logger.error(f"Error generating story image for {story_uuid}: {e}")
#         import traceback

#         logger.error(traceback.format_exc())
#         return {"status": "error", "story_uuid": story_uuid, "error": str(e)}


# @app.task(
#     name="scripts.celery_tasks.delete_story_assets_task", base=LoggingTask, bind=True
# )
# def delete_story_assets_task(self, story_uuid: str) -> Dict:
#     """Delete all audio assets for a story."""
#     logger.info(f"Deleting story assets: {story_uuid}")

#     try:
#         # Get asset directory from environment
#         asset_dir = os.getenv(
#             "ASSET_DIRECTORY",
#             os.path.join(
#                 os.getenv("STORAGE_DIRECTORY", str(Path(__file__).parent.parent)),
#                 "assets_hires",
#             ),
#         )
#         audio_dir = os.path.join(asset_dir, "audio")

#         logger.info(f"Asset directory: {asset_dir}")
#         logger.info(f"Audio directory: {audio_dir}")

#         if not os.path.exists(audio_dir):
#             logger.warning(f"Audio directory does not exist: {audio_dir}")
#             return {
#                 "status": "success",
#                 "story_uuid": story_uuid,
#                 "deleted_files": 0,
#                 "message": "Audio directory does not exist",
#             }

#         # Find all story audio files matching pattern: story_{uuid}_*.aac
#         import glob

#         pattern = os.path.join(audio_dir, f"story_{story_uuid}_*.aac")
#         story_files = glob.glob(pattern)

#         logger.info(f"Found {len(story_files)} story audio files to delete")

#         deleted_count = 0
#         errors = []

#         for file_path in story_files:
#             try:
#                 os.remove(file_path)
#                 filename = os.path.basename(file_path)
#                 logger.info(f"Deleted story audio file: {filename}")
#                 deleted_count += 1
#             except Exception as e:
#                 error_msg = f"Failed to delete {file_path}: {e}"
#                 logger.error(error_msg)
#                 errors.append(error_msg)

#         result = {
#             "status": "success",
#             "story_uuid": story_uuid,
#             "deleted_files": deleted_count,
#             "errors": errors,
#         }

#         logger.info(f"Story asset deletion complete: {deleted_count} files deleted")
#         return result

#     except Exception as e:
#         logger.error(f"Error deleting story assets for {story_uuid}: {e}")
#         import traceback

#         logger.error(traceback.format_exc())
#         return {"status": "error", "story_uuid": story_uuid, "error": str(e)}


# @app.task(name="scripts.celery_tasks.generate_all_assets", base=LoggingTask, bind=True)
# def generate_all_assets(
#     self,
#     output_dir: str,
#     generate_audio: bool = True,
#     generate_images: bool = True,
#     generate_story_audio: bool = True,
#     audio_model: str = "comfy-tts",
#     audio_voice: str = "alloy",
#     image_model: str = "gpt-image-1",
#     image_size: str = "vertical",
#     limit: int = 0,
#     dry_run: bool = False,
# ) -> Dict:
#     """
#     Generate all assets for all words in database.

#     This is a thin wrapper around asset_orchestration.orchestrate_asset_generation().
#     The orchestration module handles all CPU logic; this task just provides
#     the Celery task interface and progress tracking.

#     Args:
#         limit: Number of words to process (0 = unlimited)
#         dry_run: If True, only plan without executing

#     Returns:
#         Dict with overall results
#     """
#     from libs.asset_orchestration import orchestrate_asset_generation

#     # Progress callback that updates Celery task state
#     def progress_callback(current, total, word):
#         self.update_state(
#             state="PROGRESS",
#             meta={"current": current, "total": total, "word": word},
#         )
#         logger.info(f"Progress: {current:6}/{total:6} - {word:<20}")

#     # Task callbacks for dispatching GPU tasks
#     task_callbacks = {
#         "generate_word_audio_task": generate_word_audio_task,
#         "generate_definition_audio_task": generate_definition_audio_task,
#         "generate_definition_image_task": generate_definition_image_task,
#         "generate_story_audio_task": generate_story_audio_task,
#     }

#     # Call orchestration library
#     result_dict = orchestrate_asset_generation(
#         output_dir=output_dir,
#         generate_audio=generate_audio,
#         generate_images=generate_images,
#         generate_story_audio=generate_story_audio,
#         audio_model=audio_model,
#         audio_voice=audio_voice,
#         image_model=image_model,
#         image_size=image_size,
#         limit=limit,
#         dry_run=dry_run,
#         task_callbacks=task_callbacks,
#         progress_callback=progress_callback,
#     )

#     # Save dry run results to file
#     if dry_run:
#         dry_run_file = LOGS_DIR / "dry_run.json"
#         try:
#             with open(dry_run_file, "w") as f:
#                 json.dump(result_dict, f, indent=2)
#             logger.info(f"Dry run results saved to {dry_run_file}")
#         except Exception as e:
#             logger.error(f"Failed to save dry run results: {e}")

#     return result_dict


# ===== Packaging Tasks =====


# @app.task(name="scripts.celery_tasks.package_asset_group", base=LoggingTask, bind=True)
# def package_asset_group(self, letter: str, asset_dir: str, package_dir: str) -> Dict:
#     """
#     Package all assets for a specific letter group (a-f, 0-9).
#     Finds hires files matching the letter pattern, encodes them, and packages them.
#     Does NOT write to external_assets table - that table is deprecated.

#     Args:
#         letter: Single character (a-f, 0-9) to filter files by UUID first letter
#         asset_dir: Directory containing hires assets (expects audio/ and image/ subdirs)
#         package_dir: Directory for output package files

#     Returns:
#         Dict with packaging results
#     """
#     # Setup letter-specific log file
#     letter_log_file = LOGS_DIR / f"{letter}.txt"
#     file_handler = logging.FileHandler(letter_log_file)
#     file_handler.setFormatter(
#         logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
#     )
#     logger.addHandler(file_handler)

#     try:
#         logger.info(f"Starting asset packaging for letter group: {letter}")

#         # Discover files for this letter
#         files_to_process = discover_files_for_letter(letter, asset_dir)

#         # Define progress callback
#         def progress_callback(current, total, meta):
#             self.update_state(
#                 state="PROGRESS",
#                 meta={
#                     "letter": letter,
#                     "current": current,
#                     "total": total,
#                     **meta,
#                 },
#             )

#         # Process packaging batch
#         result = process_packaging_batch(
#             files_to_process=files_to_process,
#             asset_dir=asset_dir,
#             package_dir=package_dir,
#             letter=letter,
#             encode_audio_fn=encode_and_package_audio,
#             encode_image_fn=encode_and_package_image,
#             progress_callback=progress_callback,
#         )

#         return result

#     finally:
#         # Remove the letter-specific log handler
#         logger.removeHandler(file_handler)


@app.task(
    name="scripts.celery_tasks.encode_and_package_audio", base=LoggingTask, bind=True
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


@app.task(
    name="scripts.celery_tasks.encode_and_package_image", base=LoggingTask, bind=True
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


@app.task(name="scripts.celery_tasks.relocate_files", base=LoggingTask, bind=True)
def relocate_files(self, asset_dir: str) -> Dict:
    """
    Relocate files in asset directory into organized subdirectories.
    Thin wrapper around file_operations.relocate_asset_files().
    """
    from libs.file_operations import relocate_asset_files

    return relocate_asset_files(asset_dir)


@app.task(
    name="scripts.celery_tasks.delete_conceptual_images", base=LoggingTask, bind=True
)
def delete_conceptual_images(self, asset_dir: str) -> Dict:
    """
    Delete image assets where functional_label is NOT 'noun' or 'verb'.
    These are conceptual images (for adjectives, adverbs, etc.) that shouldn't have visual representations.

    Args:
        asset_dir: Directory containing image assets

    Returns:
        Dict with deletion results
    """
    logger.info("Starting deletion of conceptual images (non-noun/verb)")

    try:
        # Import dictionary at runtime
        from libs.dictionary import Dictionary
        import redis as redis_module

        # Setup Redis for cache invalidation
        redis_client = None
        try:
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
            redis_client.ping()
        except Exception as e:
            logger.warning(f"Redis not available for cache invalidation: {e}")
            redis_client = None

        db = PostgresDictionary()

        # Get all definitions with words, filtering for non-noun/verb
        all_definitions = db.get_all_definitions_with_words()

        # Filter to only non-noun and non-verb entries
        conceptual_defs = [
            d for d in all_definitions if d["functional_label"] not in ["noun", "verb"]
        ]

        logger.info(
            f"Found {len(conceptual_defs)} definitions with non-noun/verb functional labels"
        )

        deleted_files = 0
        deleted_db_records = 0
        errors = []

        for i, defn in enumerate(conceptual_defs):
            uuid = defn["uuid"]
            def_id = defn["def_id"]
            word = defn["word"]
            functional_label = defn["functional_label"]

            # Check for image files matching this definition (both variants: 0 and 1)
            for variant in range(2):
                # Pattern: image_{uuid}_{def_id}_{variant}.{ext}
                for ext in ["png", "jpg", "heic"]:
                    filename = f"image_{uuid}_{def_id}_{variant}.{ext}"
                    file_path = Path(asset_dir) / filename

                    if file_path.exists():
                        try:
                            # Delete the file
                            file_path.unlink()
                            deleted_files += 1
                            logger.info(
                                f"Deleted file: {filename} (word={word}, label={functional_label})"
                            )

                            # Delete from Redis cache
                            if redis_client:
                                try:
                                    redis_client.srem("moderator:images:all", filename)
                                except Exception as e:
                                    logger.warning(
                                        f"Failed to remove from Redis cache: {e}"
                                    )

                        except Exception as e:
                            error_msg = f"Failed to delete {filename}: {e}"
                            logger.error(error_msg)
                            errors.append(error_msg)

                # Delete from database (variant is combined with def_id in sid: sid = def_id * 100 + variant)
                # try:
                #     sid = def_id * 100 + variant
                #     db.delete_asset(uuid, 'image', sid)
                #     deleted_db_records += 1
                #     logger.debug(f"Deleted DB record: uuid={uuid}, assetgroup=image, sid={sid}")
                # except Exception as e:
                #     error_msg = f"Failed to delete DB record for {word} (uuid={uuid}, sid={sid}): {e}"
                #     logger.error(error_msg)
                #     errors.append(error_msg)

            # Update progress
            if i % 100 == 0:
                self.update_state(
                    state="PROGRESS",
                    meta={
                        "current": i + 1,
                        "total": len(conceptual_defs),
                        "deleted_files": deleted_files,
                        "deleted_db_records": deleted_db_records,
                    },
                )

        db.close()

        logger.info(
            f"Deletion complete: {deleted_files} files, {deleted_db_records} DB records"
        )

        return {
            "status": "success",
            "definitions_processed": len(conceptual_defs),
            "deleted_files": deleted_files,
            "deleted_db_records": deleted_db_records,
            "errors": errors[:100],  # Limit error list to first 100
        }

    except Exception as e:
        logger.error(f"Error in delete_conceptual_images: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(name="scripts.celery_tasks.package_all_assets", base=LoggingTask, bind=True)
def package_all_assets(self, db_path: str, asset_dir: str, package_dir: str) -> Dict:
    """
    Package all assets by launching 16 parallel tasks for letter groups [a-f, 0-9].
    After all packaging tasks complete, automatically triggers bundle creation.
    Returns task IDs immediately - caller must poll for completion.
    Does NOT use external_assets table - that table is deprecated.

    Returns:
        Dict with task IDs for each letter group
    """
    import glob
    import json
    import time
    from celery import chord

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
    export_task = app.signature("scripts.celery_tasks.export_database_tables")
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


@app.task(name="scripts.celery_tasks.clean_packages", base=LoggingTask, bind=True)
def clean_packages(self, asset_dir: str, package_dir: str) -> Dict:
    """
    Clean up packaging artifacts:
    - Delete all package* files in asset_dir
    - Delete db.sqlite in asset_dir
    - Delete all files in asset_dir/temp/*

    Args:
        asset_dir: Base asset directory (e.g., 'assets')
        package_dir: Package directory to clean

    Returns:
        Dict with cleanup results
    """
    import glob
    import shutil

    logger.info(f"Starting package cleanup in {asset_dir}")

    results = {
        "package_files_deleted": 0,
        "db_deleted": False,
        "temp_files_deleted": 0,
        "errors": [],
    }

    try:
        # Delete package* files in asset_dir
        package_pattern = os.path.join(asset_dir, "package*")
        for package_file in glob.glob(package_pattern):
            try:
                if os.path.isfile(package_file):
                    os.remove(package_file)
                    results["package_files_deleted"] += 1
                    logger.info(f"Deleted package file: {package_file}")
            except Exception as e:
                error_msg = f"Failed to delete {package_file}: {e}"
                logger.error(error_msg)
                results["errors"].append(error_msg)

        # Delete db.sqlite in asset_dir
        db_sqlite_path = os.path.join(asset_dir, "db.sqlite")
        if os.path.exists(db_sqlite_path):
            try:
                os.remove(db_sqlite_path)
                results["db_deleted"] = True
                logger.info(f"Deleted db.sqlite: {db_sqlite_path}")
            except Exception as e:
                error_msg = f"Failed to delete db.sqlite: {e}"
                logger.error(error_msg)
                results["errors"].append(error_msg)

        # Delete all files in asset_dir/temp/*
        temp_dir = os.path.join(asset_dir, "temp")
        if os.path.exists(temp_dir):
            # Recursively delete all subdirectories and files in temp/
            for item in os.listdir(temp_dir):
                item_path = os.path.join(temp_dir, item)
                try:
                    if os.path.isfile(item_path):
                        os.remove(item_path)
                        results["temp_files_deleted"] += 1
                    elif os.path.isdir(item_path):
                        # Count files before deletion
                        for root, dirs, files in os.walk(item_path):
                            results["temp_files_deleted"] += len(files)
                        shutil.rmtree(item_path)
                    logger.debug(f"Deleted temp item: {item_path}")
                except Exception as e:
                    error_msg = f"Failed to delete {item_path}: {e}"
                    logger.error(error_msg)
                    results["errors"].append(error_msg)

        # Also clean package_dir if specified
        if package_dir and os.path.exists(package_dir):
            for package_file in os.listdir(package_dir):
                file_path = os.path.join(package_dir, package_file)
                try:
                    if os.path.isfile(file_path):
                        os.remove(file_path)
                        results["package_files_deleted"] += 1
                        logger.info(f"Deleted package file: {file_path}")
                except Exception as e:
                    error_msg = f"Failed to delete {file_path}: {e}"
                    logger.error(error_msg)
                    results["errors"].append(error_msg)

        logger.info(f"Package cleanup complete: {results}")

        return {"status": "success", **results}

    except Exception as e:
        logger.error(f"Error in clean_packages: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(name="scripts.celery_tasks.delete_word_audio", base=LoggingTask, bind=True)
def delete_word_audio(self, asset_dir: str) -> Dict:
    """
    Delete all word audio files (word_*.aac) from the asset directory.
    Uses Redis cache to track deleted files.

    Args:
        asset_dir: Directory containing audio assets

    Returns:
        Dict with deletion results
    """
    import glob
    import redis as redis_module

    logger.info(f"Starting deletion of word audio files in {asset_dir}")
    scan_asset_directory_to_redis(asset_dir, False)
    all_files = get_cached_assets()

    results = {
        "files_deleted": 0,
        "bytes_freed": 0,
        "errors": [],
    }

    try:
        # Find all word_*.aac files in asset_dir and subdirectories
        for file in all_files:
            if file.endswith(".aac") and (
                file.startswith("word_") or file.startswith("shortdef_")
            ):
                file_path = Path(asset_dir) / "audio" / file
                if file_path.exists():
                    try:
                        file_size = os.path.getsize(file_path)
                        os.remove(file_path)
                        results["files_deleted"] += 1
                        results["bytes_freed"] += file_size
                        logger.info(f"Deleted: {file_path} ({file_size} bytes)")
                    except Exception as e:
                        error_msg = f"Failed to delete {file_path}: {e}"
                        logger.error(error_msg)
                        results["errors"].append(error_msg)

        return {"status": "success"}

    except Exception as e:
        logger.error(f"Error in delete_word_audio: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(
    name="scripts.celery_tasks.export_database_tables", base=LoggingTask, bind=True
)
def export_database_tables(self) -> Dict:
    """
    Export PostgreSQL database to three SQLite files: worddb.sqlite, storydb.sqlite, testdb.sqlite.
    Creates databases in a temporary location and moves them to assets_dir after completion.


    Returns:
        Dict with export results
    """
    import tempfile
    import shutil
    from pathlib import Path
    import sys

    # Add scripts directory to path for imports
    scripts_dir = Path(__file__).parent
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))

    # Setup export-specific log file
    export_log_file = LOGS_DIR / "export_db.txt"
    file_handler = logging.FileHandler(export_log_file)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    )
    logger.addHandler(file_handler)

    try:
        # Get PostgreSQL connection string
        pg_conn_str = os.getenv("POSTGRES_CONNECTION") or os.getenv("POSTGRES_CONN")
        if not pg_conn_str:
            error_msg = "POSTGRES_CONNECTION environment variable not set"
            logger.error(error_msg)
            return {"status": "error", "error": error_msg}

        # Determine output directory: STORAGE_DIRECTORY/assets/
        storage_dir = os.getenv("STORAGE_DIRECTORY", str(Path(__file__).parent.parent))
        assets_dir = os.path.join(storage_dir, "assets")
        os.makedirs(assets_dir, exist_ok=True)

        # Create temporary directory for all exports
        temp_dir = tempfile.mkdtemp()
        logger.info(f"Created temporary directory: {temp_dir}")

        # Import conversion functions
        from convert_postgres_to_sqlite import (
            convert_word_database,
            convert_story_database,
            convert_test_database,
        )

        results = {"status": "success", "databases": {}}

        try:
            # Export word database
            logger.info("=" * 60)
            logger.info("Exporting word database...")
            logger.info("=" * 60)
            temp_word_path = os.path.join(temp_dir, "worddb.sqlite")
            word_success = convert_word_database(
                postgres_conn=pg_conn_str, sqlite_path=temp_word_path, batch_size=1000
            )

            if word_success:
                # Move to final location
                final_word_path = os.path.join(assets_dir, "worddb.sqlite")
                if os.path.exists(final_word_path):
                    os.remove(final_word_path)
                    logger.info(f"Removed existing {final_word_path}")

                shutil.move(temp_word_path, final_word_path)
                word_size = os.path.getsize(final_word_path)
                logger.info(
                    f"Moved worddb.sqlite to {final_word_path} ({word_size:,} bytes)"
                )

                results["databases"]["worddb"] = {
                    "status": "success",
                    "path": final_word_path,
                    "size": word_size,
                }
            else:
                results["databases"]["worddb"] = {
                    "status": "failed",
                    "error": "Conversion returned False",
                }
                logger.error("Word database conversion failed")

            # Export story database
            logger.info("=" * 60)
            logger.info("Exporting story database...")
            logger.info("=" * 60)
            temp_story_path = os.path.join(temp_dir, "storydb.sqlite")
            story_success = convert_story_database(
                postgres_conn=pg_conn_str, sqlite_path=temp_story_path, batch_size=1000
            )

            if story_success:
                # Move to final location
                final_story_path = os.path.join(assets_dir, "storydb.sqlite")
                if os.path.exists(final_story_path):
                    os.remove(final_story_path)
                    logger.info(f"Removed existing {final_story_path}")

                shutil.move(temp_story_path, final_story_path)
                story_size = os.path.getsize(final_story_path)
                logger.info(
                    f"Moved storydb.sqlite to {final_story_path} ({story_size:,} bytes)"
                )

                results["databases"]["storydb"] = {
                    "status": "success",
                    "path": final_story_path,
                    "size": story_size,
                }
            else:
                results["databases"]["storydb"] = {
                    "status": "failed",
                    "error": "Conversion returned False",
                }
                logger.error("Story database conversion failed")

            # Export test database
            logger.info("=" * 60)
            logger.info("Exporting test database...")
            logger.info("=" * 60)
            temp_test_path = os.path.join(temp_dir, "testdb.sqlite")
            test_success = convert_test_database(
                postgres_conn=pg_conn_str, sqlite_path=temp_test_path, batch_size=1000
            )

            if test_success:
                # Move to final location
                final_test_path = os.path.join(assets_dir, "testdb.sqlite")
                if os.path.exists(final_test_path):
                    os.remove(final_test_path)
                    logger.info(f"Removed existing {final_test_path}")

                shutil.move(temp_test_path, final_test_path)
                test_size = os.path.getsize(final_test_path)
                logger.info(
                    f"Moved testdb.sqlite to {final_test_path} ({test_size:,} bytes)"
                )

                results["databases"]["testdb"] = {
                    "status": "success",
                    "path": final_test_path,
                    "size": test_size,
                }
            else:
                results["databases"]["testdb"] = {
                    "status": "failed",
                    "error": "Conversion returned False",
                }
                logger.error("Test database conversion failed")

            # Check if any database failed
            failed_dbs = [
                db
                for db, info in results["databases"].items()
                if info["status"] == "failed"
            ]
            if failed_dbs:
                results["status"] = "partial"
                results["failed_databases"] = failed_dbs
                logger.warning(f"Some databases failed to export: {failed_dbs}")
            else:
                logger.info("All databases exported successfully!")

            return results

        except Exception as e:
            logger.error(f"Error during database export: {e}", exc_info=True)
            return {"status": "error", "error": str(e)}
        finally:
            # Clean up temporary directory
            try:
                shutil.rmtree(temp_dir)
                logger.info(f"Cleaned up temporary directory: {temp_dir}")
            except Exception as cleanup_error:
                logger.warning(f"Could not clean up temp directory: {cleanup_error}")

    finally:
        # Remove the export-specific log handler
        logger.removeHandler(file_handler)


@app.task(name="scripts.celery_tasks.rename_image_variant", base=LoggingTask, bind=True)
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
        import redis as redis_module

        # Setup Redis for cache updates
        redis_client = None
        try:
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
                        f"[RENAME_VARIANT] Invalid Redis port/db: port={redis_port}, db={redis_db}, using defaults"
                    )
                    port_int = 6379
                    db_int = 0

                redis_client = redis_module.Redis(
                    host=redis_host, port=port_int, db=db_int, decode_responses=True
                )
            redis_client.ping()
        except Exception as e:
            logger.warning(
                f"[RENAME_VARIANT] Redis not available for cache updates: {e}"
            )
            redis_client = None

        # Call library function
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


@app.task(name="scripts.celery_tasks.create_bundle_task", base=LoggingTask, bind=True)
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


@app.task(
    name="scripts.celery_tasks.collect_definitions_with_images_task",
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
) -> Dict[str, any]:
    """Collect definitions that have images from the database and Redis cache (or filesystem fallback).

    This is the async version of the moderator API endpoint.
    """
    from libs.sqlite_dictionary import Flags
    from scripts.moderator import (
        get_redis_client,
        list_images_for,
        REDIS_ASSETS_KEY,
    )
    import time
    import re

    overall_start = time.time()

    logger.info(
        f"[COLLECT_DEFINITIONS] Starting collection: asset_dir={asset_dir}, starting_letter={starting_letter}, level={level}, function_label={function_label}, min_score={min_score}, page={page}, limit={limit}"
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
                f"[COLLECT_DEFINITIONS] Redis cache empty, scanning asset directory..."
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
            f"[COLLECT_DEFINITIONS] Redis not available, will use filesystem fallback"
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
        moderation_queries = []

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
                    f"[COLLECT_DEFINITIONS] Error fetching moderation results: {e}"
                )
                moderation_results = {}

            # Assign moderation results to each row's images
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

        lookup_time = time.time() - lookup_start
        total_time = time.time() - overall_start

        logger.info(
            f"[COLLECT_DEFINITIONS] Image lookups: {lookup_count} definitions checked, {image_found_count} with images, took {lookup_time:.4f}s ({ 'Redis' if using_redis else 'filesystem'})"
        )
        logger.info(
            f"[COLLECT_DEFINITIONS] Total time: {total_time:.4f}s (count_query={count_query_time:.4f}s, query={query_time:.4f}s, lookups={lookup_time:.4f}s)"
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


# Expose celery app for CLI
celery_app = app

# Import automod to register its tasks with Celery
# This must be after celery_app is created to avoid circular imports
# The automod module imports 'app' from this module, so we import it after 'app' exists
import automod  # noqa: F401
