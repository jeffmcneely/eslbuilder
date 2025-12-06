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
from libs.asset_ops import (
    generate_word_audio,
    generate_definition_audio,
    generate_definition_image,
)
from libs.package_ops import encode_audio_file, encode_image_file, add_file_to_package
from libs.dictionary import Dictionary
from libs.pg_dictionary import PostgresDictionary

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


@app.task(base=LoggingTask, bind=True)
def model_loader(self):
    """
    Load NeMo Canary ASR model from HuggingFace on worker startup.
    Uses PostgreSQL advisory lock for coordination across multiple workers.

    Downloads model to STORAGE_DIRECTORY/models/nemo (~2.5GB) and copies to ~/.cache/nemo/
    for NeMo to discover.
    """
    import shutil
    import psycopg2
    from huggingface_hub import snapshot_download

    logger.info("[model_loader] Starting NeMo model loading process")

    # Get configuration
    storage_dir = os.getenv("STORAGE_DIRECTORY", "/data/honeyspeak")
    model_repo = os.getenv("LLM_REPO_NEMO", "nvidia/canary-qwen-2.5b")
    hf_token = os.getenv("HF_TOKEN", None)

    # Clean up repo URL if it includes /tree/main
    if "/tree/main" in model_repo:
        model_repo = model_repo.split("/tree/main")[0]

    model_cache_dir = Path(storage_dir) / "models" / "nemo"
    nemo_cache_dir = Path.home() / ".cache" / "nemo"

    # Get PostgreSQL connection for advisory lock
    pg_conn_string = os.getenv("POSTGRES_CONNECTION")
    if not pg_conn_string:
        logger.error("[model_loader] POSTGRES_CONNECTION not set, cannot acquire lock")
        return {"status": "error", "error": "POSTGRES_CONNECTION not set"}

    conn = None
    try:
        # Connect to PostgreSQL and acquire advisory lock
        conn = psycopg2.connect(pg_conn_string)
        cursor = conn.cursor()

        logger.info("[model_loader] Acquiring PostgreSQL advisory lock (999998)")
        cursor.execute("SELECT pg_advisory_lock(999998)")

        try:
            # Create model cache directory
            model_cache_dir.mkdir(parents=True, exist_ok=True)
            logger.info(
                f"[model_loader] Created/verified model cache dir: {model_cache_dir}"
            )

            # Check if model is already downloaded to shared storage
            model_files = list(model_cache_dir.glob("*.nemo"))
            if not model_files:
                logger.info(f"[model_loader] Downloading model from {model_repo}")
                try:
                    snapshot_download(
                        repo_id=model_repo,
                        token=hf_token,
                        local_dir=str(model_cache_dir),
                        local_dir_use_symlinks=False,
                    )
                    logger.info(f"[model_loader] Model downloaded to {model_cache_dir}")
                except Exception as e:
                    logger.error(f"[model_loader] Failed to download model: {e}")
                    raise
            else:
                logger.info(f"[model_loader] Model already exists in {model_cache_dir}")

            # Check if model is in ~/.cache/nemo/, copy if not
            nemo_cache_files = (
                list(nemo_cache_dir.glob("*.nemo")) if nemo_cache_dir.exists() else []
            )
            if not nemo_cache_files:
                logger.info(f"[model_loader] Copying model to {nemo_cache_dir}")
                nemo_cache_dir.mkdir(parents=True, exist_ok=True)

                # Copy all files from model_cache_dir to nemo_cache_dir
                for item in model_cache_dir.iterdir():
                    dest = nemo_cache_dir / item.name
                    if item.is_file():
                        shutil.copy2(item, dest)
                        logger.debug(f"[model_loader] Copied {item.name}")
                    elif item.is_dir():
                        if dest.exists():
                            shutil.rmtree(dest)
                        shutil.copytree(item, dest)
                        logger.debug(f"[model_loader] Copied directory {item.name}")

                logger.info(f"[model_loader] Model copied to {nemo_cache_dir}")
            else:
                logger.info(f"[model_loader] Model already exists in {nemo_cache_dir}")

            logger.info("[model_loader] Model loading complete")
            return {
                "status": "success",
                "model_cache_dir": str(model_cache_dir),
                "nemo_cache_dir": str(nemo_cache_dir),
            }

        finally:
            # Always release the advisory lock
            logger.info("[model_loader] Releasing PostgreSQL advisory lock (999998)")
            cursor.execute("SELECT pg_advisory_unlock(999998)")
            cursor.close()

    except Exception as e:
        logger.error(f"[model_loader] Exception: {e}")
        import traceback

        logger.error(f"[model_loader] Traceback: {traceback.format_exc()}")
        return {"status": "error", "error": str(e)}
    finally:
        if conn:
            conn.close()


@app.on_after_finalize.connect
def setup_model_loader(sender, **kwargs):
    """Hook to run model_loader when Celery worker starts."""
    logger.info("[setup_model_loader] Celery worker finalized")
    # Disabled: Let NeMo download model on first use instead
    # model_loader.delay()


# ===== Dictionary Tasks =====


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
def delete_sx_assets(self) -> Dict:
    """
    Delete all audio and image assets with 'sx' tag in definitions.
    Used to clean up assets generated with invalid prompts.

    Returns:
        Dict with deletion results
    """
    logger.info("Deleting all assets with 'sx' tag in definitions")

    try:
        db = PostgresDictionary()
        STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY")
        asset_dir = Path(STORAGE_DIRECTORY) / "assets_hires"

        scan_asset_directory_to_redis(asset_dir, save_subdirectories=True)
        asset_list = get_cached_assets()
        # Find all shortdef entries with 'sx' tag
        sx_entries = db.execute_fetchall(
            "SELECT uuid, id FROM shortdef WHERE definition LIKE %s", ("%{sx%",)
        )

        logger.info(f"Found {len(sx_entries)} shortdef entries with 'sx' tag")

        deleted_files = 0
        errors = []
        filenames = []
        for uuid, sid in sx_entries:
            for group in ["shortdef", "image"]:
                if group == "shortdef":
                    filename = Path("audio") / f"shortdef_{uuid}_{sid}.aac"
                    if filename in asset_list:
                        filenames.append(filename)
                else:
                    for variant in [0, 1]:
                        filename = Path("image") / f"image_{uuid}_{sid}_{variant}.png"
                        if filename in asset_list:
                            filenames.append(filename)

        for filename in filenames:
            try:
                path = Path(filename)
                path.unlink()  # deletes the file
                deleted_files += 1
            except FileNotFoundError:
                print(f"{filename} does not exist.")
            except PermissionError:
                print(f"{filename} - Not allowed to delete this file.")

                logger.info(f"Deleted {filename}")
            except Exception as e:
                error_msg = f"Failed to delete assets for {filename}: {e}"
                logger.error(error_msg)

        return {
            "status": "success",
            "entries_processed": len(sx_entries),
            "total_files_deleted": deleted_files,
            "errors": errors,
        }

    except Exception as e:
        logger.error(f"Error deleting 'sx' assets: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(base=LoggingTask, bind=True)
def mark_all_words_unknown(self) -> Dict:
    """
    Mark all words in the database as level='z1'.
    This is a migration task to reset corrupt level data.

    Args:

    Returns:
        Dict with update results
    """
    logger.info("Marking all words as level='z1'")

    try:
        db = PostgresDictionary()

        # Get count before update
        word_count = db.get_word_count()

        # Update all words to unknown level - PostgreSQL execute_fetchone auto-commits
        # Use execute() instead of execute_fetchone() since UPDATE doesn't return results without RETURNING
        cursor = db._get_connection().cursor()
        cursor.execute("UPDATE words SET level = %s", ("z1",))
        rows_affected = cursor.rowcount
        cursor.connection.commit()
        cursor.close()

        logger.info(
            f"Marked {rows_affected} words as 'z1' (total words in DB: {word_count})"
        )

        return {
            "status": "success",
            "words_updated": rows_affected,
            "total_words": word_count,
            "message": f"Successfully marked {rows_affected} words as 'z1'",
        }

    except Exception as e:
        logger.error(f"Error marking words as unknown: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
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

    result = generate_word_audio(word, uuid, output_dir, audio_model, audio_voice)
    logger.info(f"Word audio result: {result['status']}")

    if result.get("file"):
        logger.info(f"[CELERY DEBUG] Generated file: {result['file']}")
        logger.info(f"[CELERY DEBUG] File exists: {os.path.exists(result['file'])}")

    return result


@app.task(base=LoggingTask, bind=True)
def generate_definition_audio_task(
    self,
    definition: str,
    uuid: str,
    sid: int,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
) -> Dict:
    """Generate audio for a definition. Uses sid (shortdef.id) directly without variants."""
    import time

    start_time = time.time()

    logger.info(f"Generating definition audio: {uuid}_{sid}")
    result = generate_definition_audio(
        definition, uuid, sid, output_dir, audio_model, audio_voice
    )

    elapsed_time = time.time() - start_time
    result["elapsed_time"] = elapsed_time
    logger.info(
        f"Definition audio result: {result['status']} (took {elapsed_time:.2f}s)"
    )

    # Store timing in Redis for estimations
    try:
        from celery import current_app

        redis_client = current_app.broker_connection().channel().client
        redis_client.lpush("task_times:generate_definition_audio", elapsed_time)
        redis_client.ltrim(
            "task_times:generate_definition_audio", 0, 99
        )  # Keep last 100
    except Exception as e:
        logger.debug(f"Could not store timing: {e}")

    return result


@app.task(base=LoggingTask, bind=True)
def generate_definition_image_task(
    self,
    definition: str,
    uuid: str,
    def_id: int,
    output_dir: str,
    word: str = "",
    i: int = 0,
    image_model: str = "gpt-image-1",
    image_size: str = "vertical",
) -> Dict:
    """Generate image for a definition."""
    import time

    start_time = time.time()

    logger.info(f"Generating definition image: {uuid}_{def_id}_{i}")
    result = generate_definition_image(
        definition, uuid, def_id, output_dir, word, i, image_model, image_size
    )

    elapsed_time = time.time() - start_time
    result["elapsed_time"] = elapsed_time
    logger.info(
        f"Definition image result: {result['status']} (took {elapsed_time:.2f}s)"
    )

    # Store timing in Redis for estimations
    try:
        from celery import current_app

        redis_client = current_app.broker_connection().channel().client
        redis_client.lpush("task_times:generate_definition_image", elapsed_time)
        redis_client.ltrim(
            "task_times:generate_definition_image", 0, 99
        )  # Keep last 100
    except Exception as e:
        logger.debug(f"Could not store timing: {e}")

    return result


@app.task(base=LoggingTask, bind=True)
def generate_story_audio_task(
    self,
    story_uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
) -> Dict:
    """Generate audio for all paragraphs of a story."""
    logger.info(f"Generating story audio: {story_uuid}")

    from libs import asset_ops

    result = asset_ops.generate_story_audio(
        story_uuid, output_dir, audio_model, audio_voice
    )

    logger.info(
        f"Story audio result: {result['status']} (generated={result['generated']}, skipped={result['skipped']}, errors={result['errors']})"
    )
    return result


@app.task(base=LoggingTask, bind=True)
def generate_story_image_task(
    self, story_uuid: str, story_text: str, output_dir: str
) -> Dict:
    """Generate a cover image for a story using ComfyUI."""
    logger.info(f"Generating story image: {story_uuid}")

    try:
        from libs.comfy import generate_image_via_comfy
        from pathlib import Path

        # Ensure output directory exists
        Path(output_dir).mkdir(parents=True, exist_ok=True)

        # Generate output filename
        output_path = str(Path(output_dir) / f"story_{story_uuid}.png")

        logger.info(f"Output path: {output_path}")

        # Call ComfyUI to generate image
        result = generate_image_via_comfy(
            word=story_text[:100],  # Use first 100 chars as word/title
            text=story_text,
            output_path=output_path,
        )

        logger.info(f"Story image result: {result['status']}")

        if result.get("file"):
            logger.info(f"Generated story image: {result['file']}")

        return result

    except Exception as e:
        logger.error(f"Error generating story image for {story_uuid}: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "story_uuid": story_uuid, "error": str(e)}


@app.task(base=LoggingTask, bind=True)
def delete_story_assets_task(self, story_uuid: str) -> Dict:
    """Delete all audio assets for a story."""
    logger.info(f"Deleting story assets: {story_uuid}")

    try:
        # Get asset directory from environment
        asset_dir = os.getenv(
            "ASSET_DIRECTORY",
            os.path.join(
                os.getenv("STORAGE_DIRECTORY", str(Path(__file__).parent.parent)),
                "assets_hires",
            ),
        )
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


@app.task(base=LoggingTask, bind=True)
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

    Args:
        limit: Number of words to process (0 = unlimited)

    Returns:
        Dict with overall results
    """
    logger.info("Starting asset generation for all words")
    logger.info(f"Generate audio: {generate_audio}, Generate images: {generate_images}")

    db = PostgresDictionary()
    words = db.get_all_words()

    # Apply limit if specified
    total_words = len(words)
    if limit > 0 and limit < total_words:
        words = words[:limit]
        logger.info(f"Limited to {limit} words (total available: {total_words})")

    logger.info(f"Processing {len(words)} words")

    # Create output directory
    logger.info(f"[CELERY DEBUG] Creating output directory: {output_dir}")
    logger.info(f"[CELERY DEBUG] output_dir is absolute: {os.path.isabs(output_dir)}")
    Path(output_dir).mkdir(exist_ok=True, parents=True)
    logger.info(f"[CELERY DEBUG] Output directory exists: {Path(output_dir).exists()}")
    logger.info(f"[CELERY DEBUG] Absolute output path: {Path(output_dir).resolve()}")

    # Load existing filenames from Redis cache
    logger.info("Loading existing assets from Redis cache...")
    try:

        scan_asset_directory_to_redis(output_dir, False)
        existing_files = get_cached_assets()
        logger.info(f"Found {len(existing_files)} existing asset files in cache")
    except Exception as e:
        logger.warning(
            f"Error loading from Redis cache: {e}, falling back to directory scan"
        )
        existing_files = set()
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

    results = []
    tasks_queued = 0
    tasks_skipped = 0
    prev_tasks_queued = tasks_queued
    prev_tasks_skipped = tasks_skipped

    for i, word in enumerate(words):

        logger.info(f"Progress: {i+1:6}/{len(words):6} - {word.word:<20}")

        # Get UUIDs for this word (reuse db instance)
        uuids = db.get_uuids(word.word)

        for uuid in uuids:
            # Get definitions to check which assets would be generated (reuse db instance)
            definitions = db.get_shortdefs(uuid)

            word_result = {
                "word": word.word,
                "uuid": uuid,
                "word_audio": None,
                "definitions": [],
            }

            # Check word audio
            word_audio_file = f"word_{uuid}_0.aac"
            if generate_audio and word_audio_file not in existing_files:
                logger.debug(f"Queuing word audio task: {word_audio_file} {word.word}")
                if not dry_run:
                    audio_task = generate_word_audio_task.apply_async(
                        args=(
                            word.word,
                            uuid,
                            os.path.join(output_dir, "audio"),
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
                    word_result["word_audio"] = {
                        "status": "would_queue",
                    }
                tasks_queued += 1
            else:
                logger.debug(f"Skipping word audio (exists): {word_audio_file}")
                word_result["word_audio"] = {"status": "skipped", "reason": "exists"}
                tasks_skipped += 1

            # Check definition assets
            for defn in definitions:
                def_results = {"id": defn.id, "audio_tasks": [], "image_tasks": []}

                # Check definition audio - no variants (new pattern)
                def_audio_file = f"shortdef_{uuid}_{defn.id}.aac"
                if def_audio_file not in existing_files and generate_audio:
                    if len(strip_tags_smart(defn.definition)) < 10:
                        logger.debug(
                            f"Skipping definition audio (too short): {def_audio_file} {defn.definition}"
                        )
                        def_results["audio_tasks"].append(
                            {
                                "sid": defn.id,
                                "status": "skipped",
                                "reason": "definition_too_short",
                            }
                        )
                        tasks_skipped += 1
                        continue
                    logger.debug(
                        f"Queuing definition audio task: {def_audio_file} {defn.definition}"
                    )
                    if not dry_run:
                        audio_task = generate_definition_audio_task.apply_async(
                            args=(
                                defn.definition,
                                uuid,
                                defn.id,
                                os.path.join(output_dir, "audio"),
                                audio_model,
                                audio_voice,
                            ),
                            priority=3,
                        )
                        def_results["audio_tasks"].append(
                            {
                                "sid": defn.id,
                                "task_id": audio_task.id,
                                "status": "queued",
                            }
                        )
                    else:
                        def_results["audio_tasks"].append(
                            {"sid": defn.id, "status": "would_queue"}
                        )
                    tasks_queued += 1
                else:
                    def_results["audio_tasks"].append(
                        {"sid": defn.id, "status": "skipped", "reason": "exists"}
                    )
                    tasks_skipped += 1

                # Check 2 variants of each asset (i=0, i=1)
                for variant_i in range(2):

                    # Only generate images for nouns and verbs
                    if word.functional_label not in ["noun", "verb"]:
                        continue
                    # Check definition image
                    def_image_file = f"image_{uuid}_{defn.id}_{variant_i}.png"
                    if def_image_file not in existing_files and generate_images:
                        if len(strip_tags_smart(defn.definition)) < 10:
                            logger.debug(
                                f"Skipping definition image (too short): {def_image_file} {defn.definition}"
                            )
                            def_results["image_tasks"].append(
                                {
                                    "i": 0,
                                    "status": "skipped",
                                    "reason": "definition_too_short",
                                }
                            )
                            tasks_skipped += 1
                            continue
                        logger.debug(
                            f"Queuing definition image task: {def_image_file} {defn.definition}"
                        )
                        if not dry_run:
                            image_task = generate_definition_image_task.apply_async(
                                args=(
                                    defn.definition,
                                    uuid,
                                    defn.id,
                                    os.path.join(output_dir, "image"),
                                    word.word,
                                    variant_i,
                                    image_model,
                                    image_size,
                                ),
                                priority=2,
                            )
                            def_results["image_tasks"].append(
                                {
                                    "i": variant_i,
                                    "task_id": image_task.id,
                                    "status": "queued",
                                }
                            )
                        else:
                            def_results["image_tasks"].append(
                                {
                                    "i": variant_i,
                                    "status": "would_queue",
                                }
                            )
                        tasks_queued += 1
                    else:
                        def_results["image_tasks"].append(
                            {"i": variant_i, "status": "skipped", "reason": "exists"}
                        )
                        tasks_skipped += 1

                word_result["definitions"].append(def_results)

            results.append(word_result)
        logger.info(
            f" {tasks_queued - prev_tasks_queued:3} queued, {tasks_skipped - prev_tasks_skipped:3} skipped"
        )
        prev_tasks_queued = tasks_queued
        prev_tasks_skipped = tasks_skipped

        # Update task progress
        self.update_state(
            state="PROGRESS",
            meta={"current": i + 1, "total": len(words), "word": word.word},
        )

    logger.info(f"Asset generation complete: {len(results)} word entries processed")
    logger.info(
        f"Tasks queued: {tasks_queued}, Tasks skipped (existing): {tasks_skipped}"
    )

    # Generate story audio if enabled
    story_tasks_queued = 0
    story_tasks_skipped = 0

    if generate_story_audio:
        logger.info("Starting story audio generation...")
        stories = db.get_all_stories()

        logger.info(f"Found {len(stories)} stories to process")

        for story in stories:
            # Get paragraph count (reuse db instance)
            paragraphs = db.get_story_paragraphs(story.uuid)

            # Skip stories with no paragraphs
            if not paragraphs:
                logger.info(
                    f"Skipping story {story.uuid} ({story.title}): no paragraphs"
                )
                continue

            # Check if any audio files are missing
            missing_files = []
            for paragraph in paragraphs:
                audio_file = f"story_{story.uuid}_{paragraph.paragraph_index}.aac"
                if audio_file not in existing_files:
                    missing_files.append(audio_file)

            # Queue task only if there are missing files
            if missing_files:
                logger.info(
                    f"Queueing story audio task for {story.uuid} ({story.title}): {len(missing_files)} missing files"
                )
                if not dry_run:
                    story_task = generate_story_audio_task.apply_async(
                        args=(
                            story.uuid,
                            os.path.join(output_dir, "audio"),
                            audio_model,
                            audio_voice,
                        ),
                        priority=4,
                    )
                story_tasks_queued += 1
            else:
                logger.info(
                    f"Skipping story {story.uuid} ({story.title}): all {len(paragraphs)} audio files exist"
                )
                story_tasks_skipped += 1

        logger.info(
            f"Story audio generation: {story_tasks_queued} tasks queued, {story_tasks_skipped} tasks skipped"
        )

    # Close db instance (no-op with connection pooling, but kept for clarity)
    db.close()

    result_dict = {
        "status": "success",
        "words_processed": len(words),
        "entries_processed": len(results),
        "tasks_queued": tasks_queued,
        "tasks_skipped": tasks_skipped,
        "story_tasks_queued": story_tasks_queued,
        "story_tasks_skipped": story_tasks_skipped,
        "output_dir": output_dir,
        "dry_run": dry_run,
    }

    # Save dry run results to file
    if dry_run:
        dry_run_file = LOGS_DIR / "dry_run.json"
        try:
            with open(dry_run_file, "w") as f:
                json.dump(result_dict, f, indent=2)
            logger.info(f"Dry run results saved to {dry_run_file}")
        except Exception as e:
            logger.error(f"Failed to save dry run results: {e}")

    return result_dict


# ===== Packaging Tasks =====


@app.task(base=LoggingTask, bind=True)
def package_asset_group(self, letter: str, asset_dir: str, package_dir: str) -> Dict:
    """
    Package all assets for a specific letter group (a-f, 0-9).
    Finds hires files matching the letter pattern, encodes them, and packages them.
    Does NOT write to external_assets table - that table is deprecated.

    Args:
        letter: Single character (a-f, 0-9) to filter files by UUID first letter
        asset_dir: Directory containing hires assets (expects audio/ and image/ subdirs)
        package_dir: Directory for output package files

    Returns:
        Dict with packaging results
    """
    import glob
    import re

    # Setup letter-specific log file
    letter_log_file = LOGS_DIR / f"{letter}.txt"
    file_handler = logging.FileHandler(letter_log_file)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    )
    logger.addHandler(file_handler)

    try:
        logger.info(f"Starting asset packaging for letter group: {letter}")

        # Create package directory if needed
        os.makedirs(package_dir, exist_ok=True)

        # Collect all hires files that match the letter pattern from audio/ and image/
        hires_audio_dir = os.path.join(asset_dir, "audio")
        hires_image_dir = os.path.join(asset_dir, "image")

        files_to_process = []

        # Find audio files in audio/ that start with letter
        if os.path.exists(hires_audio_dir):
            # Pattern: word_{uuid}_0.aac where uuid starts with letter
            word_pattern = os.path.join(hires_audio_dir, f"word_{letter}*.aac")
            word_files = glob.glob(word_pattern)

            # Pattern: shortdef_{uuid}_{sid}.aac where uuid starts with letter (no variant suffix)
            shortdef_pattern = os.path.join(hires_audio_dir, f"shortdef_{letter}*.aac")
            shortdef_files = glob.glob(shortdef_pattern)

            # Pattern: story_{uuid}_{paragraph_id}.aac where uuid starts with letter
            story_pattern = os.path.join(hires_audio_dir, f"story_{letter}*.aac")
            story_files = glob.glob(story_pattern)

            files_to_process.extend(
                [("audio", f) for f in word_files + shortdef_files + story_files]
            )
            logger.info(
                f"Found {len(word_files)} word audio files, {len(shortdef_files)} shortdef audio files, {len(story_files)} story audio files"
            )

        # Find image files in image/ that start with letter
        if os.path.exists(hires_image_dir):
            # Pattern: image_{uuid}_{def_id}_{variant}.png where uuid starts with letter
            image_pattern = os.path.join(hires_image_dir, f"image_{letter}*.png")
            image_files = glob.glob(image_pattern)
            files_to_process.extend([("image", f) for f in image_files])
            logger.info(f"Found {len(image_files)} image files")

        logger.info(f"Total files to process for '{letter}': {len(files_to_process)}")

        # Process each file
        results = {
            "letter": letter,
            "total_files": len(files_to_process),
            "audio_encoded": 0,
            "audio_failed": 0,
            "images_encoded": 0,
            "images_failed": 0,
            "files_packaged": 0,
            "files_skipped": 0,
        }

        # Temp output directory for encoded files
        temp_output_dir = os.path.join(asset_dir, "temp")
        # Ensure temp/{letter}/audio and temp/{letter}/image directories exist
        temp_audio_dir = os.path.join(temp_output_dir, letter, "audio")
        temp_image_dir = os.path.join(temp_output_dir, letter, "image")
        os.makedirs(temp_audio_dir, exist_ok=True)
        os.makedirs(temp_image_dir, exist_ok=True)

        for i, (asset_type, filepath) in enumerate(files_to_process):
            filename = os.path.basename(filepath)

            # Parse filename to extract uuid and other metadata
            # Patterns: word_{uuid}_0.aac, shortdef_{uuid}_{sid}.aac, image_{uuid}_{def_id}_{variant}.png

            if asset_type == "audio":
                if filename.startswith("word_"):
                    # word_{uuid}_0.aac
                    match = re.match(r"word_([a-f0-9-]+)_0\.aac", filename)
                    if match:
                        uuid = match.group(1)
                        assetgroup = "word"
                        defn_id = 0
                        variant = 0
                    else:
                        logger.warning(
                            f"Failed to parse word audio filename: {filename}"
                        )
                        results["audio_failed"] += 1
                        continue
                elif filename.startswith("shortdef_"):
                    # Only accept shortdef_{uuid}_{sid}.aac (no variant suffix) - strict enforcement
                    match = re.match(r"shortdef_([a-f0-9-]+)_(\d+)\.aac", filename)
                    if match:
                        uuid = match.group(1)
                        assetgroup = "shortdef"
                        defn_id = int(match.group(2))  # This is the sid
                        variant = 0  # No variants for audio
                    else:
                        # Check if it's the old pattern with variant suffix
                        if re.match(
                            r"shortdef_([a-f0-9-]+)_(\d+)_(\d+)\.aac", filename
                        ):
                            logger.warning(
                                f"Skipping old-pattern shortdef audio filename (has variant suffix): {filename}. Run migration task to rename."
                            )
                        else:
                            logger.warning(
                                f"Failed to parse shortdef audio filename: {filename}"
                            )
                        results["audio_failed"] += 1
                        continue
                elif filename.startswith("story_"):
                    # story_{uuid}_{paragraph_id}.aac
                    match = re.match(r"story_([a-f0-9-]+)_(\d+)\.aac", filename)
                    if match:
                        uuid = match.group(1)
                        assetgroup = "story"
                        defn_id = int(match.group(2))  # paragraph_id
                        variant = 0  # stories don't have variants
                    else:
                        logger.warning(
                            f"Failed to parse story audio filename: {filename}"
                        )
                        results["audio_failed"] += 1
                        continue
                else:
                    logger.warning(f"Unknown audio filename pattern: {filename}")
                    results["audio_failed"] += 1
                    continue

                # Call encode_and_package_audio
                logger.debug(f"Encoding audio: {filepath}")
                result = encode_and_package_audio(
                    input_file=filepath,
                    output_dir=temp_output_dir,
                    package_dir=package_dir,
                    uuid=uuid,
                    assetgroup=assetgroup,
                    defn_id=defn_id,
                    variant=variant,
                )

                if result["status"] == "success":
                    results["audio_encoded"] += 1
                    results["files_packaged"] += 1
                    logger.debug(f"Encoded and packaged {filename}")
                elif result["status"] == "skipped":
                    results["files_skipped"] += 1
                    logger.debug(f"Skipped already-encoded audio {filename}")
                else:
                    results["audio_failed"] += 1
                    logger.warning(
                        f"Failed to encode audio {filename}: {result.get('error', 'z1')}"
                    )

            elif asset_type == "image":
                # image_{uuid}_{def_id}_{variant}.png
                match = re.match(r"image_([a-f0-9-]+)_(\d+)_(\d+)\.png", filename)
                if match:
                    uuid = match.group(1)
                    assetgroup = "image"
                    defn_id = int(match.group(2))
                    variant = int(match.group(3))
                else:
                    logger.warning(f"Failed to parse image filename: {filename}")
                    results["images_failed"] += 1
                    continue

                # Call encode_and_package_image
                logger.debug(f"Encoding image: {filepath}")
                result = encode_and_package_image(
                    input_file=filepath,
                    output_dir=temp_output_dir,
                    package_dir=package_dir,
                    uuid=uuid,
                    assetgroup=assetgroup,
                    defn_id=defn_id,
                    variant=variant,
                )

                if result["status"] == "success":
                    results["images_encoded"] += 1
                    results["files_packaged"] += 1
                    logger.debug(f"Encoded and packaged {filename}")
                elif result["status"] == "skipped":
                    results["files_skipped"] += 1
                    logger.debug(f"Skipped already-encoded image {filename}")
                else:
                    results["images_failed"] += 1
                    logger.warning(
                        f"Failed to encode image {filename}: {result.get('error', 'z1')}"
                    )

            # Update progress
            if i % 50 == 0:
                self.update_state(
                    state="PROGRESS",
                    meta={
                        "letter": letter,
                        "current": i + 1,
                        "total": len(files_to_process),
                        "audio_encoded": results["audio_encoded"],
                        "images_encoded": results["images_encoded"],
                    },
                )

        logger.info(f"Packaging complete for '{letter}': {results}")

        # Save results to {letter}.json in asset_dir
        try:
            result_file = os.path.join(asset_dir, f"{letter}.json")
            final_result = {"status": "success", **results}
            with open(result_file, "w") as f:
                json.dump(final_result, f, indent=2)
            logger.info(f"Saved results to {result_file}")
        except Exception as e:
            logger.warning(f"Failed to save results to JSON: {e}")

        return {"status": "success", **results}
    finally:
        # Remove the letter-specific log handler
        logger.removeHandler(file_handler)


@app.task(base=LoggingTask, bind=True)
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
    # Compute sid from defn_id and variant: sid = defn_id * 100 + variant
    sid = defn_id * 100 + variant

    logger.debug(f"[encode_and_package_audio] Starting for: {input_file}")
    logger.debug(
        f"[encode_and_package_audio] uuid={uuid}, assetgroup={assetgroup}, defn_id={defn_id}, variant={variant}, sid={sid}"
    )
    logger.debug(f"[encode_and_package_audio] output_dir={output_dir}")
    logger.debug(f"[encode_and_package_audio] package_dir={package_dir}")
    logger.debug(
        f"[encode_and_package_audio] input_file exists: {os.path.exists(input_file)}"
    )

    # Create output directory: temp/{first_letter_of_uuid}/audio/
    first_letter = uuid[0] if uuid else "0"
    specific_output_dir = os.path.join(output_dir, first_letter, "audio")
    os.makedirs(specific_output_dir, exist_ok=True)
    logger.debug(
        f"[encode_and_package_audio] specific_output_dir={specific_output_dir}"
    )

    # Encode - pass the full input path and the base output directory
    logger.debug(
        f"[encode_and_package_audio] Calling encode_audio_file with input_file={input_file}, output_dir={output_dir}"
    )
    encode_result = encode_audio_file(input_file, output_dir, bitrate)
    logger.debug(f"[encode_and_package_audio] encode_result={encode_result}")

    # Extra debugging for skipped or failed encoding
    if encode_result["status"] not in ["success", "skipped"]:
        logger.warning(f"[encode_and_package_audio] Encoding failed: {encode_result}")
        logger.debug(
            f"[encode_and_package_audio] input_file exists: {os.path.exists(input_file)} size: {os.path.getsize(input_file) if os.path.exists(input_file) else 'N/A'}"
        )
        output_file = encode_result.get("output_file")
        if output_file:
            logger.debug(
                f"[encode_and_package_audio] output_file exists: {os.path.exists(output_file)} size: {os.path.getsize(output_file) if os.path.exists(output_file) else 'N/A'}"
            )
        logger.debug(
            f"[encode_and_package_audio] Parameters: input_file={input_file}, output_dir={output_dir}, bitrate={bitrate}"
        )
        return encode_result

    # If skipped, log that we're continuing to package the existing file
    if encode_result["status"] == "skipped":
        logger.debug(
            f"[encode_and_package_audio] File already encoded, continuing to package: {encode_result['output_file']}"
        )

    # Package
    logger.debug(
        f"[encode_and_package_audio] Calling add_file_to_package with file={encode_result['output_file']}"
    )
    package_id = add_file_to_package(encode_result["output_file"], package_dir)
    logger.debug(f"[encode_and_package_audio] package_id={package_id}")

    if not package_id:
        logger.error(f"[encode_and_package_audio] Failed to add to package")
        return {"status": "error", "error": "Failed to add to package"}

    # Return package info (don't store metadata - caller will batch it)
    filename = os.path.basename(encode_result["output_file"])
    logger.debug(f"[encode_and_package_audio] Success: {filename} -> {package_id}")

    return {
        "status": "success",
        "input_file": input_file,
        "output_file": encode_result["output_file"],
        "package_id": package_id,
        "filename": filename,
    }


@app.task(base=LoggingTask, bind=True)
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
    # Compute sid from defn_id and variant: sid = defn_id * 100 + variant
    sid = defn_id * 100 + variant

    logger.debug(f"[encode_and_package_image] Starting for: {input_file}")
    logger.debug(
        f"[encode_and_package_image] uuid={uuid}, assetgroup={assetgroup}, defn_id={defn_id}, variant={variant}, sid={sid}"
    )
    logger.debug(f"[encode_and_package_image] output_dir={output_dir}")
    logger.debug(f"[encode_and_package_image] package_dir={package_dir}")
    logger.debug(
        f"[encode_and_package_image] input_file exists: {os.path.exists(input_file)}"
    )

    # Create output directory: temp/{first_letter_of_uuid}/image/
    first_letter = uuid[0] if uuid else "0"
    specific_output_dir = os.path.join(output_dir, first_letter, "image")
    os.makedirs(specific_output_dir, exist_ok=True)
    logger.debug(
        f"[encode_and_package_image] specific_output_dir={specific_output_dir}"
    )

    # Encode - pass the full input path and the base output directory
    logger.debug(
        f"[encode_and_package_image] Calling encode_image_file with input_file={input_file}, output_dir={output_dir}"
    )
    encode_result = encode_image_file(input_file, output_dir, quality)
    logger.debug(f"[encode_and_package_image] encode_result={encode_result}")

    # Extra debugging for skipped or failed encoding
    if encode_result["status"] not in ["success", "skipped"]:
        logger.warning(f"[encode_and_package_image] Encoding failed: {encode_result}")
        logger.debug(
            f"[encode_and_package_image] input_file exists: {os.path.exists(input_file)} size: {os.path.getsize(input_file) if os.path.exists(input_file) else 'N/A'}"
        )
        output_file = encode_result.get("output_file")
        if output_file:
            logger.debug(
                f"[encode_and_package_image] output_file exists: {os.path.exists(output_file)} size: {os.path.getsize(output_file) if os.path.exists(output_file) else 'N/A'}"
            )
        logger.debug(
            f"[encode_and_package_image] Parameters: input_file={input_file}, output_dir={output_dir}, quality={quality}"
        )
        return encode_result

    # If skipped, log that we're continuing to package the existing file
    if encode_result["status"] == "skipped":
        logger.debug(
            f"[encode_and_package_image] File already encoded, continuing to package: {encode_result['output_file']}"
        )

    # Package
    logger.debug(
        f"[encode_and_package_image] Calling add_file_to_package with file={encode_result['output_file']}"
    )
    package_id = add_file_to_package(encode_result["output_file"], package_dir)
    logger.debug(f"[encode_and_package_image] package_id={package_id}")

    if not package_id:
        logger.error(f"[encode_and_package_image] Failed to add to package")
        return {"status": "error", "error": "Failed to add to package"}

    # Return package info (don't store metadata - caller will batch it)
    filename = os.path.basename(encode_result["output_file"])
    logger.debug(f"[encode_and_package_image] Success: {filename} -> {package_id}")

    return {
        "status": "success",
        "input_file": input_file,
        "output_file": encode_result["output_file"],
        "package_id": package_id,
        "filename": filename,
    }


@app.task(base=LoggingTask, bind=True)
def relocate_files(self, asset_dir: str) -> Dict:
    """
    Relocate files in asset directory into organized subdirectories.

    Creates subdirectories: image/, audio/, temp/
    Moves image_* files to image/
    Moves *.aac files to audio/
    Deletes low_* files

    Args:
        asset_dir: Path to asset directory

    Returns:
        Dict with counts of files moved/deleted
    """
    logger.info(f"Starting file relocation in: {asset_dir}")

    try:
        asset_path = Path(asset_dir)
        if not asset_path.exists():
            error_msg = f"Asset directory does not exist: {asset_dir}"
            logger.error(error_msg)
            return {"status": "error", "error": error_msg}

        # Create subdirectories
        image_dir = asset_path / "image"
        audio_dir = asset_path / "audio"
        temp_dir = asset_path / "temp"

        image_dir.mkdir(exist_ok=True)
        audio_dir.mkdir(exist_ok=True)
        temp_dir.mkdir(exist_ok=True)

        logger.info("Created subdirectories: image/, audio/, temp/")

        images_moved = 0
        audio_moved = 0

        # Process files in the asset directory (not subdirectories)
        for item in asset_path.iterdir():
            if not item.is_file():
                continue

            filename = item.name

            # Move image_* files to image/
            if filename.startswith("image_"):
                target = image_dir / filename
                if not target.exists():  # Don't overwrite existing files
                    item.rename(target)
                    images_moved += 1
                    logger.debug(f"Moved to image/: {filename}")
                continue

            # Move *.aac files to audio/
            if filename.endswith(".aac"):
                target = audio_dir / filename
                if not target.exists():  # Don't overwrite existing files
                    item.rename(target)
                    audio_moved += 1
                    logger.debug(f"Moved to audio/: {filename}")
                continue

        logger.info(f"Relocation complete: {images_moved} images, {audio_moved} audio")

        return {
            "status": "success",
            "images_moved": images_moved,
            "audio_moved": audio_moved,
        }

    except Exception as e:
        logger.error(f"Error in relocate_files: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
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


@app.task(base=LoggingTask, bind=True)
def export_database_tables(self, db_path: str, output_dir: str) -> Dict:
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


@app.task(base=LoggingTask, bind=True)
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
    logger.info(f"[RENAME_VARIANT] asset_dir: {asset_dir}")

    # Images are stored in asset_dir/image/
    image_dir = os.path.join(asset_dir, "image")
    logger.info(f"[RENAME_VARIANT] image_dir: {image_dir}")
    logger.info(f"[RENAME_VARIANT] image_dir exists: {os.path.exists(image_dir)}")
    logger.info(f"[RENAME_VARIANT] Task ID: {self.request.id}")

    try:
        import redis as redis_module

        logger.debug(f"[RENAME_VARIANT] Redis module imported successfully")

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

        logger.info(
            f"[RENAME_VARIANT] Redis client setup: {'connected' if redis_client else 'not available'}"
        )

        # Images are in asset_dir/image/ subdirectory
        image_dir = Path(asset_dir) / "image"

        # Try all allowed extensions
        allowed_exts = [".png", ".jpg", ".heic"]
        logger.info(f"[RENAME_VARIANT] Checking for extensions: {allowed_exts}")
        renamed = False

        for ext in allowed_exts:
            variant_1_name = f"image_{uuid}_{def_id}_1{ext}"
            variant_0_name = f"image_{uuid}_{def_id}_0{ext}"

            variant_1_path = image_dir / variant_1_name
            variant_0_path = image_dir / variant_0_name

            logger.debug(f"[RENAME_VARIANT] Checking for {variant_1_name}")
            logger.debug(f"[RENAME_VARIANT] Full path: {variant_1_path}")
            logger.debug(f"[RENAME_VARIANT] Exists: {variant_1_path.exists()}")

            if variant_1_path.exists():
                logger.info(
                    f"[RENAME_VARIANT] Found {variant_1_name}, renaming to {variant_0_name}"
                )
                logger.info(
                    f"[RENAME_VARIANT] Target path exists before rename: {variant_0_path.exists()}"
                )

                # Rename variant 1 to variant 0
                variant_1_path.rename(variant_0_path)
                logger.info(
                    f"[RENAME_VARIANT] Successfully renamed {variant_1_name} to {variant_0_name}"
                )
                logger.info(
                    f"[RENAME_VARIANT] Target path exists after rename: {variant_0_path.exists()}"
                )

                # Update Redis cache
                if redis_client:
                    try:
                        redis_client.srem("moderator:images:all", variant_1_name)
                        redis_client.sadd("moderator:images:all", variant_0_name)
                        logger.info(
                            f"[RENAME_VARIANT] Updated Redis cache: removed {variant_1_name}, added {variant_0_name}"
                        )
                    except Exception as e:
                        logger.warning(
                            f"[RENAME_VARIANT] Failed to update Redis cache: {e}"
                        )
                else:
                    logger.debug(
                        f"[RENAME_VARIANT] Skipped Redis cache update (no client)"
                    )

                renamed = True
                break

        if not renamed:
            logger.info(
                f"[RENAME_VARIANT] No variant 1 found for {uuid}_{def_id} in any extension (silent failure as expected)"
            )
            logger.debug(
                f"[RENAME_VARIANT] Checked paths: {[image_dir / f'image_{uuid}_{def_id}_1{ext}' for ext in allowed_exts]}"
            )
            return {
                "status": "skipped",
                "message": "Variant 1 does not exist",
                "uuid": uuid,
                "def_id": def_id,
                "asset_dir": asset_dir,
            }

        logger.info(f"[RENAME_VARIANT] Task completed successfully")
        return {
            "status": "success",
            "renamed_from": variant_1_name,
            "renamed_to": variant_0_name,
            "uuid": uuid,
            "def_id": def_id,
        }

    except Exception as e:
        logger.error(f"[RENAME_VARIANT] ERROR in rename_image_variant: {e}")
        import traceback
        import json

        logger.error(f"[RENAME_VARIANT] Traceback: {traceback.format_exc()}")
        # Fail silently - return success status to avoid alerting
        return {
            "status": "error",
            "error": str(e),
            "silent_failure": True,
            "uuid": uuid,
            "def_id": def_id,
        }


@app.task(base=LoggingTask, bind=True)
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
    import zipfile
    import tempfile
    import shutil
    from datetime import datetime

    # Handle both chord callback and direct invocation
    # When used as chord callback: chord_results is a list, package_dir is actually in chord_results
    # When called directly: chord_results is None, package_dir is provided
    if isinstance(chord_results, list):
        # Chord callback mode: results are in the list, but we need package_dir
        # In this case, package_dir was passed via signature and is in the second arg
        logger.info(f"Chord callback mode: received {len(chord_results)} results")
        success_count = sum(
            1
            for r in chord_results
            if isinstance(r, dict) and r.get("status") == "success"
        )
        error_count = len(chord_results) - success_count
        logger.info(f"Chord results: {success_count} successful, {error_count} failed")
    elif isinstance(chord_results, str):
        # Chord callback mode where package_dir was passed as first positional arg
        logger.info(f"Direct string argument mode: package_dir={chord_results}")
        package_dir = chord_results
        chord_results = None
    elif chord_results is None:
        # Direct invocation mode
        logger.info(f"Direct invocation mode: package_dir={package_dir}")
    else:
        # Unexpected format - log warning but continue
        logger.warning(
            f"Unexpected chord_results type: {type(chord_results)}, value: {chord_results}"
        )
        # Try to treat chord_results as package_dir if it's a string-like value
        if hasattr(chord_results, "__str__"):
            package_dir = str(chord_results)
            chord_results = None

    if not package_dir:
        logger.error("No package_dir provided")
        return {"status": "error", "error": "No package_dir provided"}

    logger.info(f"Starting bundle creation for: {package_dir}")

    try:
        # Clean up any existing bundle files first
        pkg_dir = Path(package_dir)
        if pkg_dir.exists():
            bundle_files_deleted = 0
            for bundle_file in pkg_dir.glob("bundle_*.zip"):
                try:
                    bundle_file.unlink()
                    bundle_files_deleted += 1
                    logger.info(f"Removed existing bundle: {bundle_file.name}")
                except Exception as e:
                    logger.warning(
                        f"Failed to remove existing bundle {bundle_file.name}: {e}"
                    )

            if bundle_files_deleted > 0:
                logger.info(f"Cleaned up {bundle_files_deleted} existing bundle files")

        # Generate timestamped filename
        now = datetime.now()
        bundle_filename = f"bundle_{now.strftime('%Y%m%d_%H%M')}.zip"

        # Create temporary zip file
        temp_dir = tempfile.mkdtemp()
        temp_zip_path = os.path.join(temp_dir, bundle_filename)

        if not pkg_dir.exists():
            logger.error(f"Package directory does not exist: {package_dir}")
            return {"status": "error", "error": "Package directory does not exist"}

        # Create zip file with all contents of PACKAGE_DIR
        logger.info(f"Creating zip file: {temp_zip_path}")
        with zipfile.ZipFile(temp_zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            file_count = 0
            total_size = 0
            for file_path in pkg_dir.rglob("*"):
                if file_path.is_file():
                    # Add file to zip with relative path
                    arcname = file_path.relative_to(pkg_dir)
                    file_size = file_path.stat().st_size
                    zipf.write(file_path, arcname)
                    file_count += 1
                    total_size += file_size

                    # Update progress every 10 files
                    if file_count % 10 == 0:
                        self.update_state(
                            state="PROGRESS",
                            meta={"current": file_count, "total_bytes": total_size},
                        )
                        logger.info(
                            f"Processed {file_count} files, {total_size:,} bytes"
                        )

        if file_count == 0:
            logger.warning("No files found in package directory")
            # Clean up temp files
            try:
                os.remove(temp_zip_path)
                os.rmdir(temp_dir)
            except:
                pass
            return {"status": "error", "error": "No files found in package directory"}

        # Move temp zip to package directory
        final_zip_path = pkg_dir / bundle_filename
        # Note: We already cleaned up existing bundles above, so this shouldn't be needed
        # but keeping it as a safety check
        if final_zip_path.exists():
            logger.info(f"Removing existing bundle: {final_zip_path}")
            final_zip_path.unlink()

        logger.info(f"Moving bundle to: {final_zip_path}")
        shutil.move(temp_zip_path, final_zip_path)

        # Clean up temp directory
        try:
            os.rmdir(temp_dir)
        except:
            pass

        bundle_size = final_zip_path.stat().st_size
        logger.info(
            f"Bundle created successfully: {bundle_filename} ({file_count} files, {bundle_size:,} bytes)"
        )

        return {
            "status": "success",
            "filename": bundle_filename,
            "file_count": file_count,
            "size": bundle_size,
        }

    except Exception as e:
        logger.error(f"Error creating bundle: {e}", exc_info=True)
        import traceback

        logger.error(f"Traceback: {traceback.format_exc()}")


# ===== Moderator Tasks =====


@app.task(base=LoggingTask, bind=True)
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
            scan_asset_directory_to_redis(asset_dir, True)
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


@app.task(base=LoggingTask, bind=True)
def migrate_shortdef_audio_filenames(self) -> Dict:
    """
    One-time migration task to rename shortdef audio files from old pattern
    (shortdef_{uuid}_{sid}_0.aac) to new pattern (shortdef_{uuid}_{sid}.aac).

    Logs all errors and continues processing. Does not stop on individual file errors.
    """
    import time
    import glob

    start_time = time.time()
    asset_dir = os.getenv("ASSET_DIRECTORY", "/data/honeyspeak/assets_hires")
    audio_dir = os.path.join(asset_dir, "audio")

    if not os.path.exists(audio_dir):
        logger.error(f"Audio directory not found: {audio_dir}")
        return {"status": "error", "error": "Audio directory not found"}

    # Find all old-pattern files
    old_pattern = os.path.join(audio_dir, "shortdef_*_*_0.aac")
    old_files = glob.glob(old_pattern)

    logger.info(f"Found {len(old_files)} files to migrate")

    files_renamed = 0
    files_skipped = 0
    errors = []

    for i, old_path in enumerate(old_files):
        # Update progress every 100 files
        if i > 0 and i % 100 == 0:
            self.update_state(
                state="PROGRESS",
                meta={
                    "current": i,
                    "total": len(old_files),
                    "files_renamed": files_renamed,
                    "files_skipped": files_skipped,
                    "errors": len(errors),
                },
            )

        filename = os.path.basename(old_path)

        # Parse old pattern: shortdef_{uuid}_{sid}_0.aac
        match = re.match(r"shortdef_([a-f0-9-]+)_(\d+)_0\.aac", filename)
        if not match:
            logger.warning(f"Could not parse filename: {filename}")
            errors.append({"file": filename, "error": "Failed to parse filename"})
            files_skipped += 1
            continue

        uuid = match.group(1)
        sid = match.group(2)

        # New filename: shortdef_{uuid}_{sid}.aac
        new_filename = f"shortdef_{uuid}_{sid}.aac"
        new_path = os.path.join(audio_dir, new_filename)

        # Check if new file already exists
        if os.path.exists(new_path):
            logger.warning(f"Target file already exists, skipping: {new_filename}")
            errors.append({"file": filename, "error": "Target already exists"})
            files_skipped += 1
            continue

        # Rename file
        try:
            os.rename(old_path, new_path)
            logger.info(f"Renamed: {filename} -> {new_filename}")
            files_renamed += 1
        except Exception as e:
            logger.error(f"Error renaming {filename}: {e}")
            errors.append({"file": filename, "error": str(e)})
            files_skipped += 1

    elapsed_time = time.time() - start_time

    result = {
        "status": "completed",
        "total_files": len(old_files),
        "files_renamed": files_renamed,
        "files_skipped": files_skipped,
        "errors": errors,
        "elapsed_time": elapsed_time,
    }

    logger.info(
        f"Migration complete: {files_renamed} renamed, {files_skipped} skipped, "
        f"{len(errors)} errors, took {elapsed_time:.2f}s"
    )

    return result


# Expose celery app for CLI
celery_app = app

# Import automod to register its tasks with Celery
# This must be after celery_app is created to avoid circular imports
# The automod module imports 'app' from this module, so we import it after 'app' exists
import automod  # noqa: F401
