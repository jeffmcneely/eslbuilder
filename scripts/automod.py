"""
Automated image moderation system using Ollama vision API.

This module provides:
- Celery tasks for batch image moderation
- Ollama vision API integration with retry logic
- Flask blueprint for real-time WebSocket dashboard
- Redis caching for efficient filesystem scanning

IMPORTANT: This module must be imported AFTER eventlet.monkey_patch() has been called.
The app.py module handles monkey patching before importing this module.
"""

import os
import re
import time
import base64
import json
import logging
import subprocess
import tempfile
from pathlib import Path
from datetime import datetime
from typing import Optional, Set, List, Dict, Union, Tuple
from enum import Enum
from dataclasses import dataclass
import requests

from dotenv import load_dotenv
from flask import Blueprint, render_template, jsonify, current_app
from flask_socketio import SocketIO, emit

# Import Celery app and LoggingTask from celery_tasks
from celery_tasks import app, LoggingTask
from scripts.libs.openai_helpers import strip_tags_smart

load_dotenv()

# Configuration
STORAGE_DIRECTORY = os.getenv("STORAGE_DIRECTORY", "/data/honeyspeak")
LOCAL_LLM_URL = os.getenv("LOCAL_LLM_URL", "stryker:11434")
if not LOCAL_LLM_URL.startswith("http"):
    LOCAL_LLM_URL = f"http://{LOCAL_LLM_URL}"

# Allowed image extensions and safe filename pattern (from moderator.py)
ALLOWED_EXTS = {".png", ".jpg", ".heic"}
SAFE_IMAGE_RE = re.compile(r"^image_([0-9a-fA-F\-]+)_(\d+)_(\d+)\.(?:png|jpg|heic)$")

# Allowed audio extensions and safe filename patterns (from moderator.py)
ALLOWED_AUDIO_EXTS = {".mp3", ".wav", ".m4a", ".ogg", ".aac"}
SAFE_WORD_AUDIO_RE = re.compile(r"^word_[0-9a-fA-F\-]+_0\.(?:mp3|wav|m4a|ogg|aac)$")
SAFE_DEF_AUDIO_RE = re.compile(
    r"^shortdef_[0-9a-fA-F\-]+_\d+\.(?:mp3|wav|m4a|ogg|aac)$"
)

# Filler words for audio moderation
FILLER_WORDS = {"um", "uh", "like", "you know", "i mean", "so", "well", "actually"}


# ===== Levenshtein Alignment Utilities =====


class OpType(str, Enum):
    """Alignment operation types for Levenshtein distance."""

    MATCH = "match"
    SUB = "substitution"
    INS = "insertion"
    DEL = "deletion"


@dataclass
class AlignmentStep:
    """Single step in sequence alignment."""

    ref_index: Optional[int]  # Index into ref_tokens, or None for insertion
    hyp_index: Optional[int]  # Index into hyp_tokens, or None for deletion
    ref_token: Optional[str]
    hyp_token: Optional[str]
    op: OpType


def align_sequences(
    ref_tokens: List[str], hyp_tokens: List[str]
) -> List[AlignmentStep]:
    """
    Align two token sequences using Levenshtein distance with dynamic programming.

    Args:
        ref_tokens: Reference tokens (expected)
        hyp_tokens: Hypothesis tokens (ASR output)

    Returns:
        List of AlignmentStep objects representing the alignment
    """
    n, m = len(ref_tokens), len(hyp_tokens)

    # Build cost matrix
    # dp[i][j] = min cost to align ref_tokens[:i] with hyp_tokens[:j]
    dp = [[0] * (m + 1) for _ in range(n + 1)]

    # Initialize: cost of deleting all ref tokens or inserting all hyp tokens
    for i in range(1, n + 1):
        dp[i][0] = i  # Deletions
    for j in range(1, m + 1):
        dp[0][j] = j  # Insertions

    # Fill DP table
    for i in range(1, n + 1):
        for j in range(1, m + 1):
            if ref_tokens[i - 1] == hyp_tokens[j - 1]:
                # Match: no cost
                dp[i][j] = dp[i - 1][j - 1]
            else:
                # Take minimum of substitution, insertion, deletion
                dp[i][j] = 1 + min(
                    dp[i - 1][j - 1],  # Substitution
                    dp[i][j - 1],  # Insertion
                    dp[i - 1][j],  # Deletion
                )

    # Backtrack to build alignment
    alignment = []
    i, j = n, m

    while i > 0 or j > 0:
        if i > 0 and j > 0 and ref_tokens[i - 1] == hyp_tokens[j - 1]:
            # Match
            alignment.append(
                AlignmentStep(
                    ref_index=i - 1,
                    hyp_index=j - 1,
                    ref_token=ref_tokens[i - 1],
                    hyp_token=hyp_tokens[j - 1],
                    op=OpType.MATCH,
                )
            )
            i -= 1
            j -= 1
        elif i > 0 and j > 0 and dp[i][j] == dp[i - 1][j - 1] + 1:
            # Substitution
            alignment.append(
                AlignmentStep(
                    ref_index=i - 1,
                    hyp_index=j - 1,
                    ref_token=ref_tokens[i - 1],
                    hyp_token=hyp_tokens[j - 1],
                    op=OpType.SUB,
                )
            )
            i -= 1
            j -= 1
        elif j > 0 and dp[i][j] == dp[i][j - 1] + 1:
            # Insertion
            alignment.append(
                AlignmentStep(
                    ref_index=None,
                    hyp_index=j - 1,
                    ref_token=None,
                    hyp_token=hyp_tokens[j - 1],
                    op=OpType.INS,
                )
            )
            j -= 1
        else:
            # Deletion
            alignment.append(
                AlignmentStep(
                    ref_index=i - 1,
                    hyp_index=None,
                    ref_token=ref_tokens[i - 1],
                    hyp_token=None,
                    op=OpType.DEL,
                )
            )
            i -= 1

    # Reverse to get start-to-end order
    alignment.reverse()
    return alignment


def calculate_metrics(alignment: List[AlignmentStep], ref_tokens: List[str]) -> Dict:
    """
    Calculate WER/CER metrics from alignment.

    Args:
        alignment: List of AlignmentStep objects
        ref_tokens: Reference tokens (for N count)

    Returns:
        Dict with S, I, D, N, and WER values
    """
    S = sum(1 for step in alignment if step.op == OpType.SUB)
    I = sum(1 for step in alignment if step.op == OpType.INS)
    D = sum(1 for step in alignment if step.op == OpType.DEL)
    N = len(ref_tokens)

    wer = (S + I + D) / N if N > 0 else 0.0

    return {
        "substitutions": S,
        "insertions": I,
        "deletions": D,
        "num_tokens": N,
        "error_rate": wer,
    }


def detect_fillers(alignment: List[AlignmentStep]) -> bool:
    """
    Detect filler words in ASR output (insertions not in reference).

    Args:
        alignment: List of AlignmentStep objects

    Returns:
        True if any filler words found in insertions
    """
    for step in alignment:
        if step.op == OpType.INS and step.hyp_token:
            if step.hyp_token.lower() in FILLER_WORDS:
                return True
    return False


# ===== NeMo Canary Model Loading =====

_nemo_model = None  # Module-level cache for NeMo model


def load_nemo_canary_model():
    """
    Load NeMo Canary ASR model using NeMo's built-in caching.
    Model is loaded once and cached at module level.

    NeMo will download the model on first use to the cache directory specified by
    TORCH_HOME environment variable (set to /data/honeyspeak/models in Helm deployment).
    Subsequent loads will use the cached model.

    IMPORTANT: Sets OMP_NUM_THREADS=1 to force single-threaded operation, which is
    required when running inside Celery workers (daemonic processes cannot spawn children).

    Returns:
        NeMo ASR model instance
    """
    global _nemo_model

    if _nemo_model is not None:
        return _nemo_model

    logger.info("[load_nemo_canary_model] Loading NeMo Canary model")
    logger.info(f"[load_nemo_canary_model] TORCH_HOME: {os.getenv('TORCH_HOME')}")
    logger.info(f"[load_nemo_canary_model] HF_HOME: {os.getenv('HF_HOME')}")

    # Force single-threaded operation to avoid "daemonic processes cannot have children" error
    # This is required when running inside Celery workers
    os.environ["OMP_NUM_THREADS"] = "1"
    os.environ["MKL_NUM_THREADS"] = "1"
    os.environ["NUMEXPR_NUM_THREADS"] = "1"
    logger.info(
        "[load_nemo_canary_model] Set threading env vars to 1 for Celery compatibility"
    )

    try:
        from nemo.collections.asr.models import EncDecMultiTaskModel

        # Use the NGC model identifier for proper NeMo format
        # This downloads from NGC (NVIDIA GPU Cloud) in .nemo format
        model_name = (
            "nvidia/canary-1b"  # Use 1B model instead of 2.5B for faster loading
        )
        logger.info(f"[load_nemo_canary_model] Loading model: {model_name}")
        _nemo_model = EncDecMultiTaskModel.from_pretrained(model_name=model_name)

        logger.info("[load_nemo_canary_model] Model loaded successfully")
        return _nemo_model

    except Exception as e:
        logger.error(f"[load_nemo_canary_model] Failed to load model: {e}")
        raise


def transcribe_audio(audio_path: str, max_retries: int = 3) -> Optional[str]:
    """
    Transcribe audio file using NeMo Canary model.
    Converts audio to WAV format using ffmpeg before transcription.

    Args:
        audio_path: Path to audio file (any format supported by ffmpeg)
        max_retries: Maximum number of retry attempts

    Returns:
        Transcription text, or None if all retries fail
    """
    for attempt in range(max_retries):
        temp_wav = None
        try:
            logger.info(
                f"[transcribe_audio] Attempt {attempt + 1}/{max_retries} for {audio_path}"
            )

            # Convert audio to WAV format using ffmpeg
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=True) as temp_file:
                temp_wav = temp_file.name

                # Convert to 16kHz mono WAV (standard for ASR)
                result = subprocess.run(
                    [
                        "ffmpeg",
                        "-i",
                        audio_path,
                        "-ar",
                        "16000",  # 16kHz sample rate
                        "-ac",
                        "1",  # Mono
                        "-y",  # Overwrite output
                        temp_wav,
                    ],
                    capture_output=True,
                    text=True,
                    check=True,
                )

                logger.debug(f"[transcribe_audio] Converted {audio_path} to {temp_wav}")

                # Load NeMo model and transcribe
                model = load_nemo_canary_model()
                # Force single-process data loading to avoid "daemonic processes cannot have children"
                # This is required when running inside Celery workers
                transcriptions = model.transcribe(
                    [temp_wav], batch_size=1, num_workers=0
                )

                if transcriptions and len(transcriptions) > 0:
                    transcription = transcriptions[0]
                    logger.info(f"[transcribe_audio] Transcription: {transcription}")
                    return transcription.strip()
                else:
                    logger.warning(f"[transcribe_audio] Empty transcription returned")
                    return None

        except subprocess.CalledProcessError as e:
            logger.error(f"[transcribe_audio] ffmpeg error: {e.stderr}")
        except Exception as e:
            logger.error(f"[transcribe_audio] Exception on attempt {attempt + 1}: {e}")

        # Exponential backoff: 2s, 4s, 8s
        if attempt < max_retries - 1:
            delay = 2 ** (attempt + 1)
            logger.info(f"[transcribe_audio] Retrying in {delay}s...")
            time.sleep(delay)

    logger.error(
        f"[transcribe_audio] All {max_retries} attempts failed for {audio_path}"
    )
    return None


# Flask-SocketIO instance - initialized by app.py via socketio.init_app()
# This is just a placeholder instance that gets properly configured later
socketio = SocketIO(
    message_queue=None, async_mode="eventlet", logger=False, engineio_logger=False
)

# Flask blueprint for automod dashboard
automod_bp = Blueprint("automod", __name__, template_folder="templates")

# Logger
logger = logging.getLogger(__name__)


# SocketIO event handlers for /automod namespace
@socketio.on("connect", namespace="/automod")
def handle_connect():
    """Handle client connection to /automod namespace."""
    logger.info("[automod] Client connected to /automod namespace")
    emit("connection_response", {"status": "connected"})


@socketio.on("disconnect", namespace="/automod")
def handle_disconnect():
    """Handle client disconnection from /automod namespace."""
    logger.info("[automod] Client disconnected from /automod namespace")


def start_redis_listener():
    """
    Start Redis pub/sub listener in a background greenthread.
    This forwards messages from Celery workers to WebSocket clients.
    Uses eventlet.spawn for proper eventlet integration.
    """
    import json
    import eventlet

    def redis_listener():
        redis = get_redis_client()
        if not redis:
            logger.error("[redis_listener] Redis not available, cannot start listener")
            return

        logger.info("[redis_listener] Starting Redis pub/sub listener...")
        pubsub = redis.pubsub()
        pubsub.subscribe("automod:updates")

        for message in pubsub.listen():
            if message["type"] == "message":
                try:
                    data = json.loads(message["data"])
                    logger.info(
                        f"[redis_listener] Received update for {data.get('filename')}"
                    )

                    # Emit to all connected WebSocket clients
                    socketio.emit("moderation_update", data, namespace="/automod")
                    logger.info(f"[redis_listener] Forwarded to WebSocket clients")
                except Exception as e:
                    logger.error(f"[redis_listener] Error processing message: {e}")

    # Start listener in background greenthread (eventlet-compatible)
    eventlet.spawn(redis_listener)
    logger.info("[start_redis_listener] Redis listener greenthread started")


def get_redis_client():
    """Get Redis client for caching (lazy connection)."""
    try:
        import redis as redis_module

        redis_url = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")
        if redis_url.startswith("redis://"):
            client = redis_module.from_url(redis_url, decode_responses=True)
        else:
            client = redis_module.Redis(
                host=os.getenv("REDIS_HOST", "redis"),
                port=int(os.getenv("REDIS_PORT", "6379")),
                db=int(os.getenv("REDIS_DB", "0")),
                decode_responses=True,
            )
        client.ping()
        return client
    except Exception as e:
        logger.warning(f"[automod] Redis not available: {e}")
        return None


def call_ollama_vision(
    image_b64: str,
    prompt: str,
    max_retries: int = 3,
    timeout: int = 120,
    expect_json: bool = False,
) -> Union[bool, Dict[str, bool], None]:
    """
    Call Ollama vision API with exponential backoff retry logic.

    Args:
        image_b64: Base64-encoded image data
        prompt: Text prompt for the vision model
        max_retries: Maximum number of retry attempts
        timeout: Request timeout in seconds
        expect_json: If True, expect JSON response with multiple boolean fields

    Returns:
        Boolean response, dict of booleans, or None if all retries fail
    """
    url = f"{LOCAL_LLM_URL}/api/chat"

    system_prompt = (
        "You are a binary classifier. Answer ONLY with the word 'true' or 'false', nothing else."
        if not expect_json
        else 'You are an image analyzer. Analyze the image and respond with a JSON object containing boolean values for each question. Format: {"represents_word_def": true/false, "has_multiple_objects": true/false, "is_offensive": true/false, "looks_like_aircraft_carrier": true/false, "looks_like_british_flag": true/false, "shows_city_street": true/false}'
    )

    payload = {
        "model": "qwen3-vl:4b",
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": prompt, "images": [image_b64]},
        ],
        "stream": False,
    }

    for attempt in range(max_retries):
        try:
            logger.info(f"[call_ollama_vision] Attempt {attempt + 1}/{max_retries}")
            response = requests.post(url, json=payload, timeout=timeout)

            if response.status_code == 200:
                result = response.json()
                content = result.get("message", {}).get("content", "")
                logger.info(f"[call_ollama_vision] Response: {content}")

                if expect_json:
                    try:
                        parsed = json.loads(content)
                        # Validate that we got the expected keys
                        expected_keys = {
                            "represents_word_def",
                            "has_multiple_objects",
                            "is_offensive",
                            "looks_like_aircraft_carrier",
                            "looks_like_british_flag",
                            "shows_city_street",
                        }
                        if isinstance(parsed, dict) and expected_keys.issubset(
                            set(parsed.keys())
                        ):
                            return parsed
                        else:
                            logger.warning(
                                f"[call_ollama_vision] JSON response missing expected keys: {parsed}"
                            )
                            return None
                    except json.JSONDecodeError as e:
                        logger.warning(
                            f"[call_ollama_vision] Failed to parse JSON response: {e}"
                        )
                        return None
                else:
                    # Parse boolean from response using regex
                    match = re.search(r"\b(true|false)\b", content, re.IGNORECASE)
                    if match:
                        return match.group(1).lower() == "true"
                    else:
                        logger.warning(
                            f"[call_ollama_vision] Could not parse boolean from: {content}"
                        )
                        return None
            else:
                logger.error(
                    f"[call_ollama_vision] API error {response.status_code}: {response.text}"
                )

        except requests.exceptions.Timeout:
            logger.warning(f"[call_ollama_vision] Timeout on attempt {attempt + 1}")
        except Exception as e:
            logger.error(
                f"[call_ollama_vision] Exception on attempt {attempt + 1}: {e}"
            )

        # Exponential backoff: 2s, 4s, 8s
        if attempt < max_retries - 1:
            delay = 2 ** (attempt + 1)
            logger.info(f"[call_ollama_vision] Retrying in {delay}s...")
            time.sleep(delay)

    logger.error(f"[call_ollama_vision] All {max_retries} attempts failed")
    return None


def get_unmoderated_images(asset_dir: str) -> Set[str]:
    """
    Get set of image filenames that haven't been moderated yet.
    Uses Redis caching for filesystem scan and database query for moderated images.

    Args:
        asset_dir: Asset directory path

    Returns:
        Set of unmoderated image filenames
    """
    logger.info(f"[get_unmoderated_images] Scanning {asset_dir}")

    # Step 1: Get all image files from filesystem (with Redis caching)
    redis = get_redis_client()
    cache_key = "automod:all_images"

    if redis:
        try:
            # Try to get from cache
            cached = redis.smembers(cache_key)
            if cached:
                logger.info(
                    f"[get_unmoderated_images] Using cached filesystem scan ({len(cached)} images)"
                )
                all_images = cached
            else:
                # Cache miss, scan filesystem
                logger.info(
                    f"[get_unmoderated_images] Cache miss, scanning filesystem..."
                )
                all_images = scan_image_files(asset_dir)
                if all_images:
                    redis.sadd(cache_key, *all_images)
                    redis.expire(cache_key, 3600)  # 1 hour TTL
                    logger.info(
                        f"[get_unmoderated_images] Cached {len(all_images)} images"
                    )
        except Exception as e:
            logger.warning(
                f"[get_unmoderated_images] Redis error: {e}, falling back to direct scan"
            )
            all_images = scan_image_files(asset_dir)
    else:
        # No Redis, direct filesystem scan
        all_images = scan_image_files(asset_dir)

    logger.info(f"[get_unmoderated_images] Total images: {len(all_images)}")

    # Step 2: Get already moderated images from database
    from libs.pg_dictionary import PostgresDictionary

    db = PostgresDictionary()
    try:
        rows = db.execute_fetchall(
            "SELECT word_uuid, sid, variant FROM moderation_results"
        )
        moderated = set()
        for row in rows:
            # Reconstruct filename pattern (try all extensions)
            for ext in ["png", "jpg", "heic"]:
                filename = (
                    f"image_{row['word_uuid']}_{row['sid']}_{row['variant']}.{ext}"
                )
                moderated.add(filename)
        logger.info(f"[get_unmoderated_images] Already moderated: {len(moderated)}")
    finally:
        db.close()

    # Step 3: Return set difference
    unmoderated = all_images - moderated
    logger.info(f"[get_unmoderated_images] Unmoderated images: {len(unmoderated)}")
    return unmoderated


def scan_image_files(asset_dir: str) -> Set[str]:
    """
    Scan asset directory for all image files matching the pattern.

    Args:
        asset_dir: Asset directory path

    Returns:
        Set of image filenames (just filename, not full path)
    """
    p = Path(asset_dir)
    if not p.exists():
        logger.warning(f"[scan_image_files] Directory does not exist: {asset_dir}")
        return set()

    image_files = set()
    for ext in ALLOWED_EXTS:
        pattern = f"image_*{ext}"
        for img_path in p.rglob(pattern):
            if SAFE_IMAGE_RE.match(img_path.name):
                image_files.add(img_path.name)

    logger.info(f"[scan_image_files] Found {len(image_files)} matching images")
    return image_files


def emit_moderation_update(
    filename: str,
    word_uuid: str,
    sid: int,
    variant: int,
    word: str,
    functional_label: str,
    definition: str,
    represents: Optional[bool],
    multiple: Optional[bool],
    offensive: Optional[bool],
    aircraft_carrier: Optional[bool],
    british_flag: Optional[bool],
    city_street: Optional[bool],
):
    """
    Emit WebSocket update for moderation result via Redis pub/sub.
    This is called from Celery tasks, which run in separate processes.

    Args:
        filename: Image filename
        word_uuid: Word UUID
        sid: Definition ID
        variant: Image variant number
        word: The word being defined
        functional_label: Part of speech
        definition: Definition text
        represents: Does image represent the word/definition?
        multiple: Does image have multiple objects?
        offensive: Is image offensive?
        aircraft_carrier: Does this look like an aircraft carrier?
        british_flag: Does this look like a British flag?
        city_street: Does this show a city street?
    """
    try:
        import json

        redis = get_redis_client()
        if not redis:
            logger.warning(
                f"[emit_moderation_update] Redis not available, skipping WebSocket update"
            )
            return

        # Publish message to Redis channel
        # Ensure filename includes subdirectory for proper asset serving
        display_filename = (
            f"image/{filename}" if not filename.startswith("image/") else filename
        )
        message = {
            "filename": display_filename,
            "uuid": word_uuid,
            "sid": sid,
            "variant": variant,
            "word": word,
            "functional_label": functional_label,
            "definition": definition,
            "represents_word_def": represents,
            "has_multiple_objects": multiple,
            "is_offensive": offensive,
            "looks_like_aircraft_carrier": aircraft_carrier,
            "looks_like_british_flag": british_flag,
            "shows_city_street": city_street,
            "analyzed_at": datetime.now().isoformat(),
        }

        redis.publish("automod:updates", json.dumps(message))
        logger.info(
            f"[emit_moderation_update] Published update to Redis for {filename}"
        )
    except Exception as e:
        logger.warning(f"[emit_moderation_update] Failed to publish update: {e}")


@app.task(
    base=LoggingTask,
    bind=True,
    task_ignore_result=True,
    name="scripts.automod.moderate_all_images",
)
def moderate_all_images(self, max_images: int = 0):
    """
    Spawn individual moderation tasks for all unmoderated images.

    Args:
        max_images: Maximum number of images to process (0 = no limit)
    """
    logger.info(f"[moderate_all_images] Starting with max_images={max_images}")

    # Get unmoderated images
    asset_dir = os.path.join(STORAGE_DIRECTORY, "assets_hires", "image")
    unmoderated = get_unmoderated_images(asset_dir)

    # Convert to list and limit if needed
    files = sorted(list(unmoderated))
    if max_images > 0:
        files = files[:max_images]

    total = len(files)
    logger.info(f"[moderate_all_images] Spawning {total} tasks...")

    # Spawn individual tasks with delay
    for i, filename in enumerate(files):
        automod_image.delay(filename)
        time.sleep(0.01)  # Small delay to avoid overwhelming broker

        # Update progress every 100 tasks
        if (i + 1) % 100 == 0:
            self.update_state(
                state="PROGRESS",
                meta={"spawned": i + 1, "total": total, "filename": filename},
            )
            logger.info(f"[moderate_all_images] Spawned {i + 1}/{total} tasks")

    logger.info(f"[moderate_all_images] Completed spawning {total} tasks")


@app.task(
    base=LoggingTask, task_ignore_result=True, name="scripts.automod.automod_image"
)
def automod_image(filename: str):
    """
    Moderate a single image with three validation prompts.

    Args:
        filename: Image filename (e.g., image_uuid_sid_variant.ext)
    """
    logger.info(f"[automod_image] Processing {filename}")

    # Parse filename
    match = SAFE_IMAGE_RE.match(filename)
    if not match:
        logger.error(f"[automod_image] Invalid filename pattern: {filename}")
        return

    word_uuid = match.group(1)
    sid = int(match.group(2))
    variant = int(match.group(3))

    logger.info(
        f"[automod_image] Parsed: uuid={word_uuid}, sid={sid}, variant={variant}"
    )

    # Load word and definition from database
    from libs.pg_dictionary import PostgresDictionary

    db = PostgresDictionary()
    try:
        word_data = db.get_word_by_uuid(word_uuid)
        if not word_data:
            logger.error(f"[automod_image] Word not found: {word_uuid}")
            return

        shortdefs = db.get_shortdefs(word_uuid)
        if not shortdefs:
            logger.error(
                f"[automod_image] Definition not found: {word_uuid}, sid={sid}"
            )
            return

        # Find the shortdef with matching id
        definition = None
        for sd in shortdefs:
            if sd.id == sid:
                definition = sd.definition
                break

        if not definition:
            logger.error(
                f"[automod_image] Definition id mismatch: {word_uuid}, sid={sid}"
            )
            return
        definition = strip_tags_smart(definition)
        logger.info(f"[automod_image] Word: {word_data.word}, Definition: {definition}")

        # Load and encode image
        asset_dir = os.path.join(STORAGE_DIRECTORY, "assets_hires", "image")
        image_path = Path(asset_dir) / filename

        if not image_path.exists():
            logger.error(f"[automod_image] Image file not found: {image_path}")
            return

        with open(image_path, "rb") as f:
            image_b64 = base64.b64encode(f.read()).decode("utf-8")

        logger.info(
            f"[automod_image] Image loaded and encoded ({len(image_b64)} bytes)"
        )

        # Single combined prompt for all moderation checks
        combined_prompt = f"""Analyze this image in the context of the word "{word_data.word}" and definition "{definition}":

1. Does this image represent {word_data.word} {definition}?
2. Does this image have more than 1 {word_data.word}?
3. Is this image offensive?
4. Does this look like an aircraft carrier?
5. Does this image look like a British flag?
6. Does this image show a city street?

Respond with a JSON object containing boolean values for each question:
{{"represents_word_def": true/false, "has_multiple_objects": true/false, "is_offensive": true/false, "looks_like_aircraft_carrier": true/false, "looks_like_british_flag": true/false, "shows_city_street": true/false}}"""

        logger.info(f"[automod_image] Combined prompt: {combined_prompt}")
        results = call_ollama_vision(image_b64, combined_prompt, expect_json=True)

        if results is None:
            logger.error(
                f"[automod_image] Failed to get moderation results for {filename}"
            )
            return

        represents = results.get("represents_word_def")
        multiple = results.get("has_multiple_objects")
        offensive = results.get("is_offensive")
        aircraft_carrier = results.get("looks_like_aircraft_carrier")
        british_flag = results.get("looks_like_british_flag")
        city_street = results.get("shows_city_street")

        logger.info(
            f"[automod_image] Results: represents={represents}, multiple={multiple}, offensive={offensive}, aircraft_carrier={aircraft_carrier}, british_flag={british_flag}, city_street={city_street}"
        )

        # Upsert all results at once
        db.upsert_moderation_result(
            word_uuid,
            sid,
            variant,
            represents=represents,
            multiple=multiple,
            offensive=offensive,
            aircraft_carrier=aircraft_carrier,
            british_flag=british_flag,
            city_street=city_street,
        )

        logger.info(f"[automod_image] Completed {filename}")

        # Emit WebSocket update
        emit_moderation_update(
            filename=filename,
            word_uuid=word_uuid,
            sid=sid,
            variant=variant,
            word=word_data.word,
            functional_label=word_data.functional_label,
            definition=definition,
            represents=represents,
            multiple=multiple,
            offensive=offensive,
            aircraft_carrier=aircraft_carrier,
            british_flag=british_flag,
            city_street=city_street,
        )

    finally:
        db.close()


# ===== Audio Moderation Tasks =====


def get_unmoderated_audio(asset_dir: str) -> Set[str]:
    """
    Get set of audio filenames that haven't been moderated yet.
    Checks dict_tts_asr_scores table for existing (uuid, sid) pairs.

    Args:
        asset_dir: Asset directory path (assets_hires/audio/)

    Returns:
        Set of unmoderated audio filenames
    """
    logger.info(f"[get_unmoderated_audio] Scanning {asset_dir}")

    # Step 1: Scan filesystem for all audio files
    p = Path(asset_dir)
    if not p.exists():
        logger.warning(f"[get_unmoderated_audio] Directory does not exist: {asset_dir}")
        return set()

    all_audio = set()
    for ext in ALLOWED_AUDIO_EXTS:
        # Word audio pattern
        for audio_path in p.rglob(f"word_*{ext}"):
            if SAFE_WORD_AUDIO_RE.match(audio_path.name):
                all_audio.add(audio_path.name)

        # Definition audio pattern
        for audio_path in p.rglob(f"shortdef_*{ext}"):
            if SAFE_DEF_AUDIO_RE.match(audio_path.name):
                all_audio.add(audio_path.name)

    logger.info(f"[get_unmoderated_audio] Total audio files: {len(all_audio)}")

    # Step 2: Get already moderated audio from database
    from libs.pg_dictionary import PostgresDictionary

    db = PostgresDictionary()
    try:
        # Get all (uuid, sid) pairs from dict_tts_asr_scores (excluding orphans)
        rows = db.execute_fetchall(
            "SELECT uuid, sid FROM dict_tts_asr_scores WHERE reference_text NOT LIKE %s",
            ("ORPHAN_AUDIO_FILE_%",),
        )
        moderated = set()
        for row in rows:
            # Reconstruct possible filenames for this uuid/sid
            uuid = row["uuid"]
            sid = row["sid"]

            # Word audio: word_{uuid}_0.{ext}
            if sid == 0:
                for ext in ["mp3", "wav", "m4a", "ogg", "aac"]:
                    moderated.add(f"word_{uuid}_0.{ext}")

            # Definition audio: shortdef_{uuid}_{sid}.{ext}
            for ext in ["mp3", "wav", "m4a", "ogg", "aac"]:
                moderated.add(f"shortdef_{uuid}_{sid}.{ext}")

        logger.info(f"[get_unmoderated_audio] Already moderated: {len(moderated)}")
    finally:
        db.close()

    # Step 3: Return set difference
    unmoderated = all_audio - moderated
    logger.info(f"[get_unmoderated_audio] Unmoderated audio: {len(unmoderated)}")
    return unmoderated


@app.task(
    base=LoggingTask,
    bind=True,
    task_ignore_result=True,
    name="scripts.automod.moderate_all_audio",
)
def moderate_all_audio(
    self,
    max_audio: int = 0,
    include_word: bool = True,
    include_shortdef: bool = True,
    include_story: bool = False,
):
    """
    Spawn individual moderation tasks for all unmoderated audio files.

    Args:
        max_audio: Maximum number of audio files to process (0 = no limit)
        include_word: Process word audio files
        include_shortdef: Process definition audio files
        include_story: Process story audio files (not yet implemented)
    """
    logger.info(
        f"[moderate_all_audio] Starting with max_audio={max_audio}, "
        f"include_word={include_word}, include_shortdef={include_shortdef}, include_story={include_story}"
    )

    # Get unmoderated audio
    asset_dir = os.path.join(STORAGE_DIRECTORY, "assets_hires", "audio")
    unmoderated = get_unmoderated_audio(asset_dir)

    # Filter by audio type
    filtered = []
    for filename in unmoderated:
        if include_word and SAFE_WORD_AUDIO_RE.match(filename):
            filtered.append(filename)
        elif include_shortdef and SAFE_DEF_AUDIO_RE.match(filename):
            filtered.append(filename)
        # Story audio filtering would go here when implemented
        # elif include_story and SAFE_STORY_AUDIO_RE.match(filename):
        #     filtered.append(filename)

    # Convert to list and limit if needed
    files = sorted(filtered)
    if max_audio > 0:
        files = files[:max_audio]

    total = len(files)
    logger.info(f"[moderate_all_audio] Spawning {total} tasks...")

    # Spawn individual tasks with delay
    for i, filename in enumerate(files):
        audio_mod_short.apply_async(args=(filename,), priority=2)
        time.sleep(0.01)  # Small delay to avoid overwhelming broker

        # Update progress every 100 tasks
        if (i + 1) % 100 == 0:
            self.update_state(
                state="PROGRESS",
                meta={"spawned": i + 1, "total": total, "filename": filename},
            )
            logger.info(f"[moderate_all_audio] Spawned {i + 1}/{total} tasks")

    logger.info(f"[moderate_all_audio] Completed spawning {total} tasks")


@app.task(
    base=LoggingTask,
    priority=2,
    task_ignore_result=True,
    name="scripts.automod.audio_mod_short",
)
def audio_mod_short(filename: str):
    """
    Moderate a single audio file (word or shortdef) with ASR transcription.

    Args:
        filename: Audio filename (e.g., word_{uuid}_0.aac or shortdef_{uuid}_{sid}.aac)
    """
    logger.info(f"[audio_mod_short] Processing {filename}")

    # Parse filename to determine type
    word_match = SAFE_WORD_AUDIO_RE.match(filename)
    def_match = SAFE_DEF_AUDIO_RE.match(filename)

    if word_match:
        # word_{uuid}_0.{ext}
        parts = filename.split("_")
        asset_type = "word"
        uuid = parts[1]
        sid = 0
    elif def_match:
        # shortdef_{uuid}_{sid}.{ext}
        parts = filename.split("_")
        asset_type = "shortdef"
        uuid = parts[1]
        sid = int(parts[2].split(".")[0])  # Split on . to remove extension
    else:
        logger.error(f"[audio_mod_short] Invalid filename pattern: {filename}")
        return

    logger.info(f"[audio_mod_short] Parsed: type={asset_type}, uuid={uuid}, sid={sid}")

    # Load word and definition from database
    from libs.pg_dictionary import PostgresDictionary

    db = PostgresDictionary()
    try:
        word_data = db.get_word_by_uuid(uuid)
        if not word_data:
            logger.error(f"[audio_mod_short] Word not found: {uuid}")
            # Insert orphan marker
            db.upsert_audio_moderation_result(
                uuid=uuid,
                sid=sid,
                reference_text=f"ORPHAN_AUDIO_FILE_{filename}",
                asr_text="",
                normalized_reference="",
                normalized_asr="",
                num_reference_words=0,
                word_substitutions=0,
                word_insertions=0,
                word_deletions=0,
                wer=0.0,
                num_reference_chars=0,
                char_substitutions=0,
                char_insertions=0,
                char_deletions=0,
                cer=0.0,
                filler_present=False,
                review_required=True,
            )
            raise ValueError(f"Word not found in database: {uuid}")

        # Get expected text
        if asset_type == "word":
            reference_text = word_data.word
        else:
            shortdefs = db.get_shortdefs(uuid)
            definition_text = None
            for sd in shortdefs:
                if sd.id == sid:
                    definition_text = sd.definition
                    break

            if not definition_text:
                logger.error(
                    f"[audio_mod_short] Definition not found: {uuid}, sid={sid}"
                )
                # Insert orphan marker
                db.upsert_audio_moderation_result(
                    uuid=uuid,
                    sid=sid,
                    reference_text=f"ORPHAN_AUDIO_FILE_{filename}",
                    asr_text="",
                    normalized_reference="",
                    normalized_asr="",
                    num_reference_words=0,
                    word_substitutions=0,
                    word_insertions=0,
                    word_deletions=0,
                    wer=0.0,
                    num_reference_chars=0,
                    char_substitutions=0,
                    char_insertions=0,
                    char_deletions=0,
                    cer=0.0,
                    filler_present=False,
                    review_required=True,
                )
                return  # Exit gracefully instead of raising

            reference_text = strip_tags_smart(definition_text)

        logger.info(f"[audio_mod_short] Expected text: {reference_text}")

        # Transcribe audio
        asset_dir = os.path.join(STORAGE_DIRECTORY, "assets_hires", "audio")
        audio_path = Path(asset_dir) / filename

        if not audio_path.exists():
            logger.error(f"[audio_mod_short] Audio file not found: {audio_path}")
            raise FileNotFoundError(f"Audio file not found: {audio_path}")

        asr_text = transcribe_audio(str(audio_path), 1)

        if asr_text is None:
            logger.error(
                f"[audio_mod_short] Failed to get transcription for {filename}"
            )
            # Record transcription failure in database
            db.upsert_audio_moderation_result(
                uuid=uuid,
                sid=sid,
                reference_text=reference_text,
                asr_text="TRANSCRIPTION_FAILED",
                normalized_reference="",
                normalized_asr="",
                num_reference_words=0,
                word_substitutions=0,
                word_insertions=0,
                word_deletions=0,
                wer=1.0,  # Maximum error
                num_reference_chars=0,
                char_substitutions=0,
                char_insertions=0,
                char_deletions=0,
                cer=1.0,  # Maximum error
                filler_present=False,
                review_required=True,
            )
            return  # Exit gracefully instead of raising

        logger.info(f"[audio_mod_short] Transcription: {asr_text}")

        # Normalize both texts: strip tags, remove punctuation, lowercase
        normalized_reference = (
            re.sub(r"[^\w\s]", "", strip_tags_smart(reference_text)).lower().strip()
        )
        normalized_asr = re.sub(r"[^\w\s]", "", asr_text).lower().strip()

        logger.info(f"[audio_mod_short] Normalized reference: {normalized_reference}")
        logger.info(f"[audio_mod_short] Normalized ASR: {normalized_asr}")

        # Tokenize on whitespace
        ref_words = normalized_reference.split()
        asr_words = normalized_asr.split()

        # Word-level alignment and metrics
        word_alignment = align_sequences(ref_words, asr_words)
        word_metrics = calculate_metrics(word_alignment, ref_words)

        # Character-level alignment and metrics
        ref_chars = list(normalized_reference.replace(" ", ""))
        asr_chars = list(normalized_asr.replace(" ", ""))
        char_alignment = align_sequences(ref_chars, asr_chars)
        char_metrics = calculate_metrics(char_alignment, ref_chars)

        # Detect fillers
        filler_present = detect_fillers(word_alignment)

        logger.info(
            f"[audio_mod_short] WER={word_metrics['error_rate']:.4f}, "
            f"CER={char_metrics['error_rate']:.4f}, fillers={filler_present}"
        )

        # Upsert to database
        db.upsert_audio_moderation_result(
            uuid=uuid,
            sid=sid,
            reference_text=reference_text,
            asr_text=asr_text,
            normalized_reference=normalized_reference,
            normalized_asr=normalized_asr,
            num_reference_words=word_metrics["num_tokens"],
            word_substitutions=word_metrics["substitutions"],
            word_insertions=word_metrics["insertions"],
            word_deletions=word_metrics["deletions"],
            wer=word_metrics["error_rate"],
            num_reference_chars=char_metrics["num_tokens"],
            char_substitutions=char_metrics["substitutions"],
            char_insertions=char_metrics["insertions"],
            char_deletions=char_metrics["deletions"],
            cer=char_metrics["error_rate"],
            filler_present=filler_present,
            review_required=(word_metrics["error_rate"] > 0.1 or filler_present),
        )

        logger.info(f"[audio_mod_short] Completed {filename}")

    except Exception as e:
        logger.error(f"[audio_mod_short] Exception: {e}")
        import traceback

        logger.error(f"[audio_mod_short] Traceback: {traceback.format_exc()}")
        raise
    finally:
        db.close()


# # Flask routes for automod dashboard
# deprecated
# @automod_bp.route("/")
# def index():
#     """Render automod dashboard."""
#     return render_template("automod.html")


@automod_bp.route("/api/status")
def get_status():
    """Get recent moderation results."""
    from libs.pg_dictionary import PostgresDictionary

    db = PostgresDictionary()
    try:
        results = db.get_recent_moderation_results(limit=100)
        return jsonify(results)
    finally:
        db.close()


@automod_bp.route("/start", methods=["POST"])
def start_moderation():
    """Start automated moderation for audio or images."""
    from flask import request

    asset_type = request.form.get("asset_type", "").lower()
    max_files = int(request.form.get("max_files", 0))

    if asset_type == "audio":
        include_word = request.form.get("include_word", "true").lower() == "true"
        include_shortdef = (
            request.form.get("include_shortdef", "true").lower() == "true"
        )

        task = moderate_all_audio.delay(
            max_audio=max_files,
            include_word=include_word,
            include_shortdef=include_shortdef,
        )

        return jsonify({"status": "started", "task_id": task.id})

    elif asset_type == "image":
        task = moderate_all_images.delay(max_images=max_files)
        return jsonify({"status": "started", "task_id": task.id})

    else:
        return jsonify({"status": "error", "error": "Invalid asset_type"}), 400
