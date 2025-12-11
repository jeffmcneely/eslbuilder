"""
GPU-intensive Celery tasks for honeyspeak-builder.
Contains tasks that require GPU resources (TTS, image generation).
"""

import os
import logging
import tempfile
import subprocess
from typing import Dict, Optional, Any
from pathlib import Path

from openai import OpenAI
from openai._exceptions import BadRequestError

from celery_config import celery_app, LoggingTask
from libs.celery_utils import get_storage_directory
from libs.openai_helpers import (
    call_openai_audio_non_streaming,
    call_openai_audio_streaming,
    call_openai_image,
    image_format,
    log_400_error,
    strip_tags,
    audio_format,
    strip_tags_smart,
)
from libs.comfy import generate_audio_via_comfy

# Import GPU-specific dependencies
# from scripts.libs.asset_ops import logger
from scripts.libs.openai_helpers import (
    audio_format,
    call_openai_audio_non_streaming,
    call_openai_audio_streaming,
    log_400_error,
    strip_tags,
)

logger = logging.getLogger(__name__)


def generate_audio_via_xtts(
    word: str,
    text: str,
    output_path: str,
    hf_home: Optional[str] = None,
    use_gpu: bool = True,
) -> Dict[str, Any]:
    """
    Generate audio using XTTS-v2 and convert to AAC using ffmpeg.

    Args:
        word: The word text (for logging)
        text: Text to synthesize
        output_path: Final output path for AAC file
        speaker_wav: Optional reference wav for voice cloning
        language: Language code
        hf_home: HuggingFace cache directory
        use_gpu: Use GPU for XTTS and ffmpeg

    Returns:
        Dict with 'status' and 'file' keys
    """
    try:
        # Get storage directory for models
        storage_dir = get_storage_directory()
        models_dir = storage_dir / "models"
        models_dir.mkdir(parents=True, exist_ok=True)

        # Set environment variables for model caching
        os.environ["COQUI_TOS_AGREED"] = "1"

        # TTS uses TTSDIR for its model cache location
        tts_cache = str(models_dir / "tts")
        os.environ["TTSDIR"] = tts_cache
        Path(tts_cache).mkdir(parents=True, exist_ok=True)
        logger.info(f"Using TTS model cache: {tts_cache}")

        # Set HuggingFace cache dir for any HF dependencies
        if hf_home:
            os.environ["HF_HOME"] = hf_home
        else:
            hf_home = str(models_dir / "huggingface")
            os.environ["HF_HOME"] = hf_home
            Path(hf_home).mkdir(parents=True, exist_ok=True)

        from TTS.api import TTS
        import torch

        # Check CUDA availability
        cuda_available = torch.cuda.is_available()
        if use_gpu and not cuda_available:
            logger.warning("GPU requested but CUDA not available, falling back to CPU")
            use_gpu = False

        # Download/load XTTS-v2 model
        tts_model = TTS(model_name="tts_models/multilingual/multi-dataset/xtts_v2")

        # Move model to GPU or CPU based on availability
        device = "cuda" if use_gpu and cuda_available else "cpu"
        logger.info(f"Moving TTS model to device: {device}")
        tts_model.to(device)

        # Use temp files for WAV and AAC
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as wav_tmp:
            wav_path = wav_tmp.name
        with tempfile.NamedTemporaryFile(suffix=".aac", delete=False) as aac_tmp:
            aac_path = aac_tmp.name

        # Generate WAV audio
        tts_model.tts_to_file(
            text=text,
            speaker_wav="sample.wav" or None,
            language="en",
            file_path=wav_path,
        )

        # Convert WAV to AAC using ffmpeg (try GPU, fallback to CPU)
        ffmpeg_cmd = [
            "ffmpeg",
            "-y",
            "-i",
            wav_path,
            "-c:a",
            "aac",
            aac_path,
        ]
        try:
            subprocess.run(
                ffmpeg_cmd, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE
            )
        except Exception as e:
            logger.error(f"ffmpeg conversion failed: {e}")
            return {"status": "error", "file": None, "error": str(e)}

        # Move AAC to final output path
        os.replace(aac_path, output_path)
        # Clean up temp WAV
        try:
            os.remove(wav_path)
        except Exception:
            pass

        logger.info(f"XTTS audio generated and converted to AAC: {output_path}")
        return {"status": "success", "file": output_path}
    except Exception as e:
        logger.error(f"XTTS audio generation failed: {e}")
        return {"status": "error", "file": None, "error": str(e)}


@celery_app.task(
    name="scripts.celery_gpu.generate_word_audio_task", base=LoggingTask, bind=True
)
def generate_word_audio_task(
    self,
    word: str,
    uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
) -> Dict:
    """Generate audio for a word using XTTS-v2."""
    logger.info(f"Generating word audio with XTTS-v2: {word} ({uuid})")
    logger.info(f"Word audio output_dir: {output_dir}")
    logger.info(f"output_dir exists: {os.path.exists(output_dir)}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)
    logger.info(f"Created/verified output_dir: {os.path.exists(output_dir)}")

    # Generate filename
    fname = os.path.join(output_dir, f"word_{uuid}_0.{audio_format}")

    # Check if file already exists
    if os.path.isfile(fname):
        logger.info(f"Skipping existing file: {fname}")
        return {"status": "skipped", "file": fname}

    # Strip HTML tags from word text
    text = strip_tags(word)
    if len(text) < 1:
        logger.warning(f"Text too short for audio: {fname}")
        return {"status": "skipped", "file": fname, "reason": "text_too_short"}

    logger.info(f"Generating audio for {fname}: '{text}'")

    # Get HF_HOME from storage directory
    storage_dir = get_storage_directory()
    hf_home = str(storage_dir / "models")
    logger.info(f"Using HF_HOME: {hf_home}")
    if audio_model == "comfy-tts":
        result = generate_audio_via_comfy(word=word, text=text, output_path=fname)
    # Call XTTS-v2 directly
    elif audio_model == "xtts-v2":
        result = generate_audio_via_xtts(
            word=word,
            text=text,
            output_path=fname,
            hf_home=hf_home,
            use_gpu=True,
        )

    logger.info(f"Word audio result: {result['status']}")

    if result.get("file"):
        logger.info(f"Generated file: {result['file']}")
        logger.info(f"File exists: {os.path.exists(result['file'])}")

    return result


def generate_definition_audio(
    definition: str,
    uuid: str,
    sid: int,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
    api_key: Optional[str] = None,
) -> Dict[str, str]:
    """
    Generate audio file for a definition.

    Args:
        definition: Definition text
        uuid: Word UUID
        sid: Shortdef ID (shortdef.id from database)
        output_dir: Output directory path
        audio_model: OpenAI TTS model
        audio_voice: Voice name
        api_key: OpenAI API key

    Returns:
        Dict with 'status' and 'file' keys
    """
    # Setup file logging for this function
    from datetime import datetime
    from celery_config import LOGS_DIR

    log_file = (
        LOGS_DIR / f"generate_definition_audio_{datetime.now().strftime('%Y%m%d')}.log"
    )
    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    )
    logger.addHandler(file_handler)

    try:
        fname = os.path.join(output_dir, f"shortdef_{uuid}_{sid}.{audio_format}")

        if os.path.isfile(fname):
            logger.info(f"Skipping existing file: {fname}")
            return {"status": "skipped", "file": fname}

        text = strip_tags_smart(definition)
        if len(text) < 10:
            logger.warning(f"Text too short for audio: {fname}")
            return {"status": "skipped", "file": fname, "reason": "text_too_short"}

        logger.info(f"Generating audio for {fname}: '{text[:50]}...'")

        # Special-case: send to ComfyUI server for the 'comfy-tts' model
        if audio_model == "comfy-tts":
            try:
                from libs.comfy import generate_audio_via_comfy

                safe_text = (
                    text.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")
                )
                return generate_audio_via_comfy(
                    word="", text=safe_text, output_path=fname
                )
            except Exception as e:
                logger.exception("comfy-tts helper failed: %s", e)
                return {"status": "error", "file": fname, "error": str(e)}
        else:
            client = OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))

            try:
                call_openai_audio_streaming(
                    client, audio_model, audio_voice, text, fname
                )
                logger.info(f"Successfully created: {fname}")
                return {"status": "success", "file": fname}
            except BadRequestError as bre:
                log_400_error(
                    bre,
                    text,
                    f"definition audio (model={audio_model}, voice={audio_voice})",
                )
                logger.error(f"400 error for {fname}: {bre}")
                return {"status": "error", "file": fname, "error": f"400: {str(bre)}"}
            except Exception as e:
                try:
                    audio_bytes = call_openai_audio_non_streaming(
                        client, audio_model, audio_voice, text
                    )
                    with open(fname, "wb") as f:
                        f.write(audio_bytes)
                    logger.info(f"Successfully created via non-streaming: {fname}")
                    return {"status": "success", "file": fname}
                except Exception as e2:
                    logger.error(f"Non-streaming also failed for {fname}: {e2}")
                    return {
                        "status": "error",
                        "file": fname,
                        "error": f"All: {str(e2)}",
                    }
    finally:
        logger.removeHandler(file_handler)
        file_handler.close()


@celery_app.task(
    name="scripts.celery_gpu.generate_definition_audio_task",
    base=LoggingTask,
    bind=True,
)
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


def generate_definition_image(
    definition: str,
    uuid: str,
    def_id: int,
    output_dir: str,
    word: str = "",
    i: int = 0,
    image_model: str = "gpt-image-1",
    image_size: str = "vertical",
    api_key: Optional[str] = None,
) -> Dict[str, str]:
    """
    Generate image file for a definition.

    Args:
        definition: Definition text
        uuid: Word UUID
        def_id: Definition ID
        output_dir: Output directory path
        word: The word being defined (optional, for context)
        i: Variant index (0 or 1)
        image_model: OpenAI image model
        image_size: Size specification (square/vertical/horizontal)
        api_key: OpenAI API key

    Returns:
        Dict with 'status' and 'file' keys
    """
    # Setup file logging for this function
    from datetime import datetime
    from celery_config import LOGS_DIR

    log_file = (
        LOGS_DIR / f"generate_definition_image_{datetime.now().strftime('%Y%m%d')}.log"
    )
    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    )
    logger.addHandler(file_handler)

    try:
        fname = os.path.join(output_dir, f"image_{uuid}_{def_id}_{i}.{image_format}")

        if os.path.isfile(fname):
            logger.info(f"Skipping existing file: {fname}")
            return {"status": "skipped", "file": fname}

        text = strip_tags_smart(definition)
        if len(text) < 10:
            logger.warning(f"Text too short for image: {fname}")
            return {"status": "skipped", "file": fname, "reason": "text_too_short"}

        # Determine size and aspect ratio
        size = "1024x1024"
        aspect_words = "square illustration (1:1 aspect)"

        if image_model == "gpt-image-1":
            if image_size == "vertical":
                size = "1024x1536"
                aspect_words = "vertical illustration (9:16 aspect)"
            elif image_size == "horizontal":
                size = "1536x1024"
                aspect_words = "horizontal illustration (16:9 aspect)"
            prompt = (
                f"Create flat vector illustration of high-contrast {aspect_words} picture "
                f"that represents: {word}. {text}"
            )
        elif image_model == "dall-e-3":
            if image_size == "vertical":
                size = "1024x1792"
                aspect_words = "vertical illustration (4:7 aspect)"
            elif image_size == "horizontal":
                size = "1792x1024"
                aspect_words = "horizontal illustration (7:4 aspect)"
            prompt = (
                f"Create flat vector illustration of high-contrast {aspect_words} picture "
                f"that represents: {word}. {text}"
            )
        elif image_model == "sdxl_turbo":
            size = "512x768"
            aspect_words = "vertical illustration (9:16 aspect)"
            prompt = (
                f"Create flat vector illustration of high-contrast {aspect_words} picture "
                f"that represents: {word}. {text}"
            )

        logger.info(f"Generating image for {fname} (size={size}, model={image_model})")

        # Special-case: send to ComfyUI server for the 'sdxl_turbo' workflow
        if image_model == "sdxl_turbo":
            # Delegate the ComfyUI-specific behavior to the sdxl_turbo helper module
            try:
                from .comfy import generate_image_via_comfy

                safe_prompt = (
                    prompt.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")
                )
                safe_word = (
                    word.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")
                )

                return generate_image_via_comfy(
                    word=safe_word, text=safe_prompt, output_path=fname
                )
            except Exception as e:
                logger.exception("sdxl_turbo helper failed: %s", e)
                return {"status": "error", "file": None, "error": str(e)}

        # Default: use OpenAI image API
        client = OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))
        try:
            result = call_openai_image(client, image_model, prompt, size)
            b64 = (
                result.data[0].b64_json if hasattr(result.data[0], "b64_json") else None
            )
            if not b64:
                raise ValueError("No image data returned from API")

            with open(fname, "wb") as f:
                f.write(base64.b64decode(b64))

            logger.info(f"Successfully created image: {fname}")
            return {"status": "success", "file": fname}
        except BadRequestError as bre:
            log_400_error(
                bre, text, f"image generation (model={image_model}, size={image_size})"
            )
            logger.error(f"400 error for {fname}: {bre}")
            return {"status": "error", "file": fname, "error": f"400: {str(bre)}"}
        except Exception as e:
            logger.error(f"Error generating image for {fname}: {e}")
            return {"status": "error", "file": fname, "error": str(e)}
    finally:
        logger.removeHandler(file_handler)
        file_handler.close()


@celery_app.task(
    name="scripts.celery_gpu.generate_definition_image_task",
    base=LoggingTask,
    bind=True,
)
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


def generate_story_audio(
    uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
    api_key: Optional[str] = None,
) -> Dict[str, int]:
    """
    Generate audio files for all paragraphs of a story.

    Args:
        uuid: Story UUID
        output_dir: Output directory path
        audio_model: OpenAI TTS model
        audio_voice: Voice name
        api_key: OpenAI API key

    Returns:
        Dict with 'status', 'generated', 'skipped', and 'errors' keys
    """
    from .pg_dictionary import PostgresDictionary

    logger.info(f"Generating story audio for UUID: {uuid}")

    # Get story paragraphs from database
    db = PostgresDictionary()
    paragraphs = db.get_story_paragraphs(uuid)
    db.close()

    if not paragraphs:
        logger.info(f"No paragraphs found for story {uuid}")
        return {"status": "success", "generated": 0, "skipped": 0, "errors": 0}

    logger.info(f"Processing {len(paragraphs)} paragraphs for story {uuid}")

    generated = 0
    skipped = 0
    errors = 0

    client = (
        OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))
        if audio_model != "comfy-tts"
        else None
    )

    for paragraph in paragraphs:
        fname = os.path.join(
            output_dir, f"story_{uuid}_{paragraph.paragraph_index}.{audio_format}"
        )

        if os.path.isfile(fname):
            logger.info(f"Skipping existing file: {fname}")
            skipped += 1
            continue

        text = strip_tags(paragraph.content)
        if len(text) < 1:
            logger.warning(f"Text too short for audio: {fname}")
            skipped += 1
            continue

        logger.info(f"Generating audio for {fname}: '{text[:50]}...'")

        # Special-case: send to ComfyUI server for the 'comfy-tts' model
        if audio_model == "comfy-tts":
            try:
                from libs.comfy import generate_audio_via_comfy

                safe_text = (
                    text.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")
                )
                result = generate_audio_via_comfy(
                    word="", text=safe_text, output_path=fname
                )
                if result["status"] == "success":
                    generated += 1
                elif result["status"] == "error":
                    errors += 1
                else:
                    skipped += 1
                continue
            except Exception as e:
                logger.exception("comfy-tts helper failed: %s", e)
                errors += 1
                continue
        else:
            # OpenAI API path
            try:
                call_openai_audio_streaming(
                    client, audio_model, audio_voice, text, fname
                )
                logger.info(f"Successfully created: {fname}")
                generated += 1
            except BadRequestError as bre:
                log_400_error(
                    bre, text, f"story audio (model={audio_model}, voice={audio_voice})"
                )
                logger.error(f"400 error for {fname}: {bre}")
                errors += 1
            except Exception as e:
                try:
                    audio_bytes = call_openai_audio_non_streaming(
                        client, audio_model, audio_voice, text
                    )
                    with open(fname, "wb") as f:
                        f.write(audio_bytes)
                    logger.info(f"Successfully created (fallback): {fname}")
                    generated += 1
                except Exception as ee:
                    logger.error(f"Error generating audio for {fname}: {ee}")
                    errors += 1

    logger.info(
        f"Story audio generation complete: {generated} generated, {skipped} skipped, {errors} errors"
    )
    return {
        "status": "success",
        "generated": generated,
        "skipped": skipped,
        "errors": errors,
    }


@celery_app.task(
    name="scripts.celery_gpu.generate_story_audio_task", base=LoggingTask, bind=True
)
def generate_story_audio_task(
    self,
    story_uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
) -> Dict:
    """Generate audio for all paragraphs of a story."""
    logger.info(f"Generating story audio: {story_uuid}")

    result = generate_story_audio(story_uuid, output_dir, audio_model, audio_voice)

    logger.info(
        f"Story audio result: {result['status']} (generated={result['generated']}, skipped={result['skipped']}, errors={result['errors']})"
    )
    return result


@celery_app.task(
    name="scripts.celery_gpu.generate_story_image_task", base=LoggingTask, bind=True
)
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


def generate_word_audio(
    word: str,
    uuid: str,
    output_dir: str,
    audio_model: str = "comfy-tts",
    audio_voice: str = "alloy",
    api_key: Optional[str] = None,
) -> Dict[str, str]:
    """
    Generate audio file for a word.

    Args:
        word: The word text
        uuid: Word UUID
        output_dir: Output directory path
        audio_model: OpenAI TTS model
        audio_voice: Voice name
        api_key: OpenAI API key

    Returns:
        Dict with 'status' and 'file' keys
    """
    # Setup file logging for this function
    from datetime import datetime
    from celery_config import LOGS_DIR

    log_file = LOGS_DIR / f"generate_word_audio_{datetime.now().strftime('%Y%m%d')}.log"
    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    )
    logger.addHandler(file_handler)

    try:
        fname = os.path.join(output_dir, f"word_{uuid}_0.{audio_format}")

        if os.path.isfile(fname):
            logger.info(f"Skipping existing file: {fname}")
            return {"status": "skipped", "file": fname}

        text = strip_tags(word)
        if len(text) < 1:
            logger.warning(f"Text too short for audio: {fname}")
            return {"status": "skipped", "file": fname, "reason": "text_too_short"}

        logger.info(f"Generating audio for {fname}: '{text}'")

        # Special-case: send to ComfyUI server for the 'comfy-tts' model
        if audio_model == "comfy-tts":
            try:
                from libs.comfy import generate_audio_via_comfy

                safe_text = (
                    text.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")
                )
                return generate_audio_via_comfy(
                    word=text, text=safe_text, output_path=fname
                )
            except Exception as e:
                logger.exception("comfy-tts helper failed: %s", e)
                return {"status": "error", "file": fname, "error": str(e)}
        else:
            client = OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))

            try:
                call_openai_audio_streaming(
                    client, audio_model, audio_voice, text, fname
                )
                logger.info(f"Successfully created: {fname}")
                return {"status": "success", "file": fname}
            except BadRequestError as bre:
                log_400_error(
                    bre, text, f"word audio (model={audio_model}, voice={audio_voice})"
                )
                logger.error(f"400 error for {fname}: {bre}")
                return {"status": "error", "file": fname, "error": f"400: {str(bre)}"}
            except Exception as e:
                try:
                    audio_bytes = call_openai_audio_non_streaming(
                        client, audio_model, audio_voice, text
                    )
                    with open(fname, "wb") as f:
                        f.write(audio_bytes)
                    logger.info(f"Successfully created (fallback): {fname}")
                    return {"status": "success", "file": fname}
                except Exception as ee:
                    logger.error(f"Error generating audio for {fname}: {ee}")
                    return {"status": "error", "file": fname, "error": str(ee)}
    finally:
        logger.removeHandler(file_handler)
        file_handler.close()
