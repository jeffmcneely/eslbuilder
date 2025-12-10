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

from celery_config import celery_app, LoggingTask
from libs.celery_utils import get_storage_directory
from libs.openai_helpers import strip_tags, audio_format
from libs.comfy import generate_audio_via_comfy

# Import GPU-specific dependencies
from libs.asset_ops import (
    generate_definition_audio,
    generate_definition_image,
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

    from libs import asset_ops

    result = asset_ops.generate_story_audio(
        story_uuid, output_dir, audio_model, audio_voice
    )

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
