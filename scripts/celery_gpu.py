"""
GPU-intensive Celery tasks for honeyspeak-builder.
Contains tasks that require GPU resources (TTS, image generation).
"""

import os
import logging
from typing import Dict
from pathlib import Path

from celery_config import celery_app, LoggingTask

# Import GPU-specific dependencies
from libs.asset_ops import (
    generate_word_audio,
    generate_definition_audio,
    generate_definition_image,
)

logger = logging.getLogger(__name__)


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
    """Generate audio for a word."""
    logger.info(f"Generating word audio: {word} ({uuid})")
    logger.info(f"Word audio output_dir: {output_dir}")
    logger.info(f"output_dir exists: {os.path.exists(output_dir)}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)
    logger.info(f"Created/verified output_dir: {os.path.exists(output_dir)}")

    result = generate_word_audio(word, uuid, output_dir, audio_model, audio_voice)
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
