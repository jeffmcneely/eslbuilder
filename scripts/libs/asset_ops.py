"""
Asset generation operations library - granular functions for audio and image generation.
All functions are designed to be called from Celery tasks.
"""

import os
import base64
import json
import secrets
import requests
import logging
from typing import Optional, Dict
from openai import OpenAI
from openai._exceptions import BadRequestError, OpenAIError
from .openai_helpers import (
    strip_tags,
    strip_tags_smart,
    log_400_error,
    call_openai_audio_streaming,
    call_openai_audio_non_streaming,
    call_openai_image,
    audio_format,
    image_format,
)


logger = logging.getLogger(__name__)


def generate_word_audio(
    word: str,
    uuid: str,
    output_dir: str,
    audio_model: str = "xtts-v2",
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
    fname = os.path.join(output_dir, f"word_{uuid}_0.{audio_format}")

    if os.path.isfile(fname):
        logger.info(f"Skipping existing file: {fname}")
        return {"status": "skipped", "file": fname}

    text = strip_tags(word)
    if len(text) < 1:
        logger.warning(f"Text too short for audio: {fname}")
        return {"status": "skipped", "file": fname, "reason": "text_too_short"}

    logger.info(f"Generating audio for {fname}: '{text}'")

    # Special-case: use XTTS-v2 for the 'xtts-v2' model
    if audio_model == "xtts-v2":
        try:
            from .celery_utils import get_storage_directory
            import sys

            sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
            from celery_gpu import generate_audio_via_xtts

            storage_dir = get_storage_directory()
            hf_home = str(storage_dir / "models")

            return generate_audio_via_xtts(
                word=word, text=text, output_path=fname, hf_home=hf_home, use_gpu=True
            )
        except Exception as e:
            logger.exception("xtts-v2 helper failed: %s", e)
            return {"status": "error", "file": fname, "error": str(e)}

    client = OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))

    try:
        call_openai_audio_streaming(client, audio_model, audio_voice, text, fname)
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


def generate_story_audio(
    uuid: str,
    output_dir: str,
    audio_model: str = "xtts-v2",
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
        if audio_model != "xtts-v2"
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

        # Special-case: use XTTS-v2 for the 'xtts-v2' model
        if audio_model == "xtts-v2":
            try:
                from .celery_utils import get_storage_directory
                import sys

                sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
                from celery_gpu import generate_audio_via_xtts

                storage_dir = get_storage_directory()
                hf_home = str(storage_dir / "models")

                result = generate_audio_via_xtts(
                    word="", text=text, output_path=fname, hf_home=hf_home, use_gpu=True
                )
                if result["status"] == "success":
                    generated += 1
                elif result["status"] == "error":
                    errors += 1
                else:
                    skipped += 1
                continue
            except Exception as e:
                logger.exception("xtts-v2 helper failed: %s", e)
                errors += 1
                continue
        elif audio_model == "comfy-tts":
            try:
                from .comfy_tts import generate_audio_via_comfy_tts

                result = generate_audio_via_comfy_tts(text=text, output_path=fname)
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
        # OpenAI API path
        try:
            call_openai_audio_streaming(client, audio_model, audio_voice, text, fname)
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


def generate_definition_audio(
    definition: str,
    uuid: str,
    sid: int,
    output_dir: str,
    audio_model: str = "xtts-v2",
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
    fname = os.path.join(output_dir, f"shortdef_{uuid}_{sid}.{audio_format}")

    if os.path.isfile(fname):
        logger.info(f"Skipping existing file: {fname}")
        return {"status": "skipped", "file": fname}

    text = strip_tags_smart(definition)
    if len(text) < 10:
        logger.warning(f"Text too short for audio: {fname}")
        return {"status": "skipped", "file": fname, "reason": "text_too_short"}

    logger.info(f"Generating audio for {fname}: '{text[:50]}...'")

    # Special-case: use XTTS-v2 for the 'xtts-v2' model
    if audio_model == "xtts-v2":
        try:
            from .celery_utils import get_storage_directory
            import sys

            sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
            from celery_gpu import generate_audio_via_xtts

            storage_dir = get_storage_directory()
            hf_home = str(storage_dir / "models")

            return generate_audio_via_xtts(
                word="", text=text, output_path=fname, hf_home=hf_home, use_gpu=True
            )
        except Exception as e:
            logger.exception("xtts-v2 helper failed: %s", e)
            return {"status": "error", "file": fname, "error": str(e)}
    else:
        client = OpenAI(api_key=api_key or os.getenv("OPENAI_API_KEY"))

        try:
            call_openai_audio_streaming(client, audio_model, audio_voice, text, fname)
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
                logger.info(f"Successfully created (fallback): {fname}")
                return {"status": "success", "file": fname}
            except Exception as ee:
                logger.error(f"Error generating audio for {fname}: {ee}")
                return {"status": "error", "file": fname, "error": str(ee)}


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
            safe_word = word.replace('"', '\\"').replace("\n", " ").replace("'", "\\'")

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
        b64 = result.data[0].b64_json if hasattr(result.data[0], "b64_json") else None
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
