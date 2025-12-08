"""
Story Routes Blueprint
Handles all story-related endpoints for building, viewing, and managing stories.
"""

import os
import logging
import traceback
import uuid as uuid_lib
from pathlib import Path
from flask import Blueprint, request, render_template, jsonify
from libs.pg_dictionary import PostgresDictionary

# Import celery app for task dispatching
from celery_config import celery_app as celery

# Configure logging
logger = logging.getLogger(__name__)

# Create blueprint
story_routes = Blueprint("story_routes", __name__, url_prefix="/stories")

# Get asset directory from environment
STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY")
if STORAGE_DIRECTORY is None:
    BASE_DIR = Path(__file__).parent.parent.parent
    STORAGE_HOME = os.environ.get("STORAGE_HOME", str(BASE_DIR))
    STORAGE_DIRECTORY = Path(STORAGE_HOME) / "honeyspeak"

ASSET_DIR = os.environ.get(
    "ASSET_DIRECTORY", str(Path(STORAGE_DIRECTORY) / "assets_hires")
)


@story_routes.route("/build")
def build_stories():
    """Render the story building page"""
    return render_template("build_stories.html")


@story_routes.route("/view")
def view_stories():
    """View existing stories page"""
    return render_template("view_stories.html")


@story_routes.route("/api/list")
def api_get_stories():
    """Get all stories from database"""
    try:
        db = PostgresDictionary()

        stories = db.get_all_stories()

        return jsonify(
            {
                "status": "success",
                "stories": [
                    {
                        "uuid": story.uuid,
                        "title": story.title,
                        "style": story.style,
                        "grouping": story.grouping,
                        "difficulty": story.difficulty,
                    }
                    for story in stories
                ],
            }
        )
    except Exception as e:
        traceback.print_exc()
        return jsonify({"status": "error", "error": str(e)}), 500


@story_routes.route("/api/<story_uuid>")
def api_get_story_detail(story_uuid):
    """Get detailed story information including paragraphs and words"""
    try:
        db = PostgresDictionary()

        # Get story
        story = db.get_story(story_uuid)
        if not story:
            return jsonify({"status": "error", "error": "Story not found"}), 404

        # Get paragraphs
        paragraphs = db.get_story_paragraphs(story_uuid)

        # Get word associations
        story_words = db.get_story_words(story_uuid)

        # Fetch word details for each word_uuid
        words_with_details = []
        for sw in story_words:
            word = db.get_word_by_uuid(sw["word_uuid"])
            if word:
                words_with_details.append(
                    {
                        "word": {
                            "word": word.word,
                            "uuid": word.uuid,
                            "level": word.level,
                            "functional_label": word.functional_label,
                        },
                        "paragraph_index": sw["paragraph_index"],
                    }
                )

        return jsonify(
            {
                "status": "success",
                "story": {
                    "uuid": story.uuid,
                    "title": story.title,
                    "style": story.style,
                    "grouping": story.grouping,
                    "difficulty": story.difficulty,
                },
                "paragraphs": [
                    {
                        "paragraph_index": p.paragraph_index,
                        "paragraph_title": p.paragraph_title,
                        "content": p.content,
                    }
                    for p in paragraphs
                ],
                "words": words_with_details,
            }
        )
    except Exception as e:
        traceback.print_exc()
        return jsonify({"status": "error", "error": str(e)}), 500


@story_routes.route("/api/<story_uuid>", methods=["DELETE"])
def api_delete_story(story_uuid):
    """Delete a story and all associated data"""
    try:
        db = PostgresDictionary()

        success = db.delete_story(story_uuid)

        if success:
            # Enqueue task to delete story audio assets with highest priority
            task = celery.send_task(
                "scripts.celery_cpu.delete_story_assets_task",
                args=[story_uuid],
                priority=5,
            )
            return jsonify(
                {
                    "status": "success",
                    "message": "Story deleted successfully",
                    "asset_deletion_task_id": task.id,
                }
            )
        else:
            return jsonify({"status": "error", "error": "Story not found"}), 404

    except Exception as e:
        traceback.print_exc()
        return jsonify({"status": "error", "error": str(e)}), 500


@story_routes.route("/api/choose_words", methods=["POST"])
def api_choose_words():
    """Fetch random nouns and verbs by level"""
    try:
        data = request.get_json()
        level = data.get("level", "a1")
        num_words = data.get("num_words", 4)

        db = PostgresDictionary()

        try:
            # Fetch random nouns
            nouns_query = """
                SELECT word, uuid, functional_label, level 
                FROM words 
                WHERE functional_label = %s AND level = %s
                ORDER BY RANDOM() 
                LIMIT %s
            """
            nouns_rows = db.execute_fetchall(nouns_query, ("noun", level, num_words))
            nouns = [
                {
                    "word": row["word"],
                    "uuid": row["uuid"],
                    "functional_label": row["functional_label"],
                    "level": row["level"],
                }
                for row in nouns_rows
            ]

            # Fetch random verbs
            verbs_query = """
                SELECT word, uuid, functional_label, level 
                FROM words 
                WHERE functional_label = %s AND level = %s
                ORDER BY RANDOM() 
                LIMIT %s
            """
            verbs_rows = db.execute_fetchall(verbs_query, ("verb", level, num_words))
            verbs = [
                {
                    "word": row["word"],
                    "uuid": row["uuid"],
                    "functional_label": row["functional_label"],
                    "level": row["level"],
                }
                for row in verbs_rows
            ]

            return jsonify({"nouns": nouns, "verbs": verbs})
        finally:
            if hasattr(db, "close"):
                db.close()

    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": str(e)}), 500


@story_routes.route("/api/replace_word", methods=["POST"])
def api_replace_word():
    """Fetch a single replacement word, excluding already selected UUIDs"""
    try:
        data = request.get_json()
        level = data.get("level", "a1")
        functional_label = data.get("functional_label", "noun")
        exclude_uuids = data.get("exclude_uuids", [])

        db = PostgresDictionary()

        try:
            # Build query with exclusions
            if exclude_uuids:
                placeholders = ",".join(["%s" for _ in exclude_uuids])
                query = f"""
                    SELECT word, uuid, functional_label, level 
                    FROM words 
                    WHERE functional_label = %s AND level = %s AND uuid NOT IN ({placeholders})
                    ORDER BY RANDOM() 
                    LIMIT 1
                """
                params = [functional_label, level] + exclude_uuids
            else:
                query = """
                    SELECT word, uuid, functional_label, level 
                    FROM words 
                    WHERE functional_label = %s AND level = %s
                    ORDER BY RANDOM() 
                    LIMIT 1
                """
                params = [functional_label, level]

            row = db.execute_fetchone(query, params)

            if row:
                return jsonify(
                    {
                        "word": {
                            "word": row["word"],
                            "uuid": row["uuid"],
                            "functional_label": row["functional_label"],
                            "level": row["level"],
                        }
                    }
                )
            else:
                return jsonify({"word": None})

        finally:
            if hasattr(db, "close"):
                db.close()

    except Exception as e:
        traceback.print_exc()
        return jsonify({"error": str(e)}), 500


@story_routes.route("/api/build_llm", methods=["POST"])
def api_story_build_llm():
    """Send story generation request to LLM (OpenAI or Ollama)"""
    try:
        data = request.get_json()
        model = data.get("model", "llama3.1:8b-instruct-q5_K_M")
        level = data.get("level", "a1").lower()
        nouns = data.get("nouns", [])
        verbs = data.get("verbs", [])

        # Determine word count range based on level
        level_ranges = {
            "a1": "150-250",
            "a2": "150-250",
            "b1": "250-350",
            "b2": "250-350",
            "c1": "350-500",
            "c2": "350-500",
        }
        word_range = level_ranges.get(level, "150-250")

        # Combine all required words for validation
        all_required_words = nouns + verbs

        # Build prompt
        prompt = f"""Write a short story suitable for CEFR level {level.upper()} English learners.

The story MUST incorporate ALL of the following words:

Nouns: {", ".join(nouns)}
Verbs: {", ".join(verbs)}

Requirements:
- Keep sentences appropriate for {level.upper()} level
- Use all listed words naturally in the story
- Make the story engaging and coherent
- Length: {word_range} words
- Include a clear beginning, middle, and end
- No offensive language or content
- If possible, the main character should be named Ava.
- If possible, add a character named Leon.


Write only the story, no additional commentary."""

        # Check if this is an OpenAI model
        openai_models = ["gpt-5", "gpt-4.1", "gpt-4", "gpt-3.5-turbo"]
        is_openai = any(model.startswith(om) for om in openai_models)

        import requests
        from requests.exceptions import Timeout, RequestException

        story = None  # Initialize story variable

        if is_openai:
            # Call OpenAI API
            openai_api_key = os.getenv("OPENAI_API_KEY")
            if not openai_api_key:
                return (
                    jsonify(
                        {"success": False, "error": "OPENAI_API_KEY not configured"}
                    ),
                    500,
                )

            # Build request payload
            request_payload = {
                "model": model,
                "messages": [
                    {
                        "role": "system",
                        "content": "You are a helpful assistant that writes educational stories for English language learners.",
                    },
                    {"role": "user", "content": prompt},
                ],
            }

            # Only add temperature for models that support it (not gpt-5)
            if not model.startswith("gpt-5"):
                request_payload["temperature"] = 0.7

            try:
                logger.info(f"Sending request to OpenAI API with model: {model}")
                response = requests.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {openai_api_key}",
                        "Content-Type": "application/json",
                    },
                    json=request_payload,
                    timeout=120,
                )

                if response.status_code == 200:
                    result = response.json()
                    story = (
                        result.get("choices", [{}])[0]
                        .get("message", {})
                        .get("content", "")
                    )
                    logger.info(
                        f"Successfully received story from OpenAI ({len(story)} chars)"
                    )
                else:
                    logger.error(
                        f"OpenAI API error: {response.status_code} - {response.text}"
                    )
                    return (
                        jsonify(
                            {
                                "success": False,
                                "error": f"OpenAI API error: {response.status_code} - {response.text}",
                            }
                        ),
                        500,
                    )
            except Timeout:
                logger.error("OpenAI API request timed out after 120 seconds")
                return (
                    jsonify(
                        {
                            "success": False,
                            "error": "OpenAI API request timed out after 120 seconds. Please try again.",
                        }
                    ),
                    504,
                )
            except RequestException as e:
                logger.error(f"OpenAI API request failed: {str(e)}", exc_info=True)
                return (
                    jsonify(
                        {
                            "success": False,
                            "error": f"OpenAI API request failed: {str(e)}",
                        }
                    ),
                    500,
                )
        else:
            # Call Ollama API
            ollama_url = os.getenv("LOCAL_LLM_URL", "localhost:11434")
            if not ollama_url.startswith("http"):
                ollama_url = f"http://{ollama_url}"

            try:
                logger.info(
                    f"Sending request to Ollama API at {ollama_url} with model: {model}"
                )
                response = requests.post(
                    f"{ollama_url}/api/generate",
                    json={"model": model, "prompt": prompt, "stream": False},
                    timeout=120,
                )

                if response.status_code == 200:
                    result = response.json()
                    story = result.get("response", "")
                    logger.info(
                        f"Successfully received story from Ollama ({len(story)} chars)"
                    )
                else:
                    logger.error(f"Ollama API error: {response.status_code}")
                    return (
                        jsonify(
                            {
                                "success": False,
                                "error": f"Ollama API error: {response.status_code}",
                            }
                        ),
                        500,
                    )
            except Timeout:
                logger.error("Ollama API request timed out after 120 seconds")
                return (
                    jsonify(
                        {
                            "success": False,
                            "error": "Ollama API request timed out after 120 seconds. Please try again.",
                        }
                    ),
                    504,
                )
            except RequestException as e:
                logger.error(f"Ollama API request failed: {str(e)}", exc_info=True)
                return (
                    jsonify(
                        {
                            "success": False,
                            "error": f"Ollama API request failed: {str(e)}",
                        }
                    ),
                    500,
                )

        # Check if story was generated
        if story is None:
            logger.error("Story generation failed: story is None")
            return (
                jsonify({"success": False, "error": "Failed to generate story"}),
                500,
            )

        # Validate that all required words are used
        story_lower = story.lower()
        missing_words = []
        for word in all_required_words:
            if word.lower() not in story_lower:
                missing_words.append(word)

        return jsonify(
            {"success": True, "story": story, "missing_words": missing_words}
        )

    except Exception as e:
        traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500


@story_routes.route("/api/approve", methods=["POST"])
def api_approve_story():
    """Save approved story to PostgreSQL database with word UUIDs"""
    try:
        data = request.get_json()
        story_text = data.get("story", "").strip()
        level = data.get("level", "a1").lower()
        model = data.get("model", "")
        word_uuids = data.get("word_uuids", [])  # List of word UUIDs

        if not story_text:
            return (
                jsonify({"success": False, "error": "No story content provided"}),
                400,
            )

        if not word_uuids:
            return jsonify({"success": False, "error": "No word UUIDs provided"}), 400

        # Generate UUID for this story
        story_uuid = str(uuid_lib.uuid4())

        # Extract title from first line or use default
        lines = story_text.split("\n")
        title = lines[0][:50] if lines else "Untitled Story"
        if len(title) == 50:
            title += "..."

        db = PostgresDictionary()

        try:
            # Add story to database
            db.add_story(
                story_uuid=story_uuid,
                title=title,
                style=model,  # Store the model used as 'style'
                grouping=level,  # Store CEFR level as 'grouping'
                difficulty=level,  # Also store as difficulty
            )

            # Split story into paragraphs on line breaks
            paragraphs = [p.strip() for p in story_text.split("\n") if p.strip()]

            # Add each paragraph
            for idx, paragraph_text in enumerate(paragraphs):
                db.add_story_paragraph(
                    story_uuid=story_uuid,
                    paragraph_index=idx,
                    paragraph_title="",
                    content=paragraph_text,
                )

            # Add word associations (distribute across all paragraphs)
            # For simplicity, associate all words with all paragraphs
            story_words = []
            for paragraph_idx in range(len(paragraphs)):
                story_words.extend(
                    [(story_uuid, word_uuid, paragraph_idx) for word_uuid in word_uuids]
                )
            words_added = db.batch_add_story_words(story_words)

            # Enqueue story audio generation task
            audio_output_dir = os.path.join(ASSET_DIR, "audio")
            audio_task = celery.send_task(
                "scripts.celery_gpu.generate_story_audio_task",
                args=[story_uuid, None, audio_output_dir, "comfy-tts", "alloy"],
            )

            # Enqueue story image generation task
            image_output_dir = os.path.join(ASSET_DIR, "image")
            image_task = celery.send_task(
                "scripts.celery_gpu.generate_story_image_task",
                args=[story_uuid, story_text, image_output_dir],
            )

            return jsonify(
                {
                    "success": True,
                    "story_uuid": story_uuid,
                    "words_added": words_added,
                    "audio_task_id": audio_task.id,
                    "image_task_id": image_task.id,
                    "message": f"Story saved successfully with {words_added} word associations",
                }
            )

        except Exception as db_error:
            traceback.print_exc()
            return (
                jsonify(
                    {"success": False, "error": f"Database error: {str(db_error)}"}
                ),
                500,
            )

    except Exception as e:
        traceback.print_exc()
        return jsonify({"success": False, "error": str(e)}), 500
