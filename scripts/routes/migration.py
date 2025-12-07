"""
Migration Routes Blueprint
Handles database migration tasks including audio filename migration, asset deletion,
word level updates, and other data migration operations.
"""

import os
import logging
from pathlib import Path
from flask import (
    Blueprint,
    request,
    render_template,
    jsonify,
)
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import celery app from celery_tasks
from celery_tasks import celery_app as celery

# Create blueprint
migration_routes = Blueprint("migration_routes", __name__, url_prefix="/migration")

# Setup logger
logger = logging.getLogger(__name__)

# Environment paths
BASE_DIR = Path(__file__).parent.parent.parent
STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY", str(BASE_DIR / "honeyspeak"))


@migration_routes.route("/")
def migration():
    """Migration tools page for updating word levels."""
    return render_template("migration.html")


@migration_routes.route("/api/audio_filenames", methods=["POST"])
def migration_migrate_audio_filenames():
    """Migrate shortdef audio files from old pattern to new pattern."""
    try:
        # Enqueue migration task
        task = celery.send_task("scripts.celery_tasks.migrate_shortdef_audio_filenames")

        return jsonify(
            {
                "status": "success",
                "task_id": task.id,
                "message": "Audio filename migration task started",
            }
        )
    except Exception as e:
        logger.exception("Error starting audio migration task")
        return jsonify({"status": "error", "error": str(e)}), 500


@migration_routes.route("/api/delete_sx", methods=["POST"])
def migration_delete_sx_assets():
    try:
        task = celery.send_task("scripts.celery_tasks.delete_sx_assets")

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "message": "Task started to delete sx assets",
            }
        )
    except Exception as e:
        import traceback

        traceback.print_exc()
        return jsonify({"ok": False, "error": str(e)}), 500


@migration_routes.route("/api/mark_unknown", methods=["POST"])
def migration_mark_unknown():
    """Mark all words as level='z1'."""
    try:
        # Use default database (PostgreSQL or SQLite based on config)

        # Enqueue task
        task = celery.send_task("scripts.celery_tasks.mark_all_words_unknown")

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "message": "Task started to mark all words as 'z1'",
            }
        )
    except Exception as e:
        import traceback

        traceback.print_exc()
        return jsonify({"ok": False, "error": str(e)}), 500


@migration_routes.route("/api/update_levels", methods=["POST"])
def migration_update_levels():
    """Update word levels from uploaded wordlist."""
    try:
        wordlist_file = request.files.get("wordlist")
        level = request.form.get("level", "a1").lower()

        if not wordlist_file:
            return jsonify({"ok": False, "error": "No wordlist file uploaded"}), 400

        # Read wordlist
        try:
            wordlist_content = wordlist_file.read().decode("utf-8")
            words = [w.strip() for w in wordlist_content.splitlines() if w.strip()]
        except Exception as e:
            return jsonify({"ok": False, "error": f"Error reading wordlist: {e}"}), 400

        if not words:
            return jsonify({"ok": False, "error": "Wordlist is empty"}), 400

        # Use default database (PostgreSQL or SQLite based on config)
        db_path = None  # Let Dictionary class decide based on environment

        # Enqueue task
        task = celery.send_task(
            "scripts.celery_tasks.update_word_levels_from_list",
            args=[words, level],
        )

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "words_count": len(words),
                "level": level,
                "message": f"Task started to update {len(words)} words to level '{level}'",
            }
        )

    except Exception as e:
        import traceback

        traceback.print_exc()
        return jsonify({"ok": False, "error": str(e)}), 500


@migration_routes.route("/api/delete_word_audio", methods=["POST"])
def migration_delete_word_audio():
    """Delete all word audio files (word_*.aac)."""
    try:
        asset_dir = os.getenv("ASSET_DIRECTORY", "/data/honeyspeak/assets_hires")

        # Enqueue Celery task
        task = celery.send_task(
            "scripts.celery_tasks.delete_word_audio", args=[asset_dir]
        )

        return jsonify(
            {
                "ok": True,
                "task_id": task.id,
                "message": "Task started to delete word audio files",
            }
        )
    except Exception as e:
        import traceback

        traceback.print_exc()
        return jsonify({"ok": False, "error": str(e)}), 500
