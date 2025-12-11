"""
Audio Moderator Blueprint - handles moderation of word and definition audio files
using CER/WER scores from dict_tts_asr_scores table.
"""

import os
import re
import logging
from flask import Blueprint, render_template, request, jsonify, send_file
from scripts.libs.pg_dictionary import PostgresDictionary
from scripts.celery_tasks import app as celery_app
import redis

logger = logging.getLogger(__name__)

audio_moderator_bp = Blueprint("audio_moderator", __name__)

# Redis connection for caching
# Use CELERY_RESULT_BACKEND if available, otherwise construct from REDIS_HOST/PORT
redis_url = os.getenv("CELERY_RESULT_BACKEND")
if redis_url:
    redis_client = redis.from_url(redis_url, decode_responses=False)
else:
    redis_client = redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", 6379)),
        db=0,
        decode_responses=False,
    )


def get_audio_definitions(
    page=1,
    per_page=500,
    starting_letter=None,
    level=None,
    function_label=None,
    min_cer=None,
    min_wer=None,
    use_cache=False,
    skip_approved=True,
):
    """
    Get audio definitions with filtering.

    Args:
        page: Page number (1-indexed)
        per_page: Items per page
        starting_letter: Filter by starting letter (a-z or -)
        level: CEFR level filter (a1, a2, b1, b2, c1)
        function_label: Part of speech filter (noun, verb, adjective, adverb)
        min_cer: Minimum CER threshold (default 0.01)
        min_wer: Minimum WER threshold (default 0.01)
        use_cache: Use Redis cache if CER=0 and WER=0

    Returns:
        Dict with rows, total_count, total_pages, current_page
    """
    db = PostgresDictionary()

    try:
        # If both CER and WER are 0, use Redis cache
        if use_cache and min_cer == 0 and min_wer == 0:
            cache_key = "audio_moderator:audio:all"
            cached = redis_client.get(cache_key)

            if cached:
                import pickle

                all_files = pickle.loads(cached)
                logger.info(f"Loaded {len(all_files)} audio files from Redis cache")

                # Filter by letter if needed
                if starting_letter:
                    all_files = [
                        f
                        for f in all_files
                        if f.startswith(f"shortdef_{starting_letter}")
                    ]

                # Paginate
                offset = (page - 1) * per_page
                paginated = all_files[offset : offset + per_page]

                # Parse filenames to get uuid and sid
                rows = []
                for filename in paginated:
                    match = re.match(r"shortdef_([a-f0-9-]+)_(\d+)\.aac", filename)
                    if match:
                        uuid = match.group(1)
                        sid = int(match.group(2))
                        rows.append(
                            {
                                "uuid": uuid,
                                "sid": sid,
                                "filename": filename,
                                "cer": 0.0,
                                "wer": 0.0,
                                "reference_text": "",
                                "asr_text": "",
                            }
                        )

                return {
                    "rows": rows,
                    "total_count": len(all_files),
                    "total_pages": (len(all_files) + per_page - 1) // per_page,
                    "current_page": page,
                }

        # Otherwise query database
        rows = db.get_all_definitions_with_audio_scores(
            limit=per_page,
            offset=(page - 1) * per_page,
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_cer=min_cer,
            min_wer=min_wer,
            skip_approved=skip_approved,
        )

        total_count = db.count_definitions_with_audio_scores(
            starting_letter=starting_letter,
            level=level,
            function_label=function_label,
            min_cer=min_cer,
            min_wer=min_wer,
            skip_approved=skip_approved,
        )
        total_pages = (total_count + per_page - 1) // per_page

        return {
            "rows": rows,
            "total_count": total_count,
            "total_pages": total_pages,
            "current_page": page,
        }

    finally:
        db.close()


@audio_moderator_bp.route("/")
def index():
    """Render audio moderator page"""
    return render_template("audio_moderator.html")


@audio_moderator_bp.route("/api/audio_definitions")
def api_audio_definitions():
    """API endpoint to get audio definitions with filtering"""
    page = int(request.args.get("page", 1))
    per_page = 500

    # Filter parameters
    letter = request.args.get("letter")
    level = request.args.get("level")
    function_label = request.args.get("function_label")
    min_cer = float(request.args.get("min_cer", 0.01))
    min_wer = float(request.args.get("min_wer", 0.01))
    skip_approved = request.args.get("skip_approved", "true").lower() == "true"
    # Use cache if CER and WER are both 0
    use_cache = min_cer == 0 and min_wer == 0

    try:
        result = get_audio_definitions(
            page=page,
            per_page=per_page,
            starting_letter=letter,
            level=level,
            function_label=function_label,
            min_cer=min_cer,
            min_wer=min_wer,
            use_cache=use_cache,
            skip_approved=skip_approved,
        )
        return jsonify(result)
    except Exception as e:
        logger.exception("Error getting audio definitions")
        return jsonify({"error": str(e)}), 500


@audio_moderator_bp.route("/audio/<path:filename>")
def serve_audio(filename):
    """Serve audio file"""
    # Validate filename pattern - reject old pattern with variant suffix
    if not re.match(r"^(word_[a-f0-9-]+_0|shortdef_[a-f0-9-]+_\d+)\.aac$", filename):
        logger.warning(f"Invalid audio filename pattern: {filename}")
        return "Invalid filename", 400

    # Check for old pattern with variant suffix
    if re.match(r"^shortdef_[a-f0-9-]+_\d+_\d+\.aac$", filename):
        logger.warning(f"Old pattern audio file requested: {filename}")
        return "Old pattern file - run migration", 400

    asset_dir = os.getenv("ASSET_DIRECTORY", "/data/honeyspeak/assets_hires")
    audio_dir = os.path.join(asset_dir, "audio")
    filepath = os.path.join(audio_dir, filename)

    if not os.path.exists(filepath):
        logger.warning(f"Audio file not found: {filename}")
        return "File not found", 404

    return send_file(filepath, mimetype="audio/aac")


@audio_moderator_bp.route("/audio/<path:filename>", methods=["DELETE"])
def delete_audio(filename):
    """Delete audio file"""
    # Validate filename pattern
    if not re.match(r"^(word_[a-f0-9-]+_0|shortdef_[a-f0-9-]+_\d+)\.aac$", filename):
        return jsonify({"error": "Invalid filename pattern"}), 400

    # Reject old pattern
    if re.match(r"^shortdef_[a-f0-9-]+_\d+_\d+\.aac$", filename):
        return jsonify({"error": "Old pattern file - run migration first"}), 400

    asset_dir = os.getenv("ASSET_DIRECTORY", "/data/honeyspeak/assets_hires")
    audio_dir = os.path.join(asset_dir, "audio")
    filepath = os.path.join(audio_dir, filename)

    if not os.path.exists(filepath):
        return jsonify({"error": "File not found"}), 404

    try:
        os.remove(filepath)
        logger.info(f"Deleted audio file: {filename}")

        # Delete from database if shortdef or word audio
        match_shortdef = re.match(r"shortdef_([a-f0-9-]+)_(\d+)\.aac", filename)
        match_word = re.match(r"word_([a-f0-9-]+)_0\.aac", filename)

        if match_shortdef:
            uuid = match_shortdef.group(1)
            sid = int(match_shortdef.group(2))

            db = PostgresDictionary()
            try:
                db.delete_audio_score(uuid, sid)
                logger.info(f"Deleted audio score from database: {uuid}_{sid}")
            finally:
                db.close()
        elif match_word:
            uuid = match_word.group(1)
            sid = 0  # Word audio uses sid=0

            db = PostgresDictionary()
            try:
                db.delete_audio_score(uuid, sid)
                logger.info(f"Deleted word audio score from database: {uuid}_0")
            finally:
                db.close()

        return jsonify({"success": True})
    except Exception as e:
        logger.exception(f"Error deleting audio file: {filename}")
        return jsonify({"error": str(e)}), 500


@audio_moderator_bp.route("/audio/<path:filename>/approve", methods=["POST"])
def approve_audio(filename):
    m = re.match(r"^(?:word|shortdef)_([a-f0-9-]+)_(\d+)\.aac$", filename)
    if m is None:
        return jsonify({"error": "Invalid filename pattern"}), 400
    uuid = m.group(1)
    sid = int(m.group(2))
    db = PostgresDictionary()
    try:
        db.approve_audio_score(uuid, sid)
    except:
        logger.exception(
            f"Error approving audio score: filename:{filename} uuid:{uuid} sid:{sid}"
        )
        return jsonify({"error": "Database error"}), 500
    finally:
        db.close()
    return jsonify({"success": True})
