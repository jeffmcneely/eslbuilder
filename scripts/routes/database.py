"""
Database Routes Blueprint
Handles database initialization, reset, status checking, and management operations.
"""

import os
import logging
from pathlib import Path
from flask import (
    Blueprint,
    request,
    render_template,
    redirect,
    url_for,
    flash,
    jsonify,
)
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configure logging
logger = logging.getLogger(__name__)

# Create blueprint
database_routes = Blueprint("database_routes", __name__, url_prefix="/database")

# Environment paths
BASE_DIR = Path(__file__).parent.parent.parent
STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY", str(BASE_DIR / "honeyspeak"))
POSTGRES_CONN = os.environ.get("POSTGRES_CONNECTION")
DICT_PATH = (
    os.environ.get("DATABASE_PATH", str(Path(STORAGE_DIRECTORY) / "Dictionary.sqlite"))
    if not POSTGRES_CONN
    else None
)


@database_routes.route("/", methods=["GET", "POST"])
def database_management():
    """Unified database management page with init/stats/status/reset."""
    from libs.dictionary import Dictionary

    connection_string = POSTGRES_CONN

    # Handle different actions (accept from querystring or form)
    action = request.values.get("action", "status")
    # Accept either 'query' (template) or legacy 'word' parameter
    query_input = request.values.get("query") or request.values.get("word") or ""
    query_word = query_input.strip().lower()

    # Initialize response data
    response_data = {
        "connection": connection_string,
        "status": {},
        "stats": {},
        "tables_exist": False,
        "word_data": None,
        "query_word": query_word,
        # Expose the original query text (used by the template)
        "query": query_input,
    }

    # If this is a POST, handle init/reset actions immediately and redirect
    if request.method == "POST":
        # Re-read action from form first
        action = request.form.get("action", action)

        def _parse_view_result(view_res):
            """Parse a Flask view return value (Response or (body, status)).
            Returns (data_dict_or_none, status_code).
            """
            data = None
            status_code = 200
            try:
                if isinstance(view_res, tuple):
                    # view functions sometimes return (response, status)
                    body = view_res[0]
                    if len(view_res) > 1 and isinstance(view_res[1], int):
                        status_code = view_res[1]
                    if hasattr(body, "get_json"):
                        data = body.get_json()
                    elif isinstance(body, (dict, list)):
                        data = body
                else:
                    # Likely a Response object
                    status_code = getattr(view_res, "status_code", 200)
                    if hasattr(view_res, "get_json"):
                        try:
                            data = view_res.get_json()
                        except Exception:
                            data = None
                    elif isinstance(view_res, (dict, list)):
                        data = view_res
            except Exception:
                data = None
            return data, status_code

        # Initialize database
        if action == "init":
            # If caller requested AJAX, return the init_database JSON directly
            if request.headers.get("X-Requested-With") == "XMLHttpRequest":
                return init_database()

            try:
                view_res = init_database()
                data, code = _parse_view_result(view_res)
                if code >= 400 or (data and data.get("status") == "error"):
                    msg = data.get("message") if data else "Initialization failed"
                    flash(msg, "error")
                else:
                    # success / informational statuses
                    if data and data.get("status") == "already_exists":
                        flash(data.get("message", "Database already exists"), "info")
                    else:
                        flash(data.get("message", "Database initialized"), "success")
            except Exception as e:
                flash(f"Initialization exception: {e}", "error")
            return redirect(url_for("database_routes.database_management"))

        # Reset database
        if action == "reset":
            if request.headers.get("X-Requested-With") == "XMLHttpRequest":
                return reset_database()

            try:
                view_res = reset_database()
                data, code = _parse_view_result(view_res)
                if code >= 400 or (data and data.get("status") == "error"):
                    flash((data.get("message") if data else "Reset failed"), "error")
                else:
                    flash(
                        (data.get("message") if data else "Reset completed"), "success"
                    )
            except Exception as e:
                flash(f"Reset exception: {e}", "error")
            return redirect(url_for("database_routes.database_management"))

    # Check database status
    try:
        # Check PostgreSQL connection
        from libs.pg_dictionary import PostgresDictionary

        try:
            db = PostgresDictionary(POSTGRES_CONN)
            # Try to get a count to verify tables exist
            word_count = db.get_word_count()
            response_data["status"] = {
                "connected": True,
                "tables_exist": True,
                "message": "PostgreSQL connected and tables exist",
            }
            response_data["tables_exist"] = True
        except Exception as e:
            if "does not exist" in str(e).lower() or "relation" in str(e).lower():
                response_data["status"] = {
                    "connected": True,
                    "tables_exist": False,
                    "message": "PostgreSQL connected but tables need initialization",
                }
            else:
                response_data["status"] = {
                    "connected": False,
                    "tables_exist": False,
                    "message": f"PostgreSQL connection error: {e}",
                }

    except Exception as e:
        response_data["status"] = {
            "connected": False,
            "tables_exist": False,
            "message": f"Error checking database: {e}",
        }

    # Expose some top-level helpers for the template
    response_data["connected"] = response_data.get("status", {}).get("connected", False)
    # SQLite helper values
    try:
        response_data["db_path"] = DICT_PATH
        response_data["db_exists"] = Path(DICT_PATH).exists()
        response_data["db_size"] = (
            Path(DICT_PATH).stat().st_size if response_data["db_exists"] else 0
        )
    except Exception:
        response_data["db_path"] = DICT_PATH
        response_data["db_exists"] = False
        response_data["db_size"] = 0

    # Get statistics if tables exist
    if response_data["tables_exist"]:
        try:
            from libs.pg_dictionary import PostgresDictionary

            db = PostgresDictionary(POSTGRES_CONN)

            response_data["stats"] = {
                "words": db.get_word_count(),
                "definitions": db.get_shortdef_count(),
            }

            # Get total shortdef count
            try:
                result = db.execute_fetchone("SELECT COUNT(*) as count FROM shortdef")
                response_data["stats"]["total_shortdefs"] = (
                    result["count"] if result else 0
                )
            except Exception as e:
                logger.error(f"Error fetching total_shortdefs: {e}")
                response_data["stats"]["total_shortdefs"] = 0

            # Get words grouped by level
            try:
                results = db.execute_fetchall(
                    "SELECT level, COUNT(*) AS count FROM words GROUP BY level ORDER BY level"
                )
                response_data["stats"]["words_by_level"] = (
                    [
                        {"level": row["level"] or "None", "count": row["count"]}
                        for row in results
                    ]
                    if results
                    else []
                )
            except Exception as e:
                logger.error(f"Error fetching words by level: {e}")
                response_data["stats"]["words_by_level"] = []

            # Try to get story counts
            try:
                result = db.execute_fetchone("SELECT COUNT(*) as count FROM stories")
                response_data["stats"]["stories"] = result["count"] if result else 0
            except Exception as e:
                logger.error(f"Error fetching stories count: {e}")
                response_data["stats"]["stories"] = 0

            # Get stories grouped by difficulty
            try:
                results = db.execute_fetchall(
                    "SELECT difficulty, COUNT(*) AS count FROM stories GROUP BY difficulty ORDER BY difficulty"
                )
                response_data["stats"]["stories_by_difficulty"] = (
                    [
                        {
                            "difficulty": row["difficulty"] or "None",
                            "count": row["count"],
                        }
                        for row in results
                    ]
                    if results
                    else []
                )
            except Exception as e:
                logger.error(f"Error fetching stories by difficulty: {e}")
                response_data["stats"]["stories_by_difficulty"] = []

            try:
                result = db.execute_fetchone(
                    "SELECT COUNT(*) as count FROM story_paragraphs"
                )
                response_data["stats"]["story_paragraphs"] = (
                    result["count"] if result else 0
                )
            except Exception as e:
                logger.error(f"Error fetching story_paragraphs count: {e}")
                response_data["stats"]["story_paragraphs"] = 0

            # Get questions grouped by level
            try:
                results = db.execute_fetchall(
                    "SELECT level, COUNT(*) AS count FROM question GROUP BY level ORDER BY level"
                )
                response_data["stats"]["questions_by_level"] = (
                    [
                        {"level": row["level"] or "None", "count": row["count"]}
                        for row in results
                    ]
                    if results
                    else []
                )
            except Exception as e:
                logger.error(f"Error fetching questions by level: {e}")
                response_data["stats"]["questions_by_level"] = []

            # Get asset breakdown
            try:
                # Counts per package (package id -> count)
                response_data["stats"]["by_package"] = (
                    db.get_asset_count_by_package()
                    if hasattr(db, "get_asset_count_by_package")
                    else {}
                )
            except:
                response_data["stats"]["by_package"] = {}

            try:
                # Counts per asset type/group (e.g., 'word', 'shortdef')
                response_data["stats"]["by_type"] = (
                    db.get_asset_count_by_group()
                    if hasattr(db, "get_asset_count_by_group")
                    else {}
                )
            except:
                response_data["stats"]["by_type"] = {}

            # Query specific word if requested
            if query_word:
                word = db.get_word_by_text(query_word)
                if word:
                    from libs.sqlite_dictionary import Flags

                    word_data = {
                        "word": word.word,
                        "fl": word.functional_label,
                        "uuid": word.uuid,
                        "flags": word.flags,
                        "level": word.level,
                        "definitions": [],
                        "assets": [],
                    }

                    # Compute human-readable flag names
                    try:
                        flags_obj = Flags.from_int(word.flags or 0)
                        flags_list = []
                        if flags_obj.offensive:
                            flags_list.append("Offensive")
                        if flags_obj.british:
                            flags_list.append("British")
                        if flags_obj.us:
                            flags_list.append("US")
                        if flags_obj.old_fashioned:
                            flags_list.append("Old-fashioned")
                        if flags_obj.informal:
                            flags_list.append("Informal")
                        word_data["flags_list"] = flags_list
                    except Exception:
                        word_data["flags_list"] = []

                    shortdefs = db.get_shortdefs(word.uuid)
                    for sd in shortdefs:
                        # Include both definition text and sid
                        word_data["definitions"].append(
                            {"sid": sd.id, "definition": sd.definition}
                        )

                    assets = db.get_external_assets(word.uuid)
                    for asset in assets:
                        word_data["assets"].append(
                            {
                                "assetgroup": asset.assetgroup,
                                "sid": asset.sid,
                                "package": asset.package,
                                "filename": asset.filename,
                            }
                        )

                    # Template expects a single object (not a list)
                    response_data["word_data"] = word_data

            db.close()
        except Exception as e:
            response_data["stats_error"] = str(e)

    # Handle AJAX requests
    if request.headers.get("X-Requested-With") == "XMLHttpRequest":
        return jsonify(response_data)

    # Render template for regular requests
    return render_template("database.html", **response_data)


@database_routes.route("/init", methods=["POST"])
def init_database():
    """Initialize the database with tables (PostgreSQL or SQLite)."""
    import sqlite3
    import time
    import tempfile
    import shutil
    from libs.pg_dictionary import POSTGRES_SCHEMA, PostgresDictionary

    # Check if we should use PostgreSQL
    postgres_conn = os.environ.get("POSTGRES_CONNECTION")
    if postgres_conn:
        try:
            print(f"[init_database] Initializing PostgreSQL database...")
            db = PostgresDictionary(postgres_conn)

            # Get stats to confirm it works
            word_count = db.get_word_count()

            return jsonify(
                {
                    "status": "success",
                    "message": f"PostgreSQL database initialized successfully",
                    "word_count": word_count,
                }
            )
        except Exception as e:
            print(f"[init_database ERROR] PostgreSQL init failed: {e}")
            import traceback

            traceback.print_exc()
            return (
                jsonify(
                    {
                        "status": "error",
                        "message": str(e),
                    }
                ),
                500,
            )


@database_routes.route("/reset", methods=["POST"])
def reset_database():
    """Remove database file and all WAL/SHM files to start fresh."""
    db_path = DICT_PATH

    try:
        removed_files = []

        # Remove main database file
        if Path(db_path).exists():
            Path(db_path).unlink()
            removed_files.append(db_path)

        # Remove WAL and SHM files
        for suffix in ["-wal", "-shm", ".init.lock"]:
            extra_file = Path(f"{db_path}{suffix}")
            if extra_file.exists():
                extra_file.unlink()
                removed_files.append(str(extra_file))

        if removed_files:
            return jsonify(
                {
                    "status": "success",
                    "message": f"Removed {len(removed_files)} file(s)",
                    "files": removed_files,
                }
            )
        else:
            return jsonify(
                {"status": "success", "message": "No database files found to remove"}
            )

    except Exception as e:
        print(f"[reset_database ERROR] {e}")
        import traceback

        traceback.print_exc()
        return jsonify({"status": "error", "message": str(e)}), 500


@database_routes.route("/stats", methods=["GET"])
def database_stats():
    """Render database statistics page."""
    try:
        if POSTGRES_CONN:
            from libs.pg_dictionary import PostgresDictionary

            db = PostgresDictionary(POSTGRES_CONN)
        else:
            from libs.sqlite_dictionary import SQLiteDictionary

            db = SQLiteDictionary(DICT_PATH)

        # Fetch stats using database methods
        word_count = db.word_count() if hasattr(db, "word_count") else 0

        # Get additional table counts
        shortdef_count = 0
        external_assets_count = 0
        stories_count = 0
        story_paragraphs_count = 0

        try:
            if hasattr(db, "execute_query"):
                # For PostgreSQL
                result = db.execute_query("SELECT COUNT(*) as count FROM shortdef")
                shortdef_count = result[0]["count"] if result else 0

                result = db.execute_query(
                    "SELECT COUNT(*) as count FROM external_assets"
                )
                external_assets_count = result[0]["count"] if result else 0

                # Try to get story counts (may not exist)
                try:
                    result = db.execute_query("SELECT COUNT(*) as count FROM stories")
                    stories_count = result[0]["count"] if result else 0

                    result = db.execute_query(
                        "SELECT COUNT(*) as count FROM story_paragraphs"
                    )
                    story_paragraphs_count = result[0]["count"] if result else 0
                except:
                    pass
        except Exception as e:
            logger.warning(f"Could not fetch additional stats: {e}")

        stats = {
            "words": word_count,
            "shortdef": shortdef_count,
            "external_assets": external_assets_count,
            "stories": stories_count,
            "story_paragraphs": story_paragraphs_count,
            "database_type": "PostgreSQL" if POSTGRES_CONN else "SQLite",
            "database_path": POSTGRES_CONN if POSTGRES_CONN else DICT_PATH,
        }

        return render_template("db_stats.html", stats=stats)
    except Exception as e:
        import traceback

        traceback.print_exc()
        flash(f"Error loading database stats: {str(e)}", "danger")
        return redirect(url_for("database_routes.database_management"))


@database_routes.route("/status", methods=["GET"])
def database_status():
    """Check database file status."""
    db_path = DICT_PATH

    status = {
        "path": db_path,
        "exists": Path(db_path).exists(),
        "size": 0,
        "wal_exists": False,
        "shm_exists": False,
        "lock_exists": False,
    }

    if status["exists"]:
        status["size"] = Path(db_path).stat().st_size

    wal_file = Path(f"{db_path}-wal")
    if wal_file.exists():
        status["wal_exists"] = True
        status["wal_size"] = wal_file.stat().st_size

    shm_file = Path(f"{db_path}-shm")
    if shm_file.exists():
        status["shm_exists"] = True
        status["shm_size"] = shm_file.stat().st_size

    lock_file = Path(f"{db_path}.init.lock")
    if lock_file.exists():
        status["lock_exists"] = True

    return jsonify(status)
