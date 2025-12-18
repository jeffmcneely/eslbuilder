import os
import zipfile
import logging
import logging.config
from pathlib import Path
from flask import (
    Flask,
    request,
    render_template,
    redirect,
    url_for,
    send_from_directory,
    flash,
    jsonify,
    send_file,
)
from werkzeug.utils import secure_filename
from dotenv import load_dotenv
import json

# Configure logging to not disable existing loggers (important for Gunicorn)
logging.config.dictConfig(
    {
        "version": 1,
        "disable_existing_loggers": False,
    }
)

logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()

# Import celery app and task modules
from celery_config import celery_app as celery
import celery_gpu  # noqa: F401 - Import to register GPU tasks
import celery_cpu  # noqa: F401 - Import to register CPU tasks

# Use templates and static folders
TEMPLATE_DIR = os.path.join(os.path.dirname(__file__), "templates")
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
STORAGE_DIRECTORY_PATH = os.environ.get(
    "STORAGE_DIRECTORY", str(Path(__file__).parent.parent)
)
LOGS_DIR = Path(STORAGE_DIRECTORY_PATH) / "logs"

app = Flask(__name__, template_folder=TEMPLATE_DIR, static_folder=STATIC_DIR)

app.secret_key = os.environ.get("FLASK_SECRET_KEY", "supersecret")

# Paths
BASE_DIR = Path(__file__).parent.parent
STORAGE_HOME = os.environ.get("STORAGE_HOME", str(BASE_DIR))
STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY", str(BASE_DIR / "honeyspeak"))
# For PostgreSQL, DICT_PATH is only used as fallback for SQLite
POSTGRES_CONN = os.environ.get("POSTGRES_CONNECTION")
DICT_PATH = (
    os.environ.get("DATABASE_PATH", str(Path(STORAGE_DIRECTORY) / "Dictionary.sqlite"))
    if not POSTGRES_CONN
    else None
)
ASSET_DIR = os.environ.get(
    "ASSET_DIRECTORY", str(Path(STORAGE_DIRECTORY) / "assets_hires")
)
PACKAGE_DIR = os.environ.get(
    "PACKAGE_DIRECTORY", str(Path(STORAGE_DIRECTORY) / "assets")
)
WORDLIST_DIR = BASE_DIR

# Debug output for paths
print(f"[APP DEBUG] BASE_DIR: {BASE_DIR}")
print(f"[APP DEBUG] STORAGE_HOME: {STORAGE_HOME}")
print(f"[APP DEBUG] STORAGE_DIRECTORY: {STORAGE_DIRECTORY}")
print(f"[APP DEBUG] DICT_PATH: {DICT_PATH}")
print(f"[APP DEBUG] ASSET_DIR: {ASSET_DIR}")
print(f"[APP DEBUG] PACKAGE_DIR: {PACKAGE_DIR}")

# Ensure required directories exist
LOGS_DIR.mkdir(exist_ok=True)
Path(STORAGE_DIRECTORY).mkdir(parents=True, exist_ok=True)
Path(ASSET_DIR).mkdir(parents=True, exist_ok=True)
Path(PACKAGE_DIR).mkdir(parents=True, exist_ok=True)

print(f"[APP DEBUG] STORAGE_DIRECTORY exists: {Path(STORAGE_DIRECTORY).exists()}")
print(f"[APP DEBUG] ASSET_DIR exists: {Path(ASSET_DIR).exists()}")
print(f"[APP DEBUG] PACKAGE_DIR exists: {Path(PACKAGE_DIR).exists()}")

# Register moderator blueprint if available
try:
    # moderator.py lives next to this file in the scripts/ folder
    from moderator import moderator_bp  # type: ignore

    app.register_blueprint(moderator_bp, url_prefix="/moderator")
    print("[APP DEBUG] Moderator blueprint registered at /moderator")
    # Set the asset directory config for moderator
    app.config["ASSET_DIRECTORY"] = ASSET_DIR
except Exception as e:
    print(f"[APP DEBUG] Could not register moderator blueprint: {e}")
    import traceback

    traceback.print_exc()

# Register audio moderator blueprint
try:
    from audio_moderator import audio_moderator_bp  # type: ignore

    app.register_blueprint(audio_moderator_bp, url_prefix="/audio_moderator")
    print("[APP DEBUG] Audio moderator blueprint registered at /audio_moderator")
except Exception as e:
    print(f"[APP DEBUG] Could not register audio moderator blueprint: {e}")
    import traceback

    traceback.print_exc()

# Register automod blueprint
try:
    from automod import automod_bp

    app.register_blueprint(automod_bp, url_prefix="/automod")
    print("[APP DEBUG] Automod blueprint registered at /automod")
except Exception as e:
    print(f"[APP DEBUG] Could not register automod blueprint: {e}")
    import traceback

    traceback.print_exc()

# Register new route blueprints
try:
    from routes.tests import test_routes
    from routes.stories import story_routes
    from routes.packages import package_routes
    from routes.database import database_routes
    from routes.migration import migration_routes

    app.register_blueprint(test_routes)
    app.register_blueprint(story_routes)
    app.register_blueprint(package_routes)
    app.register_blueprint(database_routes)
    app.register_blueprint(migration_routes)

    print("[APP DEBUG] New route blueprints registered:")
    print("[APP DEBUG]   - test_routes at /tests")
    print("[APP DEBUG]   - story_routes at /stories")
    print("[APP DEBUG]   - package_routes at /packages")
    print("[APP DEBUG]   - database_routes at /database")
    print("[APP DEBUG]   - migration_routes at /migration")
except Exception as e:
    print(f"[APP DEBUG] Could not register route blueprints: {e}")
    import traceback

    traceback.print_exc()


# Jinja2 custom filters
@app.template_filter("filesizeformat")
def filesizeformat(num):
    """Format file size in human-readable format."""
    for unit in ["B", "KB", "MB", "GB"]:
        if abs(num) < 1024.0:
            return f"{num:3.1f} {unit}"
        num /= 1024.0
    return f"{num:.1f} TB"


@app.template_filter("timestamp_to_datetime")
def timestamp_to_datetime(timestamp):
    """Convert Unix timestamp to readable datetime."""
    from datetime import datetime

    return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")


# Utility: List package files
def list_package_files():
    pkg_dir = BASE_DIR / PACKAGE_DIR
    if not pkg_dir.exists():
        return []
    return [f.name for f in pkg_dir.iterdir() if f.is_file()]


def list_db_files():
    """List SQLite database files from PACKAGE_DIR (assets directory)."""
    pkg_dir = Path(PACKAGE_DIR)
    if not pkg_dir.exists():
        return []
    # Look for db.sqlite in the package directory
    db_files = [f for f in pkg_dir.glob("*.sqlite") if f.is_file()]
    return db_files


def list_log_files():
    """List all log files in logs directory."""
    if not LOGS_DIR.exists():
        return []
    # Include both .log and .txt files
    log_files = [f for f in LOGS_DIR.glob("*.log") if f.is_file()]
    txt_files = [f for f in LOGS_DIR.glob("*.txt") if f.is_file()]
    return sorted(log_files + txt_files, key=lambda x: x.stat().st_mtime, reverse=True)


def delete_old_logs(days: int = 14):
    """Delete log files not modified in the last {days} days.

    Args:
        days: Number of days to keep logs (default: 14)

    Returns:
        tuple: (deleted_count, deleted_files_list)
    """
    import time

    if not LOGS_DIR.exists():
        return (0, [])

    max_cutoff_time = time.time() - (days * 24 * 60 * 60)
    max_empty_time = time.time() - (3 * 24 * 60 * 60)  # 3 days for empty files
    deleted_files = []
    deleted_count = 0

    # Check both .log and .txt files
    for log_file in LOGS_DIR.glob("*"):
        if log_file.suffix not in [".log", ".txt"]:
            continue
        if not log_file.is_file():
            continue
        if log_file.stat().st_mtime > max_cutoff_time:
            continue
        if log_file.stat().st_size == 0 and log_file.stat().st_mtime > max_empty_time:
            continue
        try:
            log_file.unlink()
            deleted_files.append(log_file.name)
            deleted_count += 1
            logger.info(f"Deleted old log file: {log_file.name}")
        except Exception as e:
            logger.error(f"Failed to delete {log_file.name}: {e}")

    return (deleted_count, deleted_files)


# Routes
@app.route("/")
def index():
    return redirect("/health")


@app.route("/health")
def health():
    import requests
    import psycopg2
    import redis
    import pika
    from urllib.parse import urlparse

    results = {}

    # Blueprint endpoints - organized by category
    blueprint_endpoints = {
        "Core Routes": [
            {"path": "/build_dictionary", "name": "Build Dictionary"},
            {"path": "/build_assets", "name": "Asset Generation"},
        ],
        "Blueprint: Moderator": [
            {"path": "/moderator/", "name": "Moderator Dashboard"},
        ],
        "Blueprint: Audio Moderator": [
            {"path": "/audio_moderator/", "name": "Audio Moderator Dashboard"},
        ],
        "Blueprint: Package Routes": [
            {"path": "/packages/build", "name": "Build Package"},
            {"path": "/packages/download", "name": "Download Page"},
        ],
        "Blueprint: Story Routes": [
            {"path": "/stories/build", "name": "Build Stories"},
            {"path": "/stories/view", "name": "View Stories"},
        ],
        "Blueprint: Test Routes": [
            {"path": "/tests/build", "name": "Build Tests"},
            {"path": "/tests/view", "name": "View Tests"},
        ],
        "Blueprint: Database Routes": [
            {"path": "/database/", "name": "Database Management"},
            {"path": "/database/stats", "name": "Database Stats"},
        ],
        "Blueprint: Migration Routes": [
            {"path": "/migration/", "name": "Migration Tools"},
        ],
        "System Routes": [
            {"path": "/celery_status", "name": "Celery Status"},
            {"path": "/logs", "name": "Logs Viewer"},
        ],
    }

    # Test all endpoints
    with app.test_client() as client:
        for category, endpoints in blueprint_endpoints.items():
            results[category] = {}
            for ep_info in endpoints:
                ep = ep_info["path"]
                try:
                    resp = client.get(ep)
                    results[category][ep] = {
                        "name": ep_info["name"],
                        "status": resp.status_code == 200,
                        "code": resp.status_code,
                    }
                except Exception as e:
                    logger.error(f"Health check failed for {ep}: {e}")
                    results[category][ep] = {
                        "name": ep_info["name"],
                        "status": False,
                        "code": 500,
                        "error": str(e),
                    }

    # External services
    local_llm = os.getenv("LOCAL_LLM_URL")
    if local_llm:
        try:
            resp = requests.get(f"http://{local_llm}/", timeout=1)
            results["LOCAL_LLM_URL"] = resp.status_code == 200
        except:
            results["LOCAL_LLM_URL"] = False
    else:
        results["LOCAL_LLM_URL"] = False
        logger.warning("LOCAL_LLM_URL not set")

    comfy = os.getenv("COMFYUI_SERVER")
    if comfy:
        try:
            resp = requests.get(comfy, timeout=1)
            results["COMFYUI_SERVER"] = resp.status_code == 200
        except:
            results["COMFYUI_SERVER"] = False
    else:
        results["COMFYUI_SERVER"] = False
        logger.warning("COMFYUI_SERVER not set")

    # Connections
    postgres_conn = os.getenv("POSTGRES_CONNECTION")
    if postgres_conn:
        try:
            conn = psycopg2.connect(postgres_conn, connect_timeout=1)
            conn.close()
            results["POSTGRES_CONNECTION"] = True
        except:
            results["POSTGRES_CONNECTION"] = False
    else:
        results["POSTGRES_CONNECTION"] = False
        logger.warning("POSTGRES_CONNECTION not set")

    broker_url = os.getenv("CELERY_BROKER_URL")
    if broker_url:
        if "amqp://" in broker_url:
            try:
                parsed = urlparse(broker_url)
                credentials = pika.PlainCredentials(
                    parsed.username or "guest", parsed.password or "guest"
                )
                parameters = pika.ConnectionParameters(
                    host=parsed.hostname or "localhost",
                    port=parsed.port or 5672,
                    virtual_host=parsed.path.lstrip("/") or "/",
                    credentials=credentials,
                    connection_attempts=1,
                    socket_timeout=1,
                )
                connection = pika.BlockingConnection(parameters)
                connection.close()
                results["CELERY_BROKER_URL"] = "rabbitmq"
            except:
                results["CELERY_BROKER_URL"] = False
        elif "redis" in broker_url:
            try:
                r = redis.from_url(broker_url, socket_timeout=1)
                r.ping()
                r.close()
                results["CELERY_BROKER_URL"] = "redis"
            except:
                results["CELERY_BROKER_URL"] = False
        else:
            results["CELERY_BROKER_URL"] = False
    else:
        results["CELERY_BROKER_URL"] = False
        logger.warning("CELERY_BROKER_URL not set")

    backend_url = os.getenv("CELERY_RESULT_BACKEND")
    if backend_url:
        if "redis" in backend_url:
            try:
                r = redis.from_url(backend_url, socket_timeout=1)
                r.ping()
                r.close()
                results["CELERY_RESULT_BACKEND"] = "redis"
            except:
                results["CELERY_RESULT_BACKEND"] = False
        else:
            results["CELERY_RESULT_BACKEND"] = False
    else:
        results["CELERY_RESULT_BACKEND"] = False
        logger.warning("CELERY_RESULT_BACKEND not set")

    storage_dir = os.getenv("STORAGE_DIRECTORY")
    if storage_dir:
        results["STORAGE_DIRECTORY"] = os.access(storage_dir, os.W_OK)
    else:
        results["STORAGE_DIRECTORY"] = False
        logger.warning("STORAGE_DIRECTORY not set")

    dict_key = os.getenv("DICTIONARY_API_KEY")
    if dict_key:
        results["DICTIONARY_API_KEY"] = True
    else:
        results["DICTIONARY_API_KEY"] = False
        logger.warning("DICTIONARY_API_KEY not set")

    openai_key = os.getenv("OPENAI_API_KEY")
    if openai_key:
        results["OPENAI_API_KEY"] = True
    else:
        results["OPENAI_API_KEY"] = False
        logger.warning("OPENAI_API_KEY not set")

    debug_timing = os.getenv("DEBUG_TIMING", "0")
    results["DEBUG_TIMING"] = debug_timing

    celery_log_level = os.getenv("CELERYD_LOG_LEVEL", "DEBUG")
    results["CELERYD_LOG_LEVEL"] = celery_log_level

    return render_template("health.html", results=results)


@app.route("/build_dictionary", methods=["GET", "POST"])
def build_dictionary():
    if request.method == "POST":
        wordlist = request.files.get("wordlist")
        level = request.form.get("level", "none")

        if not wordlist:
            flash("No wordlist uploaded", "error")
            return redirect(url_for("build_dictionary"))

        # Read wordlist
        wl_path = BASE_DIR / secure_filename(wordlist.filename)
        wordlist.save(wl_path)

        try:
            with open(wl_path, "r") as f:
                words = [w.strip() for w in f.read().splitlines() if w.strip()]
        except Exception as e:
            flash(f"Error reading wordlist: {e}", "error")
            return redirect(url_for("build_dictionary"))

        # Get API key
        api_key = os.getenv("DICTIONARY_API_KEY")
        if not api_key:
            flash("DICTIONARY_API_KEY not set in environment", "error")
            return redirect(url_for("build_dictionary"))

        # Enqueue task using send_task with full task name
        task = celery.send_task(
            "scripts.celery_cpu.process_wordlist",
            args=[words, api_key, level],
        )
        level_msg = f" (level: {level.upper()})" if level != "none" else ""
        flash(
            f"Dictionary build started with {len(words)} words{level_msg} (task id: {task.id})",
            "info",
        )
        return redirect(url_for("task_status", task_id=task.id))

    # GET request - handle word search if query provided
    query = request.args.get("query", "").strip()
    word_data = None
    tables_exist = False
    word_list = []
    try:
        from libs.pg_dictionary import PostgresDictionary
        from libs.sqlite_dictionary import Flags

        pg_dict = PostgresDictionary()
        tables_exist = True  # PostgresDictionary ensures schema on init
        if query:
            #            word = pg_dict.get_word_by_text(query)
            word_list = pg_dict.get_words_by_text(query)
            for word in word_list:
                if word:
                    try:
                        # Build complete word data with definitions and assets
                        word_data = {
                            "word": word.word,
                            "fl": word.functional_label,
                            "uuid": word.uuid,
                            "flags": word.flags,
                            "level": word.level,
                            "definitions": [],
                            "assets": [],
                        }
                    except AttributeError as e:
                        logger.error(f"Malformed word object: {word}, error: {e}")
                        continue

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

                    # Get definitions with sid
                    shortdefs = pg_dict.get_shortdefs(word.uuid)
                    for sd in shortdefs:
                        word_data["definitions"].append(
                            {"sid": sd.id, "definition": sd.definition}
                        )

                    # Check filesystem for generated assets
                    try:
                        audio_dir = os.path.join(ASSET_DIR, "audio")
                        image_dir = os.path.join(ASSET_DIR, "image")

                        # Check for word audio
                        word_audio = f"word_{word.uuid}_0.aac"
                        if os.path.exists(os.path.join(audio_dir, word_audio)):
                            # Check if not already in assets from DB
                            if not any(
                                a["filename"] == word_audio for a in word_data["assets"]
                            ):
                                word_data["assets"].append(
                                    {
                                        "assetgroup": "word",
                                        "sid": 0,
                                        "definition_id": 0,
                                        "variant": 0,
                                        "package": None,
                                        "filename": word_audio,
                                        "source": "filesystem",
                                    }
                                )

                        # Check for definition audio and images
                        for sd in shortdefs:
                            # Check definition audio (variant 0)
                            def_audio = f"shortdef_{word.uuid}_{sd.id}_0.aac"
                            if os.path.exists(os.path.join(audio_dir, def_audio)):
                                if not any(
                                    a["filename"] == def_audio
                                    for a in word_data["assets"]
                                ):
                                    word_data["assets"].append(
                                        {
                                            "assetgroup": "shortdef",
                                            "sid": sd.id
                                            * 100,  # sid = def_id * 100 + variant
                                            "definition_id": sd.id,
                                            "variant": 0,
                                            "package": None,
                                            "filename": def_audio,
                                            "source": "filesystem",
                                        }
                                    )

                            # Check definition images (both variants)
                            for variant in range(2):
                                def_image = f"image_{word.uuid}_{sd.id}_{variant}.png"
                                if os.path.exists(os.path.join(image_dir, def_image)):
                                    if not any(
                                        a["filename"] == def_image
                                        for a in word_data["assets"]
                                    ):
                                        word_data["assets"].append(
                                            {
                                                "assetgroup": "image",
                                                "sid": sd.id * 100 + variant,
                                                "definition_id": sd.id,
                                                "variant": variant,
                                                "package": None,
                                                "filename": def_image,
                                                "source": "filesystem",
                                            }
                                        )
                    except Exception as fs_error:
                        logger.warning(
                            f"Error checking filesystem for assets: {fs_error}"
                        )
                    word_list.append(word_data)

    except Exception as e:
        flash(f"Error searching for word: {e}", "error")
        import traceback

        traceback.print_exc()

    return render_template(
        "build_dictionary.html",
        query=query,
        word_list=word_list,
        tables_exist=tables_exist,
    )


@app.route("/build_dictionary/single", methods=["POST"])
def build_dictionary_single():
    """Process a single word from the dictionary API."""
    word = request.form.get("word", "").strip().lower()
    function_label = request.form.get("function_label", "noun").strip()
    level = request.form.get("level", "z1").strip()

    print(f"[APP DEBUG] Single word request: {word}")

    if not word:
        flash("Please enter a word", "error")
        return redirect(url_for("build_dictionary"))

    # Get API key
    api_key = os.getenv("DICTIONARY_API_KEY")
    if not api_key:
        flash("DICTIONARY_API_KEY not set in environment", "error")
        return redirect(url_for("build_dictionary"))

    # Enqueue task for single word using send_task with full task name
    task = celery.send_task(
        "scripts.celery_cpu.fetch_and_process_word",
        args=[word, function_label, level, api_key],
    )
    flash(f"Fetching word '{word}' (task id: {task.id})", "info")
    return redirect(url_for("task_status", task_id=task.id))


@app.route("/build_assets", methods=["GET", "POST"])
def build_assets():
    # All options from build_assets.py
    #    TTS_MODELS = ["gpt-4o-mini-tts", "tts-1", "tts-1-hd", "comfy-tts", "xtts-v2"]
    # hiding xtts-v2 for now due to issues
    TTS_MODELS = ["gpt-4o-mini-tts", "tts-1", "tts-1-hd", "comfy-tts"]
    VOICES = [
        "alloy",
        "ash",
        "ballad",
        "coral",
        "echo",
        "fable",
        "onyx",
        "nova",
        "sage",
        "shimmer",
        "verse",
    ]
    IMAGE_MODELS = ["dall-e-2", "dall-e-3", "gpt-image-1", "sdxl_turbo"]
    IMAGE_SIZES = ["square", "vertical", "horizontal"]

    if request.method == "POST":
        # Parse options - checkboxes only send value if checked
        generate_audio = request.form.get("generate_audio") == "1"
        generate_images = request.form.get("generate_images") == "1"
        audio_model = request.form.get("audio_model", "gpt-4o-mini-tts")
        audio_voice = request.form.get("audio_voice", "alloy")
        image_model = request.form.get("image_model", "sdxl_turbo")
        image_size = request.form.get("image_size", "vertical")
        output_dir = request.form.get("outdir", ASSET_DIR)

        # Parse limit (0 = unlimited)
        try:
            limit = int(request.form.get("limit", "0"))
            if limit < 0:
                limit = 0
        except (ValueError, TypeError):
            limit = 0

        # Parse dry_run checkbox
        dry_run = request.form.get("dry_run") == "1"

        # Enqueue task using send_task with full task name
        task = celery.send_task(
            "scripts.celery_cpu.generate_all_assets",
            kwargs={
                "output_dir": output_dir,
                "generate_audio": generate_audio,
                "generate_images": generate_images,
                "audio_model": audio_model,
                "audio_voice": audio_voice,
                "image_model": image_model,
                "image_size": image_size,
                "limit": limit,
                "dry_run": dry_run,
            },
        )
        limit_msg = (
            f" (limited to {limit} word{'s' if limit != 1 else ''})"
            if limit > 0
            else ""
        )
        dry_run_msg = " (DRY RUN)" if dry_run else ""
        flash(
            f"Assets build started{limit_msg}{dry_run_msg} (task id: {task.id})", "info"
        )
        return redirect(url_for("task_status", task_id=task.id))

    # Check for dry run results
    dry_run_data = None
    dry_run_file = LOGS_DIR / "dry_run.json"
    if dry_run_file.exists():
        try:
            with open(dry_run_file, "r") as f:
                dry_run_data = json.load(f)
        except Exception as e:
            logger.warning(f"Failed to load dry run data: {e}")

    return render_template(
        "build_assets.html",
        tts_models=TTS_MODELS,
        default_tts_model="comfy-tts",
        default_tts_voice="alloy",
        default_image_model="sdxl_turbo",
        default_image_size="vertical",
        voices=VOICES,
        image_models=IMAGE_MODELS,
        image_sizes=IMAGE_SIZES,
        outdir=ASSET_DIR,
        dry_run_data=dry_run_data,
    )


@app.route("/asset/<path:filename>")
def serve_asset(filename):
    """Serve asset files (audio/images) for preview."""
    # Check audio directory
    audio_path = Path(ASSET_DIR) / "audio" / filename
    if audio_path.exists():
        return send_from_directory(Path(ASSET_DIR) / "audio", filename)

    # Check image directory
    image_path = Path(ASSET_DIR) / "image" / filename
    if image_path.exists():
        return send_from_directory(Path(ASSET_DIR) / "image", filename)

    # Check base asset directory
    base_path = Path(ASSET_DIR) / filename
    if base_path.exists():
        return send_from_directory(ASSET_DIR, filename)

    return "Asset not found", 404


@app.route("/task_status/<task_id>")
def task_status(task_id):
    res = celery.AsyncResult(task_id)
    status = res.status
    result = res.result if res.ready() else None

    # Get task progress if available
    progress = None
    if res.state == "PROGRESS":
        progress = res.info

    return render_template(
        "task_status.html",
        task_id=task_id,
        status=status,
        result=result,
        progress=progress,
    )


@app.route("/logs")
def logs():
    """Display list of log files."""
    delete_old_logs()  # Clean up old logs first
    log_files = list_log_files()
    return render_template("logs.html", log_files=log_files)


@app.route("/logs/<filename>")
def view_log(filename):
    """View a specific log file."""
    log_path = LOGS_DIR / secure_filename(filename)

    if not log_path.exists() or not log_path.is_file():
        flash("Log file not found", "error")
        return redirect(url_for("logs"))

    try:
        with open(log_path, "r") as f:
            content = f.read()
        return render_template("log_viewer.html", filename=filename, content=content)
    except Exception as e:
        flash(f"Error reading log file: {e}", "error")
        return redirect(url_for("logs"))


@app.route("/logs/<filename>/download")
def download_log(filename):
    """Download a log file."""
    log_path = LOGS_DIR / secure_filename(filename)

    if not log_path.exists() or not log_path.is_file():
        flash("Log file not found", "error")
        return redirect(url_for("logs"))

    return send_file(log_path, as_attachment=True, download_name=filename)


@app.route("/logs/<filename>/content")
def get_log_content(filename):
    """AJAX endpoint to get log file content."""
    log_path = LOGS_DIR / secure_filename(filename)

    if not log_path.exists() or not log_path.is_file():
        return jsonify({"error": "Log file not found"}), 404

    try:
        with open(log_path, "r") as f:
            content = f.read()
        return jsonify({"content": content, "filename": filename})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/celery_status")
def celery_status_page():
    """Celery queue status page with auto-refresh."""
    return render_template("celery_status.html")


@app.route("/api/celery_task_result/<task_id>")
def api_celery_task_result(task_id):
    """API endpoint to get the result of a specific Celery task."""
    try:
        from celery.result import AsyncResult

        task_result = AsyncResult(task_id, app=celery)

        response = {
            "task_id": task_id,
            "state": task_result.state,
            "result": task_result.result if task_result.ready() else None,
        }

        # Include progress info if available
        if task_result.state == "PROGRESS":
            response["result"] = task_result.info

        return jsonify(response)
    except Exception as e:
        return jsonify({"task_id": task_id, "state": "UNKNOWN", "error": str(e)}), 500


@app.route("/api/celery_status")
def api_celery_status():
    """API endpoint for AJAX polling of Celery status (workers, tasks, queues)."""
    from libs.celery_monitoring import get_celery_status

    response_data, status_code = get_celery_status(celery)
    return jsonify(response_data), status_code


@app.route("/api/celery_clear_queues", methods=["POST"])
def api_celery_clear_queues():
    """API endpoint to clear all pending tasks from Celery queues and revoke scheduled tasks."""
    from libs.celery_monitoring import clear_celery_queues

    response_data, status_code = clear_celery_queues(celery)
    return jsonify(response_data), status_code


@app.route("/build_package_db_only", methods=["POST"])
def build_package_db_only():
    """Export database tables only (PostgreSQL -> SQLite) without packaging assets."""
    from celery import chain

    try:
        # Chain the tasks: export first, then create bundle after completion
        chain_result = chain(
            celery.signature("scripts.celery_cpu.export_database_tables"),
            celery.signature(
                "scripts.celery_cpu.create_bundle_task",
                kwargs={"package_dir": PACKAGE_DIR},
                options={"priority": 5},
            ),
        ).apply_async()

        return jsonify(
            {
                "status": "success",
                "message": "Database export started",
                "task_id": chain_result.id,
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@app.route("/api/package_results")
def api_package_results():
    """Get the overall package results (database files and package zips)."""
    pkg_dir = Path(PACKAGE_DIR)
    expected_db_files = ["worddb.sqlite", "storydb.sqlite", "testdb.sqlite"]
    results = []
    success_count = 0

    # Check DB files
    for db in expected_db_files:
        db_path = pkg_dir / db
        size = db_path.stat().st_size if db_path.exists() else 0
        status = "success" if size > 0 else "failed"
        if status == "success":
            success_count += 1
        results.append({"name": db, "status": status, "size": size})

    # Check for all package_*.zip files
    if pkg_dir.exists():
        for zip_path in pkg_dir.glob("package_*.zip"):
            if zip_path.is_file():
                size = zip_path.stat().st_size
                status = "success" if size > 0 else "failed"
                if status == "success":
                    success_count += 1
                results.append({"name": zip_path.name, "status": status, "size": size})

    total_expected = (
        len(expected_db_files)
        + len([f for f in pkg_dir.glob("package_*.zip") if f.is_file()])
        if pkg_dir.exists()
        else len(expected_db_files)
    )
    summary = f"{success_count} out of {total_expected} succeeded"

    return jsonify({"status": "success", "summary": summary, "results": results})


@app.route("/api/package_results/<letter>")
def api_package_letter_results(letter):
    """Get individual letter package results from {letter}.json"""
    # Validate letter is in valid set
    if letter not in "abcdef0123456789":
        return jsonify({"status": "error", "error": "Invalid letter"}), 400

    result_file = Path(ASSET_DIR) / f"{letter}.json"
    if not result_file.exists():
        return jsonify(
            {
                "status": "not_found",
                "message": f"No results found for letter '{letter}'",
            }
        )

    try:
        with open(result_file, "r") as f:
            data = json.load(f)
        return jsonify(data)
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@app.route("/api/download_files")
def api_download_files():
    """Get list of available database and package files for download."""
    pkg_dir = Path(PACKAGE_DIR)
    db_files = []
    package_files = []

    if pkg_dir.exists():
        # Look for *.sqlite files in package directory
        db_files = [f.name for f in pkg_dir.glob("*.sqlite") if f.is_file()]
        # Include both package_*.zip and bundle_*.zip files
        bundle_files = [f.name for f in pkg_dir.glob("bundle_*.zip") if f.is_file()]
        package_zips = [f.name for f in pkg_dir.glob("package_*.zip") if f.is_file()]
        # Combine and sort (bundles first, then packages)
        package_files = sorted(bundle_files) + sorted(package_zips)

    return jsonify({"db_files": db_files, "package_files": package_files})


@app.route("/download_file/<path:filename>")
def download_file(filename):
    """Download a file from the package directory (backwards compatibility route)."""
    pkg_path = Path(PACKAGE_DIR) / filename
    if pkg_path.exists():
        return send_from_directory(PACKAGE_DIR, filename, as_attachment=True)
    # Fallback to base dir for legacy files
    fpath = BASE_DIR / filename
    if fpath.exists():
        return send_from_directory(BASE_DIR, filename, as_attachment=True)
    return jsonify({"error": "File not found"}), 404


# For Celery CLI discovery

# Run Flask app when executed directly
if __name__ == "__main__":
    print("[APP DEBUG] Starting Flask app...")
    app.run(host="0.0.0.0", port=5002, debug=True)
