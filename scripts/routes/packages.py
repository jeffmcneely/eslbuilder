"""
Package Routes Blueprint
Handles packaging, bundling, and file download operations for the dictionary assets.
"""

import os
import zipfile
from pathlib import Path
from flask import (
    Blueprint,
    request,
    render_template,
    redirect,
    url_for,
    flash,
    jsonify,
    send_from_directory,
    send_file,
)
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Import celery app from celery_tasks
from celery_tasks import celery_app as celery

# Create blueprint
package_routes = Blueprint("package_routes", __name__, url_prefix="/packages")

# Environment paths
BASE_DIR = Path(__file__).parent.parent.parent
STORAGE_DIRECTORY = os.environ.get("STORAGE_DIRECTORY", str(BASE_DIR / "honeyspeak"))
ASSET_DIR = os.environ.get(
    "ASSET_DIRECTORY", str(Path(STORAGE_DIRECTORY) / "assets_hires")
)
PACKAGE_DIR = os.environ.get(
    "PACKAGE_DIRECTORY", str(Path(STORAGE_DIRECTORY) / "assets")
)


def list_db_files():
    """List SQLite database files from PACKAGE_DIR (assets directory)."""
    pkg_dir = Path(PACKAGE_DIR)
    if not pkg_dir.exists():
        return []
    # Look for db.sqlite in the package directory
    db_files = [f for f in pkg_dir.glob("*.sqlite") if f.is_file()]
    return db_files


def list_package_files():
    pkg_dir = Path(PACKAGE_DIR)
    if not pkg_dir.exists():
        return []
    # Return file objects like list_db_files does
    return [f for f in pkg_dir.iterdir() if f.is_file() and f.suffix == ".zip"]


@package_routes.route("/build", methods=["GET", "POST"])
def build_package():
    if request.method == "POST":
        asset_dir = request.form.get("asset_dir", ASSET_DIR)
        package_dir = request.form.get("packagedir", PACKAGE_DIR)

        db_path = os.path.join(STORAGE_DIRECTORY, "Dictionary.sqlite")

        # Enqueue task using send_task with full task name
        task = celery.send_task(
            "scripts.celery_tasks.package_all_assets",
            args=[db_path, asset_dir, package_dir],
        )
        flash(f"Packaging started (task id: {task.id})", "info")
        return redirect(url_for("package_routes.build_package"))

    return render_template(
        "build_package.html", package_dir=PACKAGE_DIR, asset_dir=ASSET_DIR
    )


@package_routes.route("/build_db_only", methods=["POST"])
def build_package_db_only():
    """Export database tables only (PostgreSQL -> SQLite) without packaging assets"""
    package_dir = request.form.get("packagedir", PACKAGE_DIR)

    try:
        # For DB-only export, we just need to determine output path
        db_path = os.path.join(STORAGE_DIRECTORY, "Dictionary.sqlite")

        # Chain the tasks: export first, then create bundle after completion
        from celery import chain

        chain_result = chain(
            celery.signature(
                "scripts.celery_tasks.export_database_tables",
            ),
            celery.signature(
                "scripts.celery_tasks.create_bundle_task",
                kwargs={"package_dir": package_dir},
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


@package_routes.route("/api/results")
def get_package_results():
    """Get the overall package results from package_result.json"""
    # Check for database files and package files in PACKAGE_DIR
    pkg_dir = Path(PACKAGE_DIR)
    expected_db_files = ["worddb.sqlite", "storydb.sqlite", "testdb.sqlite"]
    db_files = []
    package_files = []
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


@package_routes.route("/api/results/<letter>")
def get_package_letter_results(letter):
    """Get individual letter package results from {letter}.json"""
    import json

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


@package_routes.route("/api/download_files")
def get_download_files():
    """Get list of available database and package files for download"""
    try:
        pkg_dir = Path(PACKAGE_DIR)
        db_files = []
        package_files = []

        if pkg_dir.exists():
            # Look for db.sqlite in package directory
            db_files = [f.name for f in pkg_dir.glob("*.sqlite") if f.is_file()]
            # Include both package_*.zip and bundle_*.zip files
            package_files = [
                f.name for f in pkg_dir.glob("package_*.zip") if f.is_file()
            ]
            bundle_files = [f.name for f in pkg_dir.glob("bundle_*.zip") if f.is_file()]
            # Combine and sort (bundles first, then packages)
            package_files = sorted(bundle_files) + sorted(package_files)

        return jsonify(
            {
                "status": "success",
                "db_files": sorted(db_files),
                "package_files": package_files,
            }
        )
    except Exception as e:
        return jsonify({"status": "error", "error": str(e)}), 500


@package_routes.route("/api/create_bundle", methods=["POST"])
def create_bundle():
    """Create a timestamped zip bundle of all files in PACKAGE_DIR (async via Celery)"""
    try:
        # Enqueue task using send_task with full task name and highest priority
        task = celery.send_task(
            "scripts.celery_tasks.create_bundle_task",
            kwargs={"package_dir": PACKAGE_DIR},
            priority=5,  # Highest priority (0-5 scale)
        )

        return jsonify(
            {
                "status": "started",
                "message": "Bundle creation started",
                "task_id": task.id,
            }
        )
    except Exception as e:
        import logging

        logger = logging.getLogger(__name__)
        logger.error(f"Error enqueueing bundle creation: {e}", exc_info=True)
        return jsonify({"status": "error", "error": str(e)}), 500


@package_routes.route("/download")
def download():
    db_files = list_db_files()
    pkg_files = list_package_files()
    return render_template(
        "download.html", db_files=db_files, pkg_files=pkg_files, package_dir=PACKAGE_DIR
    )


@package_routes.route("/download/<path:filename>")
def download_file(filename):
    # Serve from package dir first (where db.sqlite and package zips are)
    pkg_path = Path(PACKAGE_DIR) / filename
    if pkg_path.exists():
        return send_from_directory(PACKAGE_DIR, filename, as_attachment=True)
    # Fallback to base dir for legacy files
    fpath = BASE_DIR / filename
    if fpath.exists():
        return send_from_directory(BASE_DIR, filename, as_attachment=True)
    flash("File not found", "error")
    return redirect(url_for("package_routes.download"))
