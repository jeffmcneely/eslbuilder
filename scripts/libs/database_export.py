"""
Database export operations for PostgreSQL to SQLite conversion.
Extracted from celery_tasks.py to reduce file size.
"""

import os
import logging
import tempfile
import shutil
from pathlib import Path
from typing import Dict, Optional, Callable

logger = logging.getLogger(__name__)


def export_postgres_to_sqlite(
    assets_dir: str, progress_callback: Optional[Callable[[str, str], None]] = None
) -> Dict:
    """
    Export PostgreSQL database to three SQLite files: worddb.sqlite, storydb.sqlite, testdb.sqlite.
    Creates databases in a temporary location and moves them to assets_dir after completion.

    Args:
        assets_dir: Final destination directory for SQLite files
        progress_callback: Optional callback function(stage, message) for progress updates

    Returns:
        Dict with export results containing:
            - status: 'success', 'partial', or 'error'
            - databases: Dict of database info (worddb, storydb, testdb)
            - failed_databases: List of failed DBs (if status='partial')
            - error: Error message (if status='error')
    """
    # Get PostgreSQL connection string
    pg_conn_str = os.getenv("POSTGRES_CONNECTION") or os.getenv("POSTGRES_CONN")
    if not pg_conn_str:
        error_msg = "POSTGRES_CONNECTION environment variable not set"
        logger.error(error_msg)
        return {"status": "error", "error": error_msg}

    # Create output directory
    os.makedirs(assets_dir, exist_ok=True)

    # Create temporary directory for all exports
    temp_dir = tempfile.mkdtemp()
    logger.info(f"Created temporary directory: {temp_dir}")

    try:
        # Import conversion functions
        from convert_postgres_to_sqlite import (
            convert_word_database,
            convert_story_database,
            convert_test_database,
        )

        results = {"status": "success", "databases": {}}

        # Export word database
        logger.info("=" * 60)
        logger.info("Exporting word database...")
        logger.info("=" * 60)
        if progress_callback:
            progress_callback("worddb", "Starting word database export...")

        temp_word_path = os.path.join(temp_dir, "worddb.sqlite")
        word_success = convert_word_database(
            postgres_conn=pg_conn_str, sqlite_path=temp_word_path, batch_size=1000
        )

        if word_success:
            final_word_path = os.path.join(assets_dir, "worddb.sqlite")
            if os.path.exists(final_word_path):
                os.remove(final_word_path)
                logger.info(f"Removed existing {final_word_path}")

            shutil.move(temp_word_path, final_word_path)
            word_size = os.path.getsize(final_word_path)
            logger.info(
                f"Moved worddb.sqlite to {final_word_path} ({word_size:,} bytes)"
            )

            results["databases"]["worddb"] = {
                "status": "success",
                "path": final_word_path,
                "size": word_size,
            }
            if progress_callback:
                progress_callback("worddb", f"Completed: {word_size:,} bytes")
        else:
            results["databases"]["worddb"] = {
                "status": "failed",
                "error": "Conversion returned False",
            }
            logger.error("Word database conversion failed")
            if progress_callback:
                progress_callback("worddb", "Failed")

        # Export story database
        logger.info("=" * 60)
        logger.info("Exporting story database...")
        logger.info("=" * 60)
        if progress_callback:
            progress_callback("storydb", "Starting story database export...")

        temp_story_path = os.path.join(temp_dir, "storydb.sqlite")
        story_success = convert_story_database(
            postgres_conn=pg_conn_str, sqlite_path=temp_story_path, batch_size=1000
        )

        if story_success:
            final_story_path = os.path.join(assets_dir, "storydb.sqlite")
            if os.path.exists(final_story_path):
                os.remove(final_story_path)
                logger.info(f"Removed existing {final_story_path}")

            shutil.move(temp_story_path, final_story_path)
            story_size = os.path.getsize(final_story_path)
            logger.info(
                f"Moved storydb.sqlite to {final_story_path} ({story_size:,} bytes)"
            )

            results["databases"]["storydb"] = {
                "status": "success",
                "path": final_story_path,
                "size": story_size,
            }
            if progress_callback:
                progress_callback("storydb", f"Completed: {story_size:,} bytes")
        else:
            results["databases"]["storydb"] = {
                "status": "failed",
                "error": "Conversion returned False",
            }
            logger.error("Story database conversion failed")
            if progress_callback:
                progress_callback("storydb", "Failed")

        # Export test database
        logger.info("=" * 60)
        logger.info("Exporting test database...")
        logger.info("=" * 60)
        if progress_callback:
            progress_callback("testdb", "Starting test database export...")

        temp_test_path = os.path.join(temp_dir, "testdb.sqlite")
        test_success = convert_test_database(
            postgres_conn=pg_conn_str, sqlite_path=temp_test_path, batch_size=1000
        )

        if test_success:
            final_test_path = os.path.join(assets_dir, "testdb.sqlite")
            if os.path.exists(final_test_path):
                os.remove(final_test_path)
                logger.info(f"Removed existing {final_test_path}")

            shutil.move(temp_test_path, final_test_path)
            test_size = os.path.getsize(final_test_path)
            logger.info(
                f"Moved testdb.sqlite to {final_test_path} ({test_size:,} bytes)"
            )

            results["databases"]["testdb"] = {
                "status": "success",
                "path": final_test_path,
                "size": test_size,
            }
            if progress_callback:
                progress_callback("testdb", f"Completed: {test_size:,} bytes")
        else:
            results["databases"]["testdb"] = {
                "status": "failed",
                "error": "Conversion returned False",
            }
            logger.error("Test database conversion failed")
            if progress_callback:
                progress_callback("testdb", "Failed")

        # Check if any database failed
        failed_dbs = [
            db
            for db, info in results["databases"].items()
            if info["status"] == "failed"
        ]
        if failed_dbs:
            results["status"] = "partial"
            results["failed_databases"] = failed_dbs
            logger.warning(f"Some databases failed to export: {failed_dbs}")
        else:
            logger.info("All databases exported successfully!")

        return results

    except Exception as e:
        logger.error(f"Error during database export: {e}", exc_info=True)
        return {"status": "error", "error": str(e)}
    finally:
        # Clean up temporary directory
        try:
            shutil.rmtree(temp_dir)
            logger.info(f"Cleaned up temporary directory: {temp_dir}")
        except Exception as cleanup_error:
            logger.warning(f"Could not clean up temp directory: {cleanup_error}")
