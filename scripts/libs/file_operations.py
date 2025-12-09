"""
File operations for asset management.
All functions in this module are CPU-only operations.

Includes:
- File relocation and organization
- Conceptual image deletion (non-noun/verb)
- Word audio deletion
- Package cleanup
- Image variant renaming
"""

import os
import glob
import shutil
import logging
from pathlib import Path
from typing import Dict, List

logger = logging.getLogger(__name__)


def relocate_asset_files(asset_dir: str) -> Dict:
    """
    Relocate files in asset directory into organized subdirectories.

    Creates subdirectories: image/, audio/, temp/
    Moves image_* files to image/
    Moves *.aac files to audio/

    Args:
        asset_dir: Path to asset directory

    Returns:
        Dict with counts of files moved
    """
    logger.info(f"Starting file relocation in: {asset_dir}")

    try:
        asset_path = Path(asset_dir)
        if not asset_path.exists():
            error_msg = f"Asset directory does not exist: {asset_dir}"
            logger.error(error_msg)
            return {"status": "error", "error": error_msg}

        # Create subdirectories
        image_dir = asset_path / "image"
        audio_dir = asset_path / "audio"
        temp_dir = asset_path / "temp"

        image_dir.mkdir(exist_ok=True)
        audio_dir.mkdir(exist_ok=True)
        temp_dir.mkdir(exist_ok=True)

        logger.info("Created subdirectories: image/, audio/, temp/")

        images_moved = 0
        audio_moved = 0

        # Process files in the asset directory (not subdirectories)
        for item in asset_path.iterdir():
            if not item.is_file():
                continue

            filename = item.name

            # Move image_* files to image/
            if filename.startswith("image_"):
                target = image_dir / filename
                if not target.exists():  # Don't overwrite existing files
                    item.rename(target)
                    images_moved += 1
                    logger.debug(f"Moved to image/: {filename}")
                continue

            # Move *.aac files to audio/
            if filename.endswith(".aac"):
                target = audio_dir / filename
                if not target.exists():  # Don't overwrite existing files
                    item.rename(target)
                    audio_moved += 1
                    logger.debug(f"Moved to audio/: {filename}")
                continue

        logger.info(f"Relocation complete: {images_moved} images, {audio_moved} audio")

        return {
            "status": "success",
            "images_moved": images_moved,
            "audio_moved": audio_moved,
        }

    except Exception as e:
        logger.error(f"Error in relocate_asset_files: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


def delete_conceptual_images_workflow(
    asset_dir: str, db_connection, redis_client=None, progress_callback=None
) -> Dict:
    """
    Delete image assets where functional_label is NOT 'noun' or 'verb'.
    These are conceptual images (for adjectives, adverbs, etc.) that
    shouldn't have visual representations.

    Args:
        asset_dir: Directory containing image assets
        db_connection: PostgresDictionary instance
        redis_client: Optional Redis client for cache invalidation
        progress_callback: Optional callback(current, total, deleted_files, deleted_db_records)

    Returns:
        Dict with deletion results
    """
    logger.info("Starting deletion of conceptual images (non-noun/verb)")

    try:
        # Get all definitions with words, filtering for non-noun/verb
        all_definitions = db_connection.get_all_definitions_with_words()

        # Filter to only non-noun and non-verb entries
        conceptual_defs = [
            d for d in all_definitions if d["functional_label"] not in ["noun", "verb"]
        ]

        logger.info(
            f"Found {len(conceptual_defs)} definitions with non-noun/verb functional labels"
        )

        deleted_files = 0
        deleted_db_records = 0
        errors = []

        for i, defn in enumerate(conceptual_defs):
            uuid = defn["uuid"]
            def_id = defn["def_id"]
            word = defn["word"]
            functional_label = defn["functional_label"]

            # Check for image files matching this definition (both variants: 0 and 1)
            for variant in range(2):
                # Pattern: image_{uuid}_{def_id}_{variant}.{ext}
                for ext in ["png", "jpg", "heic"]:
                    filename = f"image_{uuid}_{def_id}_{variant}.{ext}"
                    file_path = Path(asset_dir) / filename

                    if file_path.exists():
                        try:
                            # Delete the file
                            file_path.unlink()
                            deleted_files += 1
                            logger.info(
                                f"Deleted file: {filename} (word={word}, label={functional_label})"
                            )

                            # Delete from Redis cache
                            if redis_client:
                                try:
                                    redis_client.srem("moderator:images:all", filename)
                                except Exception as e:
                                    logger.warning(
                                        f"Failed to remove from Redis cache: {e}"
                                    )

                        except Exception as e:
                            error_msg = f"Failed to delete {filename}: {e}"
                            logger.error(error_msg)
                            errors.append(error_msg)

            # Update progress
            if progress_callback and i % 100 == 0:
                progress_callback(
                    i + 1, len(conceptual_defs), deleted_files, deleted_db_records
                )

        logger.info(
            f"Deletion complete: {deleted_files} files, {deleted_db_records} DB records"
        )

        return {
            "status": "success",
            "definitions_processed": len(conceptual_defs),
            "deleted_files": deleted_files,
            "deleted_db_records": deleted_db_records,
            "errors": errors[:100],  # Limit error list to first 100
        }

    except Exception as e:
        logger.error(f"Error in delete_conceptual_images_workflow: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


def delete_word_audio_files(asset_dir: str, cached_assets=None) -> Dict:
    """
    Delete all word audio files (word_*.aac and shortdef_*.aac) from the asset directory.

    Args:
        asset_dir: Directory containing audio assets
        cached_assets: Optional set of cached asset filenames (for performance)

    Returns:
        Dict with deletion results
    """
    logger.info(f"Starting deletion of word audio files in {asset_dir}")

    results = {
        "files_deleted": 0,
        "bytes_freed": 0,
        "errors": [],
    }

    try:
        # If no cached assets provided, scan directory
        if cached_assets is None:
            cached_assets = set()
            for root, dirs, files in os.walk(asset_dir):
                for file in files:
                    if file.endswith(".aac") and (
                        file.startswith("word_") or file.startswith("shortdef_")
                    ):
                        cached_assets.add(file)

        # Find all word_*.aac and shortdef_*.aac files
        for filename in cached_assets:
            if not filename.endswith(".aac"):
                continue
            if not (filename.startswith("word_") or filename.startswith("shortdef_")):
                continue

            # Try multiple possible locations
            for subdir in ["", "audio"]:
                file_path = os.path.join(asset_dir, subdir, filename)
                if os.path.exists(file_path):
                    try:
                        file_size = os.path.getsize(file_path)
                        os.remove(file_path)
                        results["files_deleted"] += 1
                        results["bytes_freed"] += file_size
                        logger.debug(f"Deleted: {file_path} ({file_size} bytes)")
                    except Exception as e:
                        error_msg = f"Failed to delete {file_path}: {e}"
                        logger.error(error_msg)
                        results["errors"].append(error_msg)
                    break  # Only delete from first location found

        logger.info(
            f"Deletion complete: {results['files_deleted']} files, "
            f"{results['bytes_freed'] / 1024 / 1024:.2f} MB freed"
        )

        return {"status": "success", **results}

    except Exception as e:
        logger.error(f"Error in delete_word_audio_files: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


def clean_package_artifacts(asset_dir: str, package_dir: str = None) -> Dict:
    """
    Clean up packaging artifacts:
    - Delete all package* files in asset_dir
    - Delete db.sqlite in asset_dir
    - Delete all files in asset_dir/temp/*
    - Delete all files in package_dir if specified

    Args:
        asset_dir: Base asset directory
        package_dir: Optional package directory to clean

    Returns:
        Dict with counts of deleted items
    """
    logger.info(f"Starting package cleanup in {asset_dir}")

    results = {
        "package_files_deleted": 0,
        "temp_files_deleted": 0,
        "db_deleted": False,
        "errors": [],
    }

    try:
        # Delete all package* files in asset_dir
        package_pattern = os.path.join(asset_dir, "package*")
        for package_file in glob.glob(package_pattern):
            try:
                if os.path.isfile(package_file):
                    os.remove(package_file)
                    results["package_files_deleted"] += 1
                    logger.info(f"Deleted package file: {package_file}")
            except Exception as e:
                error_msg = f"Failed to delete {package_file}: {e}"
                logger.error(error_msg)
                results["errors"].append(error_msg)

        # Delete db.sqlite in asset_dir
        db_sqlite_path = os.path.join(asset_dir, "db.sqlite")
        if os.path.exists(db_sqlite_path):
            try:
                os.remove(db_sqlite_path)
                results["db_deleted"] = True
                logger.info(f"Deleted db.sqlite: {db_sqlite_path}")
            except Exception as e:
                error_msg = f"Failed to delete db.sqlite: {e}"
                logger.error(error_msg)
                results["errors"].append(error_msg)

        # Delete all files in asset_dir/temp/*
        temp_dir = os.path.join(asset_dir, "temp")
        if os.path.exists(temp_dir):
            # Recursively delete all subdirectories and files in temp/
            for item in os.listdir(temp_dir):
                item_path = os.path.join(temp_dir, item)
                try:
                    if os.path.isfile(item_path):
                        os.remove(item_path)
                        results["temp_files_deleted"] += 1
                    elif os.path.isdir(item_path):
                        # Count files before deletion
                        for root, dirs, files in os.walk(item_path):
                            results["temp_files_deleted"] += len(files)
                        shutil.rmtree(item_path)
                    logger.debug(f"Deleted temp item: {item_path}")
                except Exception as e:
                    error_msg = f"Failed to delete {item_path}: {e}"
                    logger.error(error_msg)
                    results["errors"].append(error_msg)

        # Also clean package_dir if specified
        if package_dir and os.path.exists(package_dir):
            for package_file in os.listdir(package_dir):
                file_path = os.path.join(package_dir, package_file)
                try:
                    if os.path.isfile(file_path):
                        os.remove(file_path)
                        results["package_files_deleted"] += 1
                        logger.info(f"Deleted package file: {file_path}")
                except Exception as e:
                    error_msg = f"Failed to delete {file_path}: {e}"
                    logger.error(error_msg)
                    results["errors"].append(error_msg)

        logger.info(f"Package cleanup complete: {results}")

        return {"status": "success", **results}

    except Exception as e:
        logger.error(f"Error in clean_package_artifacts: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {"status": "error", "error": str(e)}


def rename_image_variant_file(
    asset_dir: str, uuid: str, def_id: int, redis_client=None
) -> Dict:
    """
    Rename image variant 1 to variant 0 (promotes variant 1 to primary).
    Pattern: image_{uuid}_{def_id}_{variant}.{ext}

    Args:
        asset_dir: Directory containing images (checks image/ subdirectory)
        uuid: Word UUID
        def_id: Definition ID
        redis_client: Optional Redis client for cache updates

    Returns:
        Dict with rename result
    """
    logger.info(f"Renaming image variant: {uuid}_{def_id} (1 → 0)")

    try:
        # Images are in asset_dir/image/ subdirectory
        image_dir = Path(asset_dir) / "image"

        if not image_dir.exists():
            return {
                "status": "error",
                "error": f"Image directory does not exist: {image_dir}",
            }

        # Try all allowed extensions
        allowed_exts = [".png", ".jpg", ".heic"]
        renamed = False

        for ext in allowed_exts:
            variant_1_name = f"image_{uuid}_{def_id}_1{ext}"
            variant_0_name = f"image_{uuid}_{def_id}_0{ext}"

            variant_1_path = image_dir / variant_1_name
            variant_0_path = image_dir / variant_0_name

            if variant_1_path.exists():
                logger.info(f"Found {variant_1_name}, renaming to {variant_0_name}")

                # Rename variant 1 to variant 0
                variant_1_path.rename(variant_0_path)
                logger.info(
                    f"Successfully renamed {variant_1_name} to {variant_0_name}"
                )

                # Update Redis cache if provided
                if redis_client:
                    try:
                        redis_client.srem("moderator:images:all", variant_1_name)
                        redis_client.sadd("moderator:images:all", variant_0_name)
                        logger.debug(
                            f"Updated Redis cache: removed {variant_1_name}, added {variant_0_name}"
                        )
                    except Exception as e:
                        logger.warning(f"Failed to update Redis cache: {e}")

                renamed = True

                return {
                    "status": "success",
                    "renamed_from": variant_1_name,
                    "renamed_to": variant_0_name,
                    "uuid": uuid,
                    "def_id": def_id,
                }

        if not renamed:
            logger.info(
                f"No variant 1 found for {uuid}_{def_id} (silent failure as expected)"
            )
            return {
                "status": "skipped",
                "message": "Variant 1 does not exist",
                "uuid": uuid,
                "def_id": def_id,
                "asset_dir": asset_dir,
            }

    except Exception as e:
        logger.error(f"Error renaming image variant: {e}")
        import traceback

        logger.error(traceback.format_exc())
        return {
            "status": "error",
            "error": str(e),
            "silent_failure": True,
            "uuid": uuid,
            "def_id": def_id,
        }
