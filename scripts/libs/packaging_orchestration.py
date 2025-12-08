"""
Packaging orchestration for honeyspeak-builder.
Handles asset file discovery, parsing, encoding, and bundling workflows.
"""

import os
import glob
import re
import json
import logging
from typing import Dict, List, Tuple
from pathlib import Path

logger = logging.getLogger(__name__)


def parse_asset_filename(filename: str, asset_type: str) -> Dict:
    """
    Parse asset filename to extract uuid, assetgroup, definition ID, and variant.

    Patterns:
    - Audio (word): word_{uuid}_0.aac
    - Audio (shortdef): shortdef_{uuid}_{sid}.aac (NO variant suffix)
    - Audio (story): story_{uuid}_{paragraph_id}.aac
    - Image: image_{uuid}_{def_id}_{variant}.png

    Args:
        filename: Asset filename to parse
        asset_type: 'audio' or 'image'

    Returns:
        Dict with parsed fields or error status
    """
    if asset_type == "audio":
        if filename.startswith("word_"):
            # word_{uuid}_0.aac
            match = re.match(r"word_([a-f0-9-]+)_0\.aac", filename)
            if match:
                return {
                    "status": "success",
                    "uuid": match.group(1),
                    "assetgroup": "word",
                    "defn_id": 0,
                    "variant": 0,
                }
            return {
                "status": "error",
                "error": f"Failed to parse word audio: {filename}",
            }

        elif filename.startswith("shortdef_"):
            # Only accept shortdef_{uuid}_{sid}.aac (no variant suffix)
            match = re.match(r"shortdef_([a-f0-9-]+)_(\d+)\.aac", filename)
            if match:
                return {
                    "status": "success",
                    "uuid": match.group(1),
                    "assetgroup": "shortdef",
                    "defn_id": int(match.group(2)),
                    "variant": 0,
                }
            # Check for deprecated pattern with variant suffix
            if re.match(r"shortdef_([a-f0-9-]+)_(\d+)_(\d+)\.aac", filename):
                return {
                    "status": "deprecated",
                    "error": f"Old shortdef pattern with variant suffix: {filename}",
                }
            return {
                "status": "error",
                "error": f"Failed to parse shortdef audio: {filename}",
            }

        elif filename.startswith("story_"):
            # story_{uuid}_{paragraph_id}.aac
            match = re.match(r"story_([a-f0-9-]+)_(\d+)\.aac", filename)
            if match:
                return {
                    "status": "success",
                    "uuid": match.group(1),
                    "assetgroup": "story",
                    "defn_id": int(match.group(2)),
                    "variant": 0,
                }
            return {
                "status": "error",
                "error": f"Failed to parse story audio: {filename}",
            }

        return {"status": "error", "error": f"Unknown audio pattern: {filename}"}

    elif asset_type == "image":
        # image_{uuid}_{def_id}_{variant}.png
        match = re.match(r"image_([a-f0-9-]+)_(\d+)_(\d+)\.png", filename)
        if match:
            return {
                "status": "success",
                "uuid": match.group(1),
                "assetgroup": "image",
                "defn_id": int(match.group(2)),
                "variant": int(match.group(3)),
            }
        return {"status": "error", "error": f"Failed to parse image: {filename}"}

    return {"status": "error", "error": f"Unknown asset type: {asset_type}"}


def discover_files_for_letter(letter: str, asset_dir: str) -> List[Tuple[str, str]]:
    """
    Find all hires audio and image files matching the letter pattern.

    Args:
        letter: Single character (a-f, 0-9) to filter by UUID first letter
        asset_dir: Directory containing audio/ and image/ subdirectories

    Returns:
        List of (asset_type, filepath) tuples
    """
    hires_audio_dir = os.path.join(asset_dir, "audio")
    hires_image_dir = os.path.join(asset_dir, "image")

    files_to_process = []

    # Audio files
    if os.path.exists(hires_audio_dir):
        # Word audio: word_{uuid}_0.aac
        word_pattern = os.path.join(hires_audio_dir, f"word_{letter}*.aac")
        word_files = glob.glob(word_pattern)

        # Shortdef audio: shortdef_{uuid}_{sid}.aac
        shortdef_pattern = os.path.join(hires_audio_dir, f"shortdef_{letter}*.aac")
        shortdef_files = glob.glob(shortdef_pattern)

        # Story audio: story_{uuid}_{paragraph_id}.aac
        story_pattern = os.path.join(hires_audio_dir, f"story_{letter}*.aac")
        story_files = glob.glob(story_pattern)

        all_audio = word_files + shortdef_files + story_files
        files_to_process.extend([("audio", f) for f in all_audio])

        logger.info(
            f"Found {len(word_files)} word, {len(shortdef_files)} shortdef, "
            f"{len(story_files)} story audio files for letter '{letter}'"
        )

    # Image files
    if os.path.exists(hires_image_dir):
        # Image: image_{uuid}_{def_id}_{variant}.png
        image_pattern = os.path.join(hires_image_dir, f"image_{letter}*.png")
        image_files = glob.glob(image_pattern)
        files_to_process.extend([("image", f) for f in image_files])

        logger.info(f"Found {len(image_files)} image files for letter '{letter}'")

    logger.info(f"Total files for '{letter}': {len(files_to_process)}")
    return files_to_process


def process_packaging_batch(
    files_to_process: List[Tuple[str, str]],
    asset_dir: str,
    package_dir: str,
    letter: str,
    encode_audio_fn,
    encode_image_fn,
    progress_callback=None,
) -> Dict:
    """
    Process a batch of files for encoding and packaging.

    Args:
        files_to_process: List of (asset_type, filepath) tuples
        asset_dir: Base asset directory (for temp output)
        package_dir: Target package directory
        letter: Letter group being processed
        encode_audio_fn: Function to encode audio files
        encode_image_fn: Function to encode image files
        progress_callback: Optional callback for progress updates (current, total, meta)

    Returns:
        Dict with processing results
    """
    results = {
        "letter": letter,
        "total_files": len(files_to_process),
        "audio_encoded": 0,
        "audio_failed": 0,
        "images_encoded": 0,
        "images_failed": 0,
        "files_packaged": 0,
        "files_skipped": 0,
    }

    # Setup temp output directories
    temp_output_dir = os.path.join(asset_dir, "temp")
    temp_audio_dir = os.path.join(temp_output_dir, letter, "audio")
    temp_image_dir = os.path.join(temp_output_dir, letter, "image")
    os.makedirs(temp_audio_dir, exist_ok=True)
    os.makedirs(temp_image_dir, exist_ok=True)
    os.makedirs(package_dir, exist_ok=True)

    for i, (asset_type, filepath) in enumerate(files_to_process):
        filename = os.path.basename(filepath)

        # Parse filename
        parsed = parse_asset_filename(filename, asset_type)

        if parsed["status"] == "deprecated":
            logger.warning(f"Skipping deprecated pattern: {parsed['error']}")
            results["audio_failed"] += 1
            continue

        if parsed["status"] != "success":
            logger.warning(parsed["error"])
            if asset_type == "audio":
                results["audio_failed"] += 1
            else:
                results["images_failed"] += 1
            continue

        # Extract parsed fields
        uuid = parsed["uuid"]
        assetgroup = parsed["assetgroup"]
        defn_id = parsed["defn_id"]
        variant = parsed["variant"]

        # Encode and package
        if asset_type == "audio":
            logger.debug(f"Encoding audio: {filepath}")
            result = encode_audio_fn(
                input_file=filepath,
                output_dir=temp_output_dir,
                package_dir=package_dir,
                uuid=uuid,
                assetgroup=assetgroup,
                defn_id=defn_id,
                variant=variant,
            )

            if result["status"] == "success":
                results["audio_encoded"] += 1
                results["files_packaged"] += 1
                logger.debug(f"Encoded and packaged {filename}")
            elif result["status"] == "skipped":
                results["files_skipped"] += 1
                logger.debug(f"Skipped already-encoded {filename}")
            else:
                results["audio_failed"] += 1
                logger.warning(
                    f"Failed to encode {filename}: {result.get('error', 'unknown')}"
                )

        elif asset_type == "image":
            logger.debug(f"Encoding image: {filepath}")
            result = encode_image_fn(
                input_file=filepath,
                output_dir=temp_output_dir,
                package_dir=package_dir,
                uuid=uuid,
                assetgroup=assetgroup,
                defn_id=defn_id,
                variant=variant,
            )

            if result["status"] == "success":
                results["images_encoded"] += 1
                results["files_packaged"] += 1
                logger.debug(f"Encoded and packaged {filename}")
            elif result["status"] == "skipped":
                results["files_skipped"] += 1
                logger.debug(f"Skipped already-encoded {filename}")
            else:
                results["images_failed"] += 1
                logger.warning(
                    f"Failed to encode {filename}: {result.get('error', 'unknown')}"
                )

        # Progress callback
        if progress_callback and i % 50 == 0:
            progress_callback(
                current=i + 1,
                total=len(files_to_process),
                meta={
                    "letter": letter,
                    "audio_encoded": results["audio_encoded"],
                    "images_encoded": results["images_encoded"],
                },
            )

    logger.info(f"Packaging complete for '{letter}': {results}")

    # Save results to {letter}.json
    try:
        result_file = os.path.join(asset_dir, f"{letter}.json")
        with open(result_file, "w") as f:
            json.dump({"status": "success", **results}, f, indent=2)
        logger.info(f"Saved results to {result_file}")
    except Exception as e:
        logger.warning(f"Failed to save results to JSON: {e}")

    return {"status": "success", **results}


def parse_chord_results(chord_results, package_dir_arg):
    """
    Parse arguments from Celery chord callback vs direct invocation.

    Args:
        chord_results: First arg - could be list (chord results), dict (single result),
                      string (package_dir), or None
        package_dir_arg: Second arg - package_dir if direct invocation

    Returns:
        Tuple of (package_dir, chord_results_list or None)
    """
    if isinstance(chord_results, list):
        # Chord callback mode: results are in the list
        logger.info(f"Chord callback mode: received {len(chord_results)} results")
        success_count = sum(
            1
            for r in chord_results
            if isinstance(r, dict) and r.get("status") == "success"
        )
        error_count = len(chord_results) - success_count
        logger.info(f"Chord results: {success_count} successful, {error_count} failed")
        return (package_dir_arg, chord_results)

    elif isinstance(chord_results, dict):
        # Single dict result (e.g., database export only)
        logger.info(
            f"Single dict result mode: {chord_results.get('status', 'unknown')}"
        )
        return (package_dir_arg, [chord_results])

    elif isinstance(chord_results, str):
        # Chord callback mode where package_dir was passed as first positional arg
        logger.info(f"Direct string argument mode: package_dir={chord_results}")
        return (chord_results, None)

    elif chord_results is None:
        # Direct invocation mode
        logger.info(f"Direct invocation mode: package_dir={package_dir_arg}")
        return (package_dir_arg, None)

    else:
        # Unexpected format - log warning and try to handle
        logger.warning(
            f"Unexpected chord_results type: {type(chord_results)}, value: {chord_results}"
        )
        if hasattr(chord_results, "__str__"):
            return (str(chord_results), None)
        return (package_dir_arg, None)


def clean_existing_bundles(package_dir: str) -> int:
    """
    Remove existing bundle_*.zip files from package directory.

    Args:
        package_dir: Path to package directory

    Returns:
        Number of bundle files deleted
    """
    pkg_dir = Path(package_dir)
    if not pkg_dir.exists():
        return 0

    deleted_count = 0
    for bundle_file in pkg_dir.glob("bundle_*.zip"):
        try:
            bundle_file.unlink()
            deleted_count += 1
            logger.info(f"Removed existing bundle: {bundle_file.name}")
        except Exception as e:
            logger.warning(f"Failed to remove existing bundle {bundle_file.name}: {e}")

    if deleted_count > 0:
        logger.info(f"Cleaned up {deleted_count} existing bundle files")

    return deleted_count


def create_zip_bundle(package_dir: str, progress_callback=None) -> Dict:
    """
    Create a timestamped zip bundle of all files in package directory.

    Args:
        package_dir: Path to package directory
        progress_callback: Optional callback for progress updates (current, total_bytes)

    Returns:
        Dict with bundle creation results
    """
    import zipfile
    import tempfile
    import shutil
    from datetime import datetime

    pkg_dir = Path(package_dir)
    if not pkg_dir.exists():
        logger.error(f"Package directory does not exist: {package_dir}")
        return {"status": "error", "error": "Package directory does not exist"}

    # Generate timestamped filename
    now = datetime.now()
    bundle_filename = f"bundle_{now.strftime('%Y%m%d_%H%M')}.zip"

    # Create temporary zip file
    temp_dir = tempfile.mkdtemp()
    temp_zip_path = os.path.join(temp_dir, bundle_filename)

    logger.info(f"Creating zip file: {temp_zip_path}")

    try:
        with zipfile.ZipFile(temp_zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            file_count = 0
            total_size = 0

            for file_path in pkg_dir.rglob("*"):
                if file_path.is_file():
                    # Add file to zip with relative path
                    arcname = file_path.relative_to(pkg_dir)
                    file_size = file_path.stat().st_size
                    zipf.write(file_path, arcname)
                    file_count += 1
                    total_size += file_size

                    # Progress callback every 10 files
                    if progress_callback and file_count % 10 == 0:
                        progress_callback(current=file_count, total_bytes=total_size)
                        logger.info(
                            f"Processed {file_count} files, {total_size:,} bytes"
                        )

        if file_count == 0:
            logger.warning("No files found in package directory")
            # Clean up temp files
            try:
                os.remove(temp_zip_path)
                os.rmdir(temp_dir)
            except:
                pass
            return {"status": "error", "error": "No files found in package directory"}

        # Move temp zip to package directory
        final_zip_path = pkg_dir / bundle_filename

        # Safety check - remove if exists (shouldn't be needed after clean_existing_bundles)
        if final_zip_path.exists():
            logger.info(f"Removing existing bundle: {final_zip_path}")
            final_zip_path.unlink()

        logger.info(f"Moving bundle to: {final_zip_path}")
        shutil.move(temp_zip_path, final_zip_path)

        # Clean up temp directory
        try:
            os.rmdir(temp_dir)
        except:
            pass

        bundle_size = final_zip_path.stat().st_size
        logger.info(
            f"Bundle created successfully: {bundle_filename} ({file_count} files, {bundle_size:,} bytes)"
        )

        return {
            "status": "success",
            "filename": bundle_filename,
            "file_count": file_count,
            "size": bundle_size,
        }

    except Exception as e:
        logger.error(f"Error creating bundle: {e}", exc_info=True)
        # Clean up temp files
        try:
            if os.path.exists(temp_zip_path):
                os.remove(temp_zip_path)
            if os.path.exists(temp_dir):
                os.rmdir(temp_dir)
        except:
            pass
        return {"status": "error", "error": str(e)}
