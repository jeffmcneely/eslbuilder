"""
Common helper functions shared between Flask routes and Celery tasks.
Extracted to prevent code duplication across blueprints and task modules.
"""

import os
import re
from pathlib import Path
from typing import Dict, Optional, Tuple
import uuid as uuid_lib


def parse_function_label(abbr: str) -> str:
    """
    Parse function label abbreviation to full form.

    Args:
        abbr: Abbreviation like "n.", "v.", "adj.", etc.

    Returns:
        Full function label like "noun", "verb", "adjective", etc.
    """
    match abbr:
        case "n.":
            return "noun"
        case "v.":
            return "verb"
        case "adj.":
            return "adjective"
        case "adv.":
            return "adverb"
        case "prep.":
            return "preposition"
        case "conj.":
            return "conjunction"
        case "interj.":
            return "interjection"
        case "pron.":
            return "pronoun"
        case _:
            return abbr


def validate_uuid(uuid_str: str) -> bool:
    """
    Validate if a string is a valid UUID.

    Args:
        uuid_str: String to validate

    Returns:
        True if valid UUID, False otherwise
    """
    try:
        uuid_lib.UUID(uuid_str)
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def sanitize_filename(filename: str) -> str:
    """
    Sanitize a filename by removing or replacing invalid characters.

    Args:
        filename: Original filename

    Returns:
        Sanitized filename safe for filesystem use
    """
    # Remove any path components
    filename = os.path.basename(filename)
    # Replace invalid characters with underscore
    filename = re.sub(r'[<>:"/\\|?*]', "_", filename)
    # Remove leading/trailing dots and spaces
    filename = filename.strip(". ")
    return filename or "unnamed"


def get_storage_paths() -> Dict[str, Path]:
    """
    Get standardized storage paths from environment variables.

    Returns:
        Dict with keys: storage_home, storage_directory, asset_directory,
        package_directory, database_path, logs_dir
    """
    base_dir = Path(__file__).parent.parent.parent
    storage_home = os.environ.get("STORAGE_HOME", str(base_dir))
    storage_directory = os.environ.get(
        "STORAGE_DIRECTORY", str(Path(storage_home) / "honeyspeak")
    )

    return {
        "storage_home": Path(storage_home),
        "storage_directory": Path(storage_directory),
        "asset_directory": Path(
            os.environ.get(
                "ASSET_DIRECTORY", str(Path(storage_directory) / "assets_hires")
            )
        ),
        "package_directory": Path(
            os.environ.get("PACKAGE_DIRECTORY", str(Path(storage_directory) / "assets"))
        ),
        "database_path": Path(
            os.environ.get(
                "DATABASE_PATH", str(Path(storage_directory) / "Dictionary.sqlite")
            )
        ),
        "logs_dir": Path(storage_directory) / "logs",
    }


def format_task_result(
    status: str,
    message: Optional[str] = None,
    data: Optional[Dict] = None,
    error: Optional[str] = None,
) -> Dict:
    """
    Format a consistent task result dictionary.

    Args:
        status: Status string ('success', 'error', 'pending', etc.)
        message: Optional message string
        data: Optional data dictionary
        error: Optional error message

    Returns:
        Formatted result dictionary
    """
    result = {"status": status}

    if message:
        result["message"] = message
    if data:
        result["data"] = data
    if error:
        result["error"] = error

    return result


def parse_word_line(line: str) -> Optional[Tuple[str, list]]:
    """
    Parse a word line from wordlist file.

    Format: "word text function_label1, function_label2"
    Example: "apple n., v."

    Args:
        line: Line from wordlist

    Returns:
        Tuple of (word_text, list_of_function_labels) or None if invalid
    """
    line = line.strip()
    if not line:
        return None

    match = re.match(r"^([a-zA-Z ]+) ([a-z./, ]+)$", line)
    if not match:
        return None

    word_text = match.group(1).strip()
    labels_str = match.group(2)

    # Split by comma and parse each label
    labels = []
    for abbr in labels_str.split(","):
        abbr = abbr.strip()
        if abbr:
            labels.append(parse_function_label(abbr))

    return (word_text, labels) if labels else None
