"""
Test routes blueprint - handles test creation and management.
Routes moved from app.py for better organization.
"""

import os
import logging
from flask import Blueprint, request, render_template, jsonify
from libs.pg_dictionary import PostgresDictionary
from libs.sqlite_dictionary import SQLiteDictionary
from libs.pg_test import PostgresTestDatabase

logger = logging.getLogger(__name__)

# Create blueprint with /tests prefix
test_routes = Blueprint("test_routes", __name__, url_prefix="/tests")

# Get database configuration from environment
POSTGRES_CONN = os.getenv("POSTGRES_CONNECTION")
DICT_PATH = os.getenv("DATABASE_PATH")


@test_routes.route("/build")
def build():
    """Render test building page."""
    return render_template("build_tests.html")


@test_routes.route("/view")
def view():
    """Render test viewing page."""
    return render_template("view_tests.html")


@test_routes.route("/api/tests")
def get_tests():
    """Get all tests."""
    try:
        with PostgresTestDatabase() as testdb:
            tests = testdb.get_all_tests()
            # If no tests exist, create a default one
            if not tests:
                test_id = testdb.create_test("sentence grammar")
                tests = testdb.get_all_tests()
            test_list = [{"id": t.id, "name": t.name} for t in tests]
        return jsonify(success=True, tests=test_list)
    except Exception as e:
        import traceback

        error_details = traceback.format_exc()
        logger.error(f"[get_tests ERROR] {error_details}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/questions", methods=["POST"])
def add_question():
    """Add a new question to a test."""
    prompt = request.form.get("prompt", "").strip()
    test_id = request.form.get("test_id")
    level = request.form.get("level", "a1").strip().lower()

    if not prompt:
        return jsonify(success=False, error="No prompt provided.")
    if not test_id:
        return jsonify(success=False, error="No test selected.")

    try:
        with PostgresTestDatabase() as testdb:
            qid = testdb.create_question(int(test_id), prompt, level=level)
        return jsonify(success=True, question_id=qid)
    except Exception as e:
        logger.error(f"[add_question ERROR] {e}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/words")
def get_words():
    """Get random words filtered by function label and level."""
    label = request.args.get("label", "")
    count = int(request.args.get("count", 100))
    level = request.args.get("level", "").strip().lower()

    try:
        db = PostgresDictionary()

        if label == "proper noun":
            # function_label == 'noun' and first letter capitalized (uppercase), flags == 0
            if level:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = 'noun' AND word ~ '^[A-Z]' AND flags = 0 AND level = %s ORDER BY random() LIMIT %s",
                    (level, count),
                )
            else:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = 'noun' AND word ~ '^[A-Z]' AND flags = 0 ORDER BY random() LIMIT %s",
                    (count,),
                )
        elif label == "noun":
            # function_label == 'noun' and first letter lowercase, starts with a letter, flags == 0
            if level:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = 'noun' AND word ~ '^[a-z]' AND flags = 0 AND level = %s ORDER BY random() LIMIT %s",
                    (level, count),
                )
            else:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = 'noun' AND word ~ '^[a-z]' AND flags = 0 ORDER BY random() LIMIT %s",
                    (count,),
                )
        elif label in ["verb", "adjective", "adverb"]:
            # Exclude words that do not start with a letter, flags == 0
            if level:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = %s AND word ~ '^[a-zA-Z]' AND flags = 0 AND level = %s ORDER BY random() LIMIT %s",
                    (label, level, count),
                )
            else:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = %s AND word ~ '^[a-zA-Z]' AND flags = 0 ORDER BY random() LIMIT %s",
                    (label, count),
                )
        else:
            if level:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = %s AND flags = 0 AND level = %s ORDER BY random() LIMIT %s",
                    (label, level, count),
                )
            else:
                rows = db.execute_fetchall(
                    "SELECT word FROM words WHERE functional_label = %s AND flags = 0 ORDER BY random() LIMIT %s",
                    (label, count),
                )

        words = [r["word"] for r in rows]
        return jsonify(success=True, words=words)
    except Exception as e:
        logger.error(f"[get_words ERROR] {e}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/answers", methods=["POST"])
def add_answer():
    """Add an answer to a question."""
    question_id = request.form.get("question_id")
    word = request.form.get("word", "")
    is_correct = int(request.form.get("is_correct", 0))

    if not question_id or not word:
        return jsonify(success=False, error="Missing question_id or word.")

    try:
        # Look up the word UUID from the dictionary
        if POSTGRES_CONN:
            with PostgresDictionary() as dict_db:
                word_uuids = dict_db.get_uuids(word)
        else:
            with SQLiteDictionary(DICT_PATH) as dict_db:
                word_uuids = dict_db.get_uuids(word)

        if not word_uuids:
            return jsonify(
                success=False, error=f"Word '{word}' not found in dictionary."
            )

        # Use the first UUID if multiple entries exist for the same word
        word_uuid = word_uuids[0]

        # Insert answer with word UUID
        with PostgresTestDatabase() as testdb:
            try:
                testdb.create_answer(int(question_id), word_uuid, bool(is_correct))
            except Exception as e:
                # Check for unique constraint violation (duplicate answer)
                if "duplicate key value violates unique constraint" in str(e):
                    return jsonify(success=True)
                raise

        return jsonify(success=True)
    except Exception as e:
        logger.error(f"[add_answer ERROR] {e}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/data")
def get_data():
    """Get all test data including questions and answers."""
    try:
        # Use PostgreSQL if available, otherwise fallback to SQLite
        if POSTGRES_CONN:
            dict_db_class = PostgresDictionary
        else:
            dict_db_class = SQLiteDictionary

        with dict_db_class() as dict_db:
            with PostgresTestDatabase() as testdb:
                tests = testdb.get_all_tests()
                result = []

                for test in tests:
                    questions = testdb.get_questions_for_test(test.id)
                    questions_data = []

                    for question in questions:
                        answers = testdb.get_answers_for_question(question.id)
                        # Look up word text from UUIDs
                        answers_data = []
                        for a in answers:
                            word_obj = dict_db.get_word_by_uuid(a.body_uuid)
                            word_text = (
                                word_obj.word if word_obj else f"[UUID: {a.body_uuid}]"
                            )
                            answers_data.append(
                                {
                                    "id": a.id,
                                    "body": word_text,
                                    "is_correct": a.is_correct,
                                    "weight": a.weight,
                                }
                            )

                        questions_data.append(
                            {
                                "id": question.id,
                                "prompt": question.prompt,
                                "explanation": question.explanation,
                                "answers": answers_data,
                            }
                        )

                    result.append(
                        {
                            "id": test.id,
                            "name": test.name,
                            "version": test.version,
                            "created_at": test.created_at.isoformat(),
                            "questions": questions_data,
                        }
                    )

        return jsonify(success=True, tests=result)
    except Exception as e:
        import traceback

        error_details = traceback.format_exc()
        logger.error(f"[get_data ERROR] {error_details}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/questions/<int:question_id>", methods=["DELETE"])
def delete_question(question_id):
    """Delete a question."""
    try:
        with PostgresTestDatabase() as testdb:
            success = testdb.delete_question(question_id)
        return jsonify(success=success)
    except Exception as e:
        logger.error(f"[delete_question ERROR] {e}")
        return jsonify(success=False, error=str(e))


@test_routes.route("/api/answers/<int:answer_id>", methods=["DELETE"])
def delete_answer(answer_id):
    """Delete an answer."""
    try:
        with PostgresTestDatabase() as testdb:
            success = testdb.delete_answer(answer_id)
        return jsonify(success=success)
    except Exception as e:
        logger.error(f"[delete_answer ERROR] {e}")
        return jsonify(success=False, error=str(e))
