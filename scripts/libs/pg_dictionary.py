import os
import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from psycopg2 import sql
from dataclasses import dataclass
from pathlib import Path
import uuid as uuid_lib
from typing import Literal, Optional, Iterable, List, Dict
import logging
import warnings
import threading

# PostgreSQL schema matching SQLite schema
POSTGRES_SCHEMA = [
    # words: uuid is the PRIMARY KEY; index on word for faster lookups
    """CREATE TABLE IF NOT EXISTS words (
        word TEXT NOT NULL,
        level TEXT,
        functional_label TEXT,
        uuid TEXT PRIMARY KEY,
        flags INTEGER DEFAULT 0
    )""",
    """CREATE INDEX IF NOT EXISTS idx_words_word ON words(word)""",
    # shortdef: unique per (uuid, def), cascade delete on words.uuid
    """CREATE TABLE IF NOT EXISTS shortdef (
        uuid TEXT,
        definition TEXT,
        id SERIAL PRIMARY KEY,
        FOREIGN KEY (uuid) REFERENCES words(uuid) ON DELETE CASCADE,
        UNIQUE(uuid, definition)
    )""",
    """CREATE INDEX IF NOT EXISTS idx_shortdef_uuid ON shortdef(uuid)""",
    """CREATE TABLE IF NOT EXISTS stories (
        uuid TEXT,
        title TEXT,
        style TEXT,
        grouping TEXT,
        difficulty TEXT,
        PRIMARY KEY(uuid)
    )""",
    """CREATE INDEX IF NOT EXISTS idx_stories_grouping ON stories(grouping)""",
    """CREATE INDEX IF NOT EXISTS idx_stories_difficulty ON stories(difficulty)""",
    """CREATE INDEX IF NOT EXISTS idx_stories_uuid ON stories(uuid)""",
    """CREATE TABLE IF NOT EXISTS story_paragraphs(
        story_uuid TEXT,
        paragraph_index INTEGER,
        paragraph_title TEXT,
        content TEXT,
        PRIMARY KEY(story_uuid, paragraph_index),
        FOREIGN KEY(story_uuid) REFERENCES stories(uuid) ON DELETE CASCADE
    )""",
    """CREATE INDEX IF NOT EXISTS idx_story_paragraphs_uuid ON story_paragraphs(story_uuid)""",
    """CREATE TABLE IF NOT EXISTS story_words(
        story_uuid TEXT,
        word_uuid TEXT,
        paragraph_index INTEGER,
        FOREIGN KEY(story_uuid) REFERENCES stories(uuid) ON DELETE CASCADE,
        FOREIGN KEY(word_uuid) REFERENCES words(uuid) ON DELETE CASCADE
        )""",
    """CREATE INDEX IF NOT EXISTS idx_story_words_uuid ON story_words(story_uuid)""",
    """CREATE INDEX IF NOT EXISTS idx_story_words_word_uuid ON story_words(word_uuid)""",
    # moderation_results: stores automated image moderation results
    """CREATE TABLE IF NOT EXISTS moderation_results (
        word_uuid TEXT NOT NULL,
        sid INTEGER NOT NULL,
        variant INTEGER NOT NULL,
        represents_word_def BOOLEAN,
        has_multiple_objects BOOLEAN,
        is_offensive BOOLEAN,
        looks_like_aircraft_carrier BOOLEAN,
        looks_like_british_flag BOOLEAN,
        shows_city_street BOOLEAN,
        image_score INTEGER GENERATED ALWAYS AS (
            CASE WHEN represents_word_def = false THEN 3 ELSE 0 END +
            CASE WHEN has_multiple_objects = true THEN 3 ELSE 0 END +
            CASE WHEN is_offensive = true THEN 5 ELSE 0 END +
            CASE WHEN looks_like_aircraft_carrier = true THEN 10 ELSE 0 END +
            CASE WHEN looks_like_british_flag = true THEN 10 ELSE 0 END +
            CASE WHEN shows_city_street = true THEN 10 ELSE 0 END
        ) STORED,
        analyzed_at TIMESTAMP DEFAULT NOW(),
        PRIMARY KEY (word_uuid, sid, variant),
        FOREIGN KEY (word_uuid) REFERENCES words(uuid) ON DELETE CASCADE
    )""",
    """CREATE INDEX IF NOT EXISTS idx_moderation_analyzed ON moderation_results(analyzed_at DESC)""",
    """CREATE TABLE IF NOT EXISTS dict_tts_asr_scores (
        id                      bigserial PRIMARY KEY,

        -- identifies the dictionary entry / word being read
        uuid                    text        NOT NULL,
        sid                     int4        NOT NULL,

        -- raw inputs/outputs
        reference_text          text        NOT NULL, -- original expected dictionary entry
        asr_text                text        NOT NULL, -- raw ASR output

        -- normalized forms used for scoring (optional but useful for audit)
        normalized_reference    text,
        normalized_asr          text,

        -- word-level metrics
        num_reference_words     integer     NOT NULL,
        word_substitutions      integer     NOT NULL,
        word_insertions         integer     NOT NULL,
        word_deletions          integer     NOT NULL,
        wer                     numeric(6,4) NOT NULL, -- e.g. 0.0000–9.9999 (WER = (S+D+I)/N)

        -- character-level metrics
        num_reference_chars     integer     NOT NULL,
        char_substitutions      integer     NOT NULL,
        char_insertions         integer     NOT NULL,
        char_deletions          integer     NOT NULL,
        cer                     numeric(6,4) NOT NULL, -- CER = (Sc+Dc+Ic)/Nc

        -- additional signals
        filler_present          boolean     NOT NULL,  -- true if any unexpected insertion/filler
        asr_mean_confidence     numeric(6,4),          -- if your ASR exposes word confidences

        -- workflow / review metadata
        review_required         boolean     NOT NULL DEFAULT true,
        analyzed_at             timestamptz NOT NULL DEFAULT now(),

        -- free-form extra info (alignment details, per-word data, etc.)
        extra                   jsonb
    )""",
    # convenience indexes for lookup
    """CREATE INDEX IF NOT EXISTS idx_dict_tts_asr_scores_uuid_sid
        ON dict_tts_asr_scores (uuid, sid)""",
    """CREATE INDEX IF NOT EXISTS idx_dict_tts_asr_scores_review_required
        ON dict_tts_asr_scores (review_required)""",
    """CREATE TABLE IF NOT EXISTS story_paragraph_scores (
        id                      bigserial PRIMARY KEY,

        -- identifies which story/entry and which paragraph
        uuid                    text        NOT NULL,
        paragraph_id            integer     NOT NULL,

        -- raw texts
        reference_text          text        NOT NULL,  -- expected paragraph text
        asr_text                text        NOT NULL,  -- original ASR output (required)

        -- normalized forms (optional but useful for audit/debug)
        normalized_reference    text,
        normalized_asr          text,

        -- word-level metrics
        num_reference_words     integer     NOT NULL,
        num_asr_words           integer     NOT NULL,
        word_substitutions      integer     NOT NULL,
        word_insertions         integer     NOT NULL,
        word_deletions          integer     NOT NULL,
        wer                     numeric(6,4) NOT NULL, -- (S + D + I) / N_ref

        -- character-level metrics
        num_reference_chars     integer     NOT NULL,
        num_asr_chars           integer     NOT NULL,
        char_substitutions      integer     NOT NULL,
        char_insertions         integer     NOT NULL,
        char_deletions          integer     NOT NULL,
        cer                     numeric(6,4) NOT NULL, -- char-level error rate

        -- semantic / ML-based metrics (optional but very useful)
        embedding_similarity    numeric(6,4),          -- cosine similarity [0,1]
        bertscore_f1            numeric(6,4),          -- if you compute BERTScore

        -- ASR confidence aggregates (if available)
        asr_mean_confidence     numeric(6,4),
        asr_min_confidence      numeric(6,4),

        -- review metadata
        review_required         boolean     NOT NULL DEFAULT true,
        analyzed_at             timestamptz NOT NULL DEFAULT now(),

        -- free-form JSON for anything else (model versions, detailed diff, etc.)
        extra                   jsonb
    )""",
    """CREATE INDEX IF NOT EXISTS idx_story_paragraph_scores_uuid_paragraph
        ON story_paragraph_scores (uuid, paragraph_id)""",
    """CREATE INDEX IF NOT EXISTS idx_story_paragraph_scores_review_required
        ON story_paragraph_scores (review_required)""",
    # -- Timing / alignment table (word-level timestamps and ops)
    """CREATE TABLE IF NOT EXISTS story_word_timing (
        id                          bigserial PRIMARY KEY,

        -- link back to the scored paragraph
        story_paragraph_score_id    bigint      NOT NULL
            REFERENCES story_paragraph_scores(id)
            ON DELETE CASCADE,

        -- positions in reference and ASR sequences (0- or 1-based; your choice)
        ref_word_index              integer,           -- index in reference text
        asr_word_index              integer,           -- index in ASR text

        -- actual token texts (useful for debugging/highlighting)
        ref_word                    text,              -- reference token (may be NULL on insertion)
        asr_word                    text,              -- ASR token (may be NULL on deletion)

        -- alignment operation type
        op_type                     text        NOT NULL
            CHECK (op_type IN ('match', 'substitution', 'insertion', 'deletion')),

        -- timing information from ASR (relative to start of audio)
        start_time_sec              numeric(10,4),     -- NULL for deleted ref words
        end_time_sec                numeric(10,4),
        asr_confidence              numeric(6,4),      -- per-word confidence if available

        created_at                  timestamptz NOT NULL DEFAULT now()
    )""",
    """CREATE INDEX IF NOT EXISTS idx_story_word_timing_score_id
        ON story_word_timing (story_paragraph_score_id)""",
    """CREATE INDEX IF NOT EXISTS idx_story_word_timing_op_type
        ON story_word_timing (op_type)""",
]

# Reuse dataclasses from sqlite_dictionary
from libs.sqlite_dictionary import Flags, Word, ShortDef, Asset, Story, StoryParagraph

# Module-level schema initialization flag (thread-safe)
_schema_initialized = False
_schema_lock = threading.Lock()


def _ensure_schema_once(connection_string: str, logger):
    """Ensure schema exists once per database (process-safe using advisory locks)."""
    global _schema_initialized
    if _schema_initialized:
        return

    with _schema_lock:
        if _schema_initialized:
            return

        logger.debug("[_ensure_schema_once] Initializing database schema...")

        # Use PostgreSQL advisory lock to ensure only one process initializes schema
        # across all pods/processes
        conn = psycopg2.connect(connection_string)
        try:
            with conn.cursor() as cursor:
                # Acquire advisory lock (lock ID: 999999 for schema init)
                cursor.execute("SELECT pg_advisory_lock(999999)")

                try:
                    # Double-check initialization flag after acquiring lock
                    if _schema_initialized:
                        return

                    for stmt in POSTGRES_SCHEMA:
                        cursor.execute(stmt)
                    # Add new columns to existing tables if needed
                    cursor.execute(
                        "ALTER TABLE moderation_results ADD COLUMN IF NOT EXISTS looks_like_aircraft_carrier BOOLEAN"
                    )
                    cursor.execute(
                        "ALTER TABLE moderation_results ADD COLUMN IF NOT EXISTS looks_like_british_flag BOOLEAN"
                    )
                    cursor.execute(
                        "ALTER TABLE moderation_results ADD COLUMN IF NOT EXISTS shows_city_street BOOLEAN"
                    )

                    # Handle image_score column - check if it exists and what type it is
                    cursor.execute(
                        """
                        SELECT column_name, data_type, is_generated, generation_expression 
                        FROM information_schema.columns 
                        WHERE table_name = 'moderation_results' AND column_name = 'image_score'
                    """
                    )
                    result = cursor.fetchone()

                    if result:
                        column_name, data_type, is_generated, generation_expression = (
                            result
                        )
                        if is_generated == "ALWAYS":
                            logger.debug(
                                "[_ensure_schema_once] image_score is already a generated column"
                            )
                        else:
                            logger.info(
                                "[_ensure_schema_once] Converting image_score to generated column"
                            )
                            try:
                                cursor.execute(
                                    """
                                    ALTER TABLE moderation_results 
                                    ALTER COLUMN image_score SET GENERATED ALWAYS AS (
                                        CASE WHEN represents_word_def = false THEN 3 ELSE 0 END +
                                        CASE WHEN has_multiple_objects = true THEN 3 ELSE 0 END +
                                        CASE WHEN is_offensive = true THEN 5 ELSE 0 END +
                                        CASE WHEN looks_like_aircraft_carrier = true THEN 10 ELSE 0 END +
                                        CASE WHEN looks_like_british_flag = true THEN 10 ELSE 0 END +
                                        CASE WHEN shows_city_street = true THEN 10 ELSE 0 END
                                    ) STORED
                                """
                                )
                            except Exception as e:
                                logger.warning(
                                    f"[_ensure_schema_once] Direct ALTER failed: {e}, recreating column"
                                )
                                conn.commit()

                                temp_conn = psycopg2.connect(connection_string)
                                try:
                                    with temp_conn.cursor() as temp_cursor:
                                        temp_cursor.execute(
                                            "ALTER TABLE moderation_results DROP COLUMN IF EXISTS image_score"
                                        )
                                        temp_cursor.execute(
                                            """
                                            ALTER TABLE moderation_results 
                                            ADD COLUMN image_score INTEGER GENERATED ALWAYS AS (
                                                CASE WHEN represents_word_def = false THEN 3 ELSE 0 END +
                                                CASE WHEN has_multiple_objects = true THEN 3 ELSE 0 END +
                                                CASE WHEN is_offensive = true THEN 5 ELSE 0 END +
                                                CASE WHEN looks_like_aircraft_carrier = true THEN 10 ELSE 0 END +
                                                CASE WHEN looks_like_british_flag = true THEN 10 ELSE 0 END +
                                                CASE WHEN shows_city_street = true THEN 10 ELSE 0 END
                                            ) STORED
                                        """
                                        )
                                        temp_conn.commit()
                                except Exception as e2:
                                    logger.error(
                                        f"[_ensure_schema_once] Failed to recreate image_score: {e2}"
                                    )
                                    temp_conn.rollback()
                                    with temp_conn.cursor() as temp_cursor:
                                        temp_cursor.execute(
                                            "ALTER TABLE moderation_results ADD COLUMN IF NOT EXISTS image_score INTEGER"
                                        )
                                        temp_conn.commit()
                                finally:
                                    temp_conn.close()
                    else:
                        logger.debug(
                            "[_ensure_schema_once] Adding image_score as generated column"
                        )
                        cursor.execute(
                            """
                            ALTER TABLE moderation_results 
                            ADD COLUMN image_score INTEGER GENERATED ALWAYS AS (
                                CASE WHEN represents_word_def = false THEN 3 ELSE 0 END +
                                CASE WHEN has_multiple_objects = true THEN 3 ELSE 0 END +
                                CASE WHEN is_offensive = true THEN 5 ELSE 0 END +
                                CASE WHEN looks_like_aircraft_carrier = true THEN 10 ELSE 0 END +
                                CASE WHEN looks_like_british_flag = true THEN 10 ELSE 0 END +
                                CASE WHEN shows_city_street = true THEN 10 ELSE 0 END
                            ) STORED
                        """
                        )

                    conn.commit()
                    _schema_initialized = True
                    logger.debug("[_ensure_schema_once] Schema initialization complete")

                finally:
                    # Always release the advisory lock
                    cursor.execute("SELECT pg_advisory_unlock(999999)")

        finally:
            conn.close()


class PostgresDictionary:
    """
    PostgreSQL dictionary with ThreadedConnectionPool for concurrent access.
    Each process maintains its own connection pool.
    """

    # Class-level connection pool (one per process)
    _pool: Optional[pool.ThreadedConnectionPool] = None
    _pool_lock = threading.Lock()

    def __init__(
        self,
        connection_string: Optional[str] = None,
        pool_min: Optional[int] = None,
        pool_max: Optional[int] = None,
    ):
        """
        Initialize PostgreSQL connection pool.

        Args:
            connection_string: PostgreSQL connection string. If not provided, uses POSTGRES_CONNECTION env var.
            pool_min: Minimum number of connections in pool. Defaults to POSTGRES_POOL_MIN env var or 2.
            pool_max: Maximum number of connections in pool. Defaults to POSTGRES_POOL_MAX env var or 20.
        """
        self.connection_string = connection_string or os.getenv("POSTGRES_CONNECTION")
        if not self.connection_string:
            raise ValueError(
                "POSTGRES_CONNECTION environment variable not set and no connection string provided"
            )

        self.logger = logging.getLogger(__name__)

        # Get pool size configuration
        self.pool_min = pool_min or int(os.getenv("POSTGRES_POOL_MIN", "2"))
        self.pool_max = pool_max or int(os.getenv("POSTGRES_POOL_MAX", "50"))

        # Initialize connection pool if not already done
        if PostgresDictionary._pool is None:
            with PostgresDictionary._pool_lock:
                if PostgresDictionary._pool is None:
                    self.logger.debug(
                        f"[PostgresDictionary] Creating connection pool (min={self.pool_min}, max={self.pool_max})..."
                    )
                    # Add keepalive settings to prevent connection timeout issues
                    # These settings help detect dead connections earlier
                    connection_params = {
                        "dsn": self.connection_string,
                        "keepalives": 1,
                        "keepalives_idle": 30,  # Start keepalives after 30s idle
                        "keepalives_interval": 10,  # Send keepalive every 10s
                        "keepalives_count": 5,  # Give up after 5 failed keepalives
                        "connect_timeout": 10,  # 10s connection timeout
                    }
                    PostgresDictionary._pool = pool.ThreadedConnectionPool(
                        self.pool_min, self.pool_max, **connection_params
                    )
                    self.logger.debug(
                        f"[PostgresDictionary] Connection pool created with keepalive settings"
                    )

        # Ensure schema exists (runs once per process)
        _ensure_schema_once(self.connection_string, self.logger)
        self.logger.debug(f"[PostgresDictionary] Ready")

    def _get_connection(self):
        """Get a connection from the pool, ensuring it's alive."""
        if PostgresDictionary._pool is None:
            raise RuntimeError("Connection pool not initialized")

        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Try to get connection with timeout/retry on pool exhaustion
                conn = PostgresDictionary._pool.getconn()
            except pool.PoolError as e:
                # Pool exhausted - wait and retry with exponential backoff
                wait_time = (attempt + 1) * 0.5  # 0.5s, 1.0s, 1.5s
                self.logger.warning(
                    f"[_get_connection] Pool exhausted (attempt {attempt + 1}/{max_retries}), "
                    f"waiting {wait_time}s... Error: {e}"
                )
                if attempt < max_retries - 1:
                    import time

                    time.sleep(wait_time)
                    continue
                else:
                    self.logger.error(
                        f"[_get_connection] Pool exhausted after {max_retries} retries. "
                        f"Pool config: min={self.pool_min}, max={self.pool_max}"
                    )
                    raise

            # Test if connection is alive with a simple query
            try:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    cursor.fetchone()
                # Connection is good, return it
                return conn
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                # Connection is dead/stale
                self.logger.warning(
                    f"[_get_connection] Stale connection detected (attempt {attempt + 1}/{max_retries}): {e}"
                )

                # Close the bad connection and remove it from pool
                try:
                    conn.close()
                except Exception:
                    pass

                # If this was our last attempt, re-raise
                if attempt == max_retries - 1:
                    self.logger.error(
                        "[_get_connection] Failed to get valid connection after all retries"
                    )
                    raise

                # Otherwise continue to next attempt
                # Pool will create a new connection on next getconn()

        # Should never reach here
        raise RuntimeError("Failed to get valid connection from pool")

    def _put_connection(self, conn, close_on_error=False):
        """
        Return a connection to the pool.

        Args:
            conn: Connection to return
            close_on_error: If True, close connection instead of returning to pool (for broken connections)
        """
        if PostgresDictionary._pool is None:
            raise RuntimeError("Connection pool not initialized")

        if close_on_error:
            # Close broken connection instead of returning to pool
            try:
                conn.close()
            except Exception:
                pass
        else:
            PostgresDictionary._pool.putconn(conn)

    def begin_immediate(self):
        """Start a transaction - returns a connection to be used for the transaction."""
        conn = self._get_connection()
        conn.autocommit = False
        return conn

    def commit(self, conn):
        """Commit a transaction and return connection to pool."""
        conn.commit()
        self._put_connection(conn)

    def rollback(self, conn):
        """Rollback a transaction and return connection to pool."""
        conn.rollback()
        self._put_connection(conn)

    def execute_fetchall(self, query: str, params=None):
        """Execute a query and return all results."""
        conn = self._get_connection()
        close_on_error = False
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, params or ())
                return cursor.fetchall()
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            self.logger.error(f"[execute_fetchall] Connection error: {e}")
            close_on_error = True
            raise
        finally:
            self._put_connection(conn, close_on_error=close_on_error)

    def execute_fetchone(self, query: str, params=None):
        """Execute a query and return one result."""
        conn = self._get_connection()
        close_on_error = False
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, params or ())
                return cursor.fetchone()
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            self.logger.error(f"[execute_fetchone] Connection error: {e}")
            close_on_error = True
            raise
        finally:
            self._put_connection(conn, close_on_error=close_on_error)

    def execute(self, query: str, params=None):
        """Execute a query without returning results."""
        conn = self._get_connection()
        close_on_error = False
        try:
            with conn.cursor() as cursor:
                cursor.execute(query, params or ())
                conn.commit()
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            self.logger.error(f"[execute] Connection error: {e}")
            conn.rollback()
            close_on_error = True
            raise
        except Exception:
            conn.rollback()
            raise
        finally:
            self._put_connection(conn, close_on_error=close_on_error)

    def add_word(
        self,
        word: str,
        level: str,
        functional_label: Optional[str] = None,
        uuid_: Optional[str] = None,
        flags: int = 0,
    ) -> str:
        """
        Add a word to the dictionary.

        Returns:
            The UUID of the added word.
        """
        # Allow caller to provide uuid (keeps parity with SQLite implementation)
        word_uuid = uuid_ if uuid_ else str(uuid_lib.uuid4())
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO words (word, level, functional_label, uuid, flags) 
                       VALUES (%s, %s, %s, %s, %s)
                       ON CONFLICT (uuid) DO NOTHING""",
                    (word, level, functional_label, word_uuid, flags),
                )
                conn.commit()
        except Exception as e:
            self.logger.warning(f"[add_word] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)
        return word_uuid

    def add_shortdef(self, word_uuid: str, definition: str) -> int:
        """
        Add a short definition for a word.

        Returns:
            The ID of the added definition.
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO shortdef (uuid, definition) 
                       VALUES (%s, %s)
                       ON CONFLICT (uuid, definition) DO NOTHING
                       RETURNING id""",
                    (word_uuid, definition),
                )
                result = cursor.fetchone()
                conn.commit()

                if result:
                    return result[0]
                else:
                    # If it was a duplicate, fetch the existing ID
                    cursor.execute(
                        "SELECT id FROM shortdef WHERE uuid = %s AND definition = %s",
                        (word_uuid, definition),
                    )
                    result = cursor.fetchone()
                    return result[0] if result else -1
        except Exception as e:
            self.logger.warning(f"[add_shortdef] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def add_external_asset(
        self, word_uuid: str, assetgroup: str, sid: int, package: str, filename: str
    ):
        """
        DEPRECATED: Add an external asset record.

        This method is deprecated. Assets are now stored in the filesystem with predictable
        naming conventions and discovered via filesystem scanning during packaging.
        The external_assets table is maintained only for backwards compatibility with
        legacy database stats/query views.

        Do not use this method for new code. Assets should be written directly to the
        filesystem using naming conventions: word_{uuid}_0.ext, shortdef_{uuid}_{id}.ext, etc.
        """
        warnings.warn(
            "add_external_asset() is deprecated. Assets are now stored in filesystem "
            "with predictable naming (word_{uuid}_0.ext, shortdef_{uuid}_{id}.ext, etc.). "
            "The external_assets table is read-only for legacy views.",
            DeprecationWarning,
            stacklevel=2,
        )
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO external_assets (uuid, assetgroup, sid, package, filename)
                       VALUES (%s, %s, %s, %s, %s)
                       ON CONFLICT (uuid, assetgroup, sid) 
                       DO UPDATE SET package = EXCLUDED.package, filename = EXCLUDED.filename""",
                    (word_uuid, assetgroup, sid, package, filename),
                )
                conn.commit()
        except Exception as e:
            self.logger.warning(f"[add_external_asset] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def get_word_by_uuid(self, word_uuid: str) -> Optional[Word]:
        """Get a word by its UUID."""
        row = self.execute_fetchone("SELECT * FROM words WHERE uuid = %s", (word_uuid,))
        return Word.from_row(row) if row else None

    def get_word_by_text(self, word: str) -> Optional[Word]:
        """Get a word by its text."""
        row = self.execute_fetchone("SELECT * FROM words WHERE word = %s", (word,))
        return Word.from_row(row) if row else None

    def get_uuids(self, word: str) -> List[str]:
        """Return a list of UUIDs matching the given word text."""
        try:
            rows = self.execute_fetchall(
                "SELECT uuid FROM words WHERE word = %s", (word,)
            )
            return [r["uuid"] for r in rows]
        except Exception as e:
            self.logger.warning(f"[get_uuids] Exception: {e}")
            return []

    def get_shortdefs(self, word_uuid: str) -> List[ShortDef]:
        """Get all short definitions for a word."""
        rows = self.execute_fetchall(
            "SELECT * FROM shortdef WHERE uuid = %s ORDER BY id", (word_uuid,)
        )
        return [ShortDef.from_row(row) for row in rows]

    def get_external_assets(
        self, word_uuid: str, assetgroup: Optional[str] = None
    ) -> List[Asset]:
        """Get external assets for a word."""
        if assetgroup:
            rows = self.execute_fetchall(
                "SELECT * FROM external_assets WHERE uuid = %s AND assetgroup = %s ORDER BY sid",
                (word_uuid, assetgroup),
            )
        else:
            rows = self.execute_fetchall(
                "SELECT * FROM external_assets WHERE uuid = %s ORDER BY assetgroup, sid",
                (word_uuid,),
            )
        return [Asset.from_row(row) for row in rows]

    def get_all_words(self, limit: Optional[int] = None) -> List[Word]:
        """Get all words in the dictionary."""
        query = "SELECT * FROM words ORDER BY word"
        if limit:
            query += f" LIMIT {limit}"
        rows = self.execute_fetchall(query)
        return [Word.from_row(row) for row in rows]

    def get_word_count(self) -> int:
        """Get the total number of words."""
        row = self.execute_fetchone("SELECT COUNT(*) as count FROM words")
        return row["count"] if row else 0

    def get_shortdef_count(self) -> int:
        """Get the total number of short definitions."""
        row = self.execute_fetchone("SELECT COUNT(*) as count FROM shortdef")
        return row["count"] if row else 0

    def get_asset_count(self) -> int:
        """Get the total number of external assets."""
        row = self.execute_fetchone("SELECT COUNT(*) as count FROM external_assets")
        return row["count"] if row else 0

    def get_asset_count_by_group(self) -> dict:
        """Get asset counts grouped by assetgroup."""
        rows = self.execute_fetchall(
            """SELECT assetgroup, COUNT(*) as count 
               FROM external_assets 
               GROUP BY assetgroup"""
        )
        return {row["assetgroup"]: row["count"] for row in rows}

    def get_asset_count_by_package(self) -> dict:
        """Get asset counts grouped by package id."""
        rows = self.execute_fetchall(
            "SELECT package, COUNT(*) as count FROM external_assets GROUP BY package"
        )
        return {row["package"]: row["count"] for row in rows}

    def get_words_with_definitions(self, limit: Optional[int] = None) -> List[tuple]:
        """Get words with their definitions."""
        query = """
            SELECT w.uuid, w.word, w.functional_label, w.flags, 
                   array_agg(s.definition ORDER BY s.id) as definitions
            FROM words w
            LEFT JOIN shortdef s ON w.uuid = s.uuid
            GROUP BY w.uuid, w.word, w.functional_label, w.flags
            ORDER BY w.word
        """
        if limit:
            query += f" LIMIT {limit}"

        rows = self.execute_fetchall(query)
        result = []
        for row in rows:
            word = Word(
                word=row["word"],
                functional_label=row["functional_label"],
                uuid=row["uuid"],
                flags=row["flags"] or 0,
            )
            definitions = row["definitions"] or []
            result.append((word, definitions))
        return result

    def get_all_definitions_with_words(
        self,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        starting_letter: Optional[str] = None,
        level: Optional[str] = None,
        function_label: Optional[str] = None,
        min_score: Optional[int] = None,
    ) -> List[dict]:
        """
        Get all definitions with their word data in a single optimized query.

        This eliminates the N+1 query problem when iterating through all words
        and their definitions (e.g., in the moderator page or asset generation).

        Args:
            limit: Maximum number of rows to return
            offset: Number of rows to skip
            starting_letter: Filter by starting letter (a-z) or '-' for non-alphabetic
            level: Filter by CEFR level (e.g., 'a1', 'a2', 'b1', 'b2', 'c1', 'c2')
            function_label: Filter by function label (e.g., noun, verb, adjective, adverb)
            min_score: Minimum moderation score (filters for definitions with images scoring >= this value)

        Returns:
            List of dicts with keys: uuid, word, functional_label, flags, level, def_id, definition
        """
        if min_score is not None:
            # Join with moderation_results to filter by score
            query = """
                SELECT DISTINCT
                    w.uuid, w.word, w.functional_label, w.flags, w.level,
                    s.id as def_id, s.definition
                FROM words w
                INNER JOIN shortdef s ON w.uuid = s.uuid
                INNER JOIN moderation_results m ON w.uuid = m.word_uuid AND s.id = m.sid
            """
        else:
            query = """
                SELECT 
                    w.uuid, w.word, w.functional_label, w.flags, w.level,
                    s.id as def_id, s.definition
                FROM words w
                INNER JOIN shortdef s ON w.uuid = s.uuid
            """
        params = []
        conditions = []
        if starting_letter:
            if starting_letter == "-":
                conditions.append("LOWER(SUBSTRING(w.word, 1, 1)) !~ '^[a-z]$'")
            else:
                conditions.append("LOWER(SUBSTRING(w.word, 1, 1)) = %s")
                params.append(starting_letter.lower())
        if level:
            conditions.append("w.level = %s")
            params.append(level.lower())
        if function_label:
            conditions.append("w.functional_label = %s")
            params.append(function_label)
        if min_score is not None:
            conditions.append("m.image_score >= %s")
            params.append(min_score)
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += " ORDER BY w.word, s.id"
        if limit:
            query += f" LIMIT {limit}"
        if offset:
            query += f" OFFSET {offset}"
        return self.execute_fetchall(query, tuple(params) if params else None)

    def count_definitions_with_words(
        self,
        starting_letter: Optional[str] = None,
        level: Optional[str] = None,
        function_label: Optional[str] = None,
        min_score: Optional[int] = None,
    ) -> int:
        """
        Count definitions with their word data matching the given filters.

        Args:
            starting_letter: Filter by starting letter (a-z) or '-' for non-alphabetic
            level: Filter by CEFR level (e.g., 'a1', 'a2', 'b1', 'b2', 'c1', 'c2')
            function_label: Filter by function label (e.g., noun, verb, adjective, adverb)
            min_score: Minimum moderation score (filters for definitions with images scoring >= this value)

        Returns:
            Count of matching definitions
        """
        if min_score is not None:
            # Join with moderation_results to filter by score
            query = """
                SELECT COUNT(DISTINCT s.id) as count
                FROM words w
                INNER JOIN shortdef s ON w.uuid = s.uuid
                INNER JOIN moderation_results m ON w.uuid = m.word_uuid AND s.id = m.sid
            """
        else:
            query = """
                SELECT COUNT(*) as count
                FROM words w
                INNER JOIN shortdef s ON w.uuid = s.uuid
            """
        params = []
        conditions = []
        if starting_letter:
            if starting_letter == "-":
                conditions.append("LOWER(SUBSTRING(w.word, 1, 1)) !~ '^[a-z]$'")
            else:
                conditions.append("LOWER(SUBSTRING(w.word, 1, 1)) = %s")
                params.append(starting_letter.lower())
        if level:
            conditions.append("w.level = %s")
            params.append(level.lower())
        if function_label:
            conditions.append("w.functional_label = %s")
            params.append(function_label)
        if min_score is not None:
            conditions.append("m.image_score >= %s")
            params.append(min_score)
        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        row = self.execute_fetchone(query, tuple(params) if params else None)
        return row["count"] if row else 0

    def get_words_needing_assets(
        self, assetgroup: str, limit: Optional[int] = None
    ) -> List[str]:
        """Get UUIDs of words that don't have a specific asset type."""
        query = """
            SELECT DISTINCT w.uuid
            FROM words w
            LEFT JOIN external_assets e 
                ON w.uuid = e.uuid AND e.assetgroup = %s
            WHERE e.uuid IS NULL
            ORDER BY w.uuid
        """
        if limit:
            query += f" LIMIT {limit}"

        rows = self.execute_fetchall(query, (assetgroup,))
        return [row["uuid"] for row in rows]

    def get_definitions_needing_assets(
        self, assetgroup: str, limit: Optional[int] = None
    ) -> List[tuple]:
        """Get (uuid, definition_id) pairs that don't have a specific asset type."""
        query = """
            SELECT DISTINCT s.uuid, s.id
            FROM shortdef s
            LEFT JOIN external_assets e 
                ON s.uuid = e.uuid AND e.assetgroup = %s AND e.sid = s.id
            WHERE e.uuid IS NULL
            ORDER BY s.uuid, s.id
        """
        if limit:
            query += f" LIMIT {limit}"

        rows = self.execute_fetchall(query, (assetgroup,))
        return [(row["uuid"], row["id"]) for row in rows]

    def batch_add_words(self, words: List[tuple]) -> int:
        """
        Add multiple words in a single transaction.

        Args:
            words: List of (word, functional_label, uuid, flags) tuples

        Returns:
            Number of words added
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.executemany(
                    """INSERT INTO words (word, functional_label, uuid, flags)
                       VALUES (%s, %s, %s, %s)
                       ON CONFLICT (uuid) DO NOTHING""",
                    words,
                )
                count = cursor.rowcount
                conn.commit()
                return count
        except Exception as e:
            self.logger.error(f"[batch_add_words] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def batch_add_shortdefs(self, definitions: List[tuple]) -> int:
        """
        Add multiple short definitions in a single transaction.

        Args:
            definitions: List of (uuid, definition) tuples

        Returns:
            Number of definitions added
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.executemany(
                    """INSERT INTO shortdef (uuid, definition)
                       VALUES (%s, %s)
                       ON CONFLICT (uuid, definition) DO NOTHING""",
                    definitions,
                )
                count = cursor.rowcount
                conn.commit()
                return count
        except Exception as e:
            self.logger.error(f"[batch_add_shortdefs] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    # Story-related methods
    def add_story(
        self, story_uuid: str, title: str, style: str, grouping: str, difficulty: str
    ):
        """Add a story to the database."""
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO stories (uuid, title, style, grouping, difficulty)
                       VALUES (%s, %s, %s, %s, %s)
                       ON CONFLICT (uuid) DO UPDATE SET 
                           title = EXCLUDED.title,
                           style = EXCLUDED.style,
                           grouping = EXCLUDED.grouping,
                           difficulty = EXCLUDED.difficulty""",
                    (story_uuid, title, style, grouping, difficulty),
                )
                conn.commit()
        finally:
            self._put_connection(conn)

    def add_story_paragraph(
        self, story_uuid: str, paragraph_index: int, paragraph_title: str, content: str
    ):
        """Add a paragraph to a story."""
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO story_paragraphs 
                       (story_uuid, paragraph_index, paragraph_title, content)
                       VALUES (%s, %s, %s, %s)
                       ON CONFLICT (story_uuid, paragraph_index) DO UPDATE SET 
                           paragraph_title = EXCLUDED.paragraph_title,
                           content = EXCLUDED.content""",
                    (story_uuid, paragraph_index, paragraph_title, content),
                )
                conn.commit()
        finally:
            self._put_connection(conn)

    def get_story(self, story_uuid: str) -> Optional[Story]:
        """Get a story by its UUID."""
        row = self.execute_fetchone(
            "SELECT * FROM stories WHERE uuid = %s", (story_uuid,)
        )
        return Story.from_row(row) if row else None

    def get_story_paragraphs(self, story_uuid: str) -> List[StoryParagraph]:
        """Get all paragraphs for a story."""
        rows = self.execute_fetchall(
            """SELECT * FROM story_paragraphs 
               WHERE story_uuid = %s 
               ORDER BY paragraph_index""",
            (story_uuid,),
        )
        return [StoryParagraph.from_row(row) for row in rows]

    def get_all_stories(self) -> List[Story]:
        """Get all stories."""
        rows = self.execute_fetchall("SELECT * FROM stories ORDER BY title")
        return [Story.from_row(row) for row in rows]

    def add_story_word(self, story_uuid: str, word_uuid: str, paragraph_index: int):
        """Add a word reference to a story."""
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO story_words (story_uuid, word_uuid, paragraph_index)
                       VALUES (%s, %s, %s)
                       ON CONFLICT DO NOTHING""",
                    (story_uuid, word_uuid, paragraph_index),
                )
                conn.commit()
        finally:
            self._put_connection(conn)

    def batch_add_story_words(self, story_words: List[tuple]) -> int:
        """
        Add multiple story word references in a single transaction.

        Args:
            story_words: List of (story_uuid, word_uuid, paragraph_index) tuples

        Returns:
            Number of story words added
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.executemany(
                    """INSERT INTO story_words (story_uuid, word_uuid, paragraph_index)
                       VALUES (%s, %s, %s)
                       ON CONFLICT DO NOTHING""",
                    story_words,
                )
                count = cursor.rowcount
                conn.commit()
                return count
        except Exception as e:
            self.logger.error(f"[batch_add_story_words] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def get_story_words(self, story_uuid: str) -> List[dict]:
        """Get all word UUIDs and paragraph indices for a story."""
        rows = self.execute_fetchall(
            """SELECT word_uuid, paragraph_index 
               FROM story_words 
               WHERE story_uuid = %s 
               ORDER BY paragraph_index, word_uuid""",
            (story_uuid,),
        )
        return [
            {"word_uuid": row["word_uuid"], "paragraph_index": row["paragraph_index"]}
            for row in rows
        ]

    def delete_story_words(self, story_uuid: str) -> int:
        """Delete all word references for a story."""
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM story_words WHERE story_uuid = %s", (story_uuid,)
                )
                count = cursor.rowcount
                conn.commit()
                return count
        finally:
            self._put_connection(conn)

    def delete_story(self, story_uuid: str) -> bool:
        """
        Delete a story and all associated data (paragraphs and word references).
        Returns True if story was deleted, False if it didn't exist.
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Check if story exists
                cursor.execute(
                    "SELECT COUNT(*) as count FROM stories WHERE uuid = %s",
                    (story_uuid,),
                )
                result = cursor.fetchone()
                if not result or result[0] == 0:
                    return False

                # Delete story (CASCADE will handle paragraphs and word references)
                cursor.execute("DELETE FROM stories WHERE uuid = %s", (story_uuid,))
                conn.commit()
                return True
        finally:
            self._put_connection(conn)

    def upsert_moderation_result(
        self,
        word_uuid: str,
        sid: int,
        variant: int,
        represents: Optional[bool] = None,
        multiple: Optional[bool] = None,
        offensive: Optional[bool] = None,
        aircraft_carrier: Optional[bool] = None,
        british_flag: Optional[bool] = None,
        city_street: Optional[bool] = None,
    ):
        """
        Insert or update moderation result for an image.
        Uses COALESCE to preserve existing non-null values when updating.

        Args:
            word_uuid: Word UUID
            sid: Short definition ID
            variant: Image variant (0, 1, etc.)
            represents: Does image represent the word/definition?
            multiple: Does image have multiple objects?
            offensive: Is image offensive?
            aircraft_carrier: Does this look like an aircraft carrier?
            british_flag: Does this look like a British flag?
            city_street: Does this show a city street?
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO moderation_results 
                       (word_uuid, sid, variant, represents_word_def, has_multiple_objects, is_offensive, looks_like_aircraft_carrier, looks_like_british_flag, shows_city_street, analyzed_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                       ON CONFLICT (word_uuid, sid, variant) 
                       DO UPDATE SET 
                           represents_word_def = COALESCE(%s, moderation_results.represents_word_def),
                           has_multiple_objects = COALESCE(%s, moderation_results.has_multiple_objects),
                           is_offensive = COALESCE(%s, moderation_results.is_offensive),
                           looks_like_aircraft_carrier = COALESCE(%s, moderation_results.looks_like_aircraft_carrier),
                           looks_like_british_flag = COALESCE(%s, moderation_results.looks_like_british_flag),
                           shows_city_street = COALESCE(%s, moderation_results.shows_city_street),
                           analyzed_at = NOW()""",
                    (
                        word_uuid,
                        sid,
                        variant,
                        represents,
                        multiple,
                        offensive,
                        aircraft_carrier,
                        british_flag,
                        city_street,
                        represents,
                        multiple,
                        offensive,
                        aircraft_carrier,
                        british_flag,
                        city_street,
                    ),
                )
                conn.commit()
        except Exception as e:
            self.logger.error(f"[upsert_moderation_result] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def delete_moderation_result(self, word_uuid: str, sid: int, variant: int):
        """
        Delete a moderation result for an image.

        Args:
            word_uuid: Word UUID
            sid: Short definition ID
            variant: Image variant (0, 1, etc.)
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """DELETE FROM moderation_results 
                       WHERE word_uuid = %s AND sid = %s AND variant = %s""",
                    (word_uuid, sid, variant),
                )
                conn.commit()
                self.logger.debug(
                    f"[delete_moderation_result] Deleted moderation result for {word_uuid}/{sid}/{variant}"
                )
        except Exception as e:
            self.logger.error(f"[delete_moderation_result] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def upsert_audio_moderation_result(
        self,
        uuid: str,
        sid: int,
        reference_text: str,
        asr_text: str,
        normalized_reference: str,
        normalized_asr: str,
        num_reference_words: int,
        word_substitutions: int,
        word_insertions: int,
        word_deletions: int,
        wer: float,
        num_reference_chars: int,
        char_substitutions: int,
        char_insertions: int,
        char_deletions: int,
        cer: float,
        filler_present: bool,
        asr_mean_confidence: Optional[float] = None,
        review_required: bool = True,
    ):
        """
        Insert or update audio moderation result (ASR transcription + Levenshtein metrics).
        Uses COALESCE to preserve existing non-null values when updating.

        Args:
            uuid: Word UUID
            sid: Short definition ID (shortdef.id value directly, 0 for word audio)
            reference_text: Expected text (word or definition)
            asr_text: ASR transcription output
            normalized_reference: Normalized expected text (lowercase, no punctuation)
            normalized_asr: Normalized ASR text (lowercase, no punctuation)
            num_reference_words: Number of words in reference
            word_substitutions: Word-level substitution count
            word_insertions: Word-level insertion count
            word_deletions: Word-level deletion count
            wer: Word Error Rate (0.0 to 1.0+)
            num_reference_chars: Number of characters in reference
            char_substitutions: Character-level substitution count
            char_insertions: Character-level insertion count
            char_deletions: Character-level deletion count
            cer: Character Error Rate (0.0 to 1.0+)
            filler_present: Whether filler words detected ("um", "uh", etc.)
            asr_mean_confidence: Optional mean confidence score from ASR model
            review_required: Whether manual review is needed
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO dict_tts_asr_scores 
                       (uuid, sid, reference_text, asr_text, normalized_reference, normalized_asr, 
                        num_reference_words, word_substitutions, word_insertions, word_deletions, wer,
                        num_reference_chars, char_substitutions, char_insertions, char_deletions, cer,
                        filler_present, asr_mean_confidence, review_required, analyzed_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                       ON CONFLICT (uuid, sid) 
                       DO UPDATE SET 
                           reference_text = COALESCE(%s, dict_tts_asr_scores.reference_text),
                           asr_text = COALESCE(%s, dict_tts_asr_scores.asr_text),
                           normalized_reference = COALESCE(%s, dict_tts_asr_scores.normalized_reference),
                           normalized_asr = COALESCE(%s, dict_tts_asr_scores.normalized_asr),
                           num_reference_words = COALESCE(%s, dict_tts_asr_scores.num_reference_words),
                           word_substitutions = COALESCE(%s, dict_tts_asr_scores.word_substitutions),
                           word_insertions = COALESCE(%s, dict_tts_asr_scores.word_insertions),
                           word_deletions = COALESCE(%s, dict_tts_asr_scores.word_deletions),
                           wer = COALESCE(%s, dict_tts_asr_scores.wer),
                           num_reference_chars = COALESCE(%s, dict_tts_asr_scores.num_reference_chars),
                           char_substitutions = COALESCE(%s, dict_tts_asr_scores.char_substitutions),
                           char_insertions = COALESCE(%s, dict_tts_asr_scores.char_insertions),
                           char_deletions = COALESCE(%s, dict_tts_asr_scores.char_deletions),
                           cer = COALESCE(%s, dict_tts_asr_scores.cer),
                           filler_present = COALESCE(%s, dict_tts_asr_scores.filler_present),
                           asr_mean_confidence = COALESCE(%s, dict_tts_asr_scores.asr_mean_confidence),
                           review_required = COALESCE(%s, dict_tts_asr_scores.review_required),
                           analyzed_at = NOW()""",
                    (
                        # INSERT values
                        uuid,
                        sid,
                        reference_text,
                        asr_text,
                        normalized_reference,
                        normalized_asr,
                        num_reference_words,
                        word_substitutions,
                        word_insertions,
                        word_deletions,
                        wer,
                        num_reference_chars,
                        char_substitutions,
                        char_insertions,
                        char_deletions,
                        cer,
                        filler_present,
                        asr_mean_confidence,
                        review_required,
                        # UPDATE values (COALESCE)
                        reference_text,
                        asr_text,
                        normalized_reference,
                        normalized_asr,
                        num_reference_words,
                        word_substitutions,
                        word_insertions,
                        word_deletions,
                        wer,
                        num_reference_chars,
                        char_substitutions,
                        char_insertions,
                        char_deletions,
                        cer,
                        filler_present,
                        asr_mean_confidence,
                        review_required,
                    ),
                )
                conn.commit()
                self.logger.debug(
                    f"[upsert_audio_moderation_result] Upserted result for {uuid}/{sid}: WER={wer:.4f}, CER={cer:.4f}"
                )
        except Exception as e:
            self.logger.error(f"[upsert_audio_moderation_result] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def delete_all_moderation_results(self):
        """
        Delete all rows from moderation_results table.
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM moderation_results")
                deleted_count = cursor.rowcount
                conn.commit()
                self.logger.debug(
                    f"[delete_all_moderation_results] Deleted {deleted_count} moderation results"
                )
                return deleted_count
        except Exception as e:
            self.logger.error(f"[delete_all_moderation_results] Exception: {e}")
            conn.rollback()
            raise
        finally:
            self._put_connection(conn)

    def get_recent_moderation_results(self, limit: int = 100) -> List[dict]:
        """
        Get recent moderation results with word and definition info.

        Args:
            limit: Maximum number of results to return

        Returns:
            List of dicts with filename, word, definition, and moderation results
        """
        rows = self.execute_fetchall(
            """SELECT 
                   mr.word_uuid,
                   mr.sid,
                   mr.variant,
                   mr.represents_word_def,
                   mr.has_multiple_objects,
                   mr.is_offensive,
                   mr.looks_like_aircraft_carrier,
                   mr.looks_like_british_flag,
                   mr.shows_city_street,
                   mr.image_score,
                   mr.analyzed_at,
                   w.word,
                   w.functional_label,
                   sd.definition
               FROM moderation_results mr
               LEFT JOIN words w ON mr.word_uuid = w.uuid
               LEFT JOIN shortdef sd ON mr.word_uuid = sd.uuid AND mr.sid = sd.id
               ORDER BY mr.analyzed_at DESC
               LIMIT %s""",
            (limit,),
        )

        results = []
        for row in rows:
            # Reconstruct filename from components with subdirectory
            # Assume .png extension since we don't store it
            filename = (
                f"image/image_{row['word_uuid']}_{row['sid']}_{row['variant']}.png"
            )
            results.append(
                {
                    "filename": filename,
                    "uuid": row["word_uuid"],
                    "sid": row["sid"],
                    "variant": row["variant"],
                    "word": row["word"],
                    "functional_label": row["functional_label"],
                    "definition": row["definition"],
                    "represents_word_def": row["represents_word_def"],
                    "has_multiple_objects": row["has_multiple_objects"],
                    "is_offensive": row["is_offensive"],
                    "looks_like_aircraft_carrier": row["looks_like_aircraft_carrier"],
                    "looks_like_british_flag": row["looks_like_british_flag"],
                    "shows_city_street": row["shows_city_street"],
                    "image_score": row["image_score"],
                    "analyzed_at": (
                        row["analyzed_at"].isoformat() if row["analyzed_at"] else None
                    ),
                }
            )

        return results

    def count_moderated_images(self) -> int:
        """Count total number of moderated images."""
        row = self.execute_fetchone("SELECT COUNT(*) as count FROM moderation_results")
        return row["count"] if row else 0

    def __enter__(self):
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        # No-op for pooled connections
        pass

    def close(self):
        """
        No-op for pooled connections. Connection pool persists for process lifetime.
        Use PostgresDictionary.close_pool() class method for explicit cleanup on shutdown.
        """
        # Do nothing - pool is managed at class level and should persist
        pass

    def get_all_definitions_with_audio_scores(
        self,
        limit: int = 500,
        offset: int = 0,
        starting_letter: Optional[str] = None,
        level: Optional[str] = None,
        function_label: Optional[str] = None,
        min_cer: Optional[float] = None,
        min_wer: Optional[float] = None,
    ) -> List[Dict]:
        """
        Get definitions with audio scores, supporting filters.

        Args:
            limit: Max rows to return
            offset: Starting offset for pagination
            starting_letter: Filter by word starting letter (a-z or -)
            level: CEFR level filter (a1, a2, b1, b2, c1)
            function_label: Part of speech filter (noun, verb, adjective, adverb)
            min_cer: Minimum CER threshold
            min_wer: Minimum WER threshold

        Returns:
            List of dicts with uuid, sid, word, definition, cer, wer, reference_text, asr_text, etc.
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Build query with filters
                where_clauses = []
                params = []

                if starting_letter:
                    if starting_letter == "-":
                        where_clauses.append("w.word ~ '^[^a-zA-Z]'")
                    else:
                        where_clauses.append("LOWER(SUBSTRING(w.word, 1, 1)) = %s")
                        params.append(starting_letter.lower())

                if level:
                    where_clauses.append("w.level = %s")
                    params.append(level)

                if function_label:
                    where_clauses.append("w.function_label = %s")
                    params.append(function_label)

                if min_cer is not None:
                    where_clauses.append("s.cer >= %s")
                    params.append(min_cer)

                if min_wer is not None:
                    where_clauses.append("s.wer >= %s")
                    params.append(min_wer)

                where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

                query = f"""
                    SELECT 
                        w.uuid, 
                        w.word, 
                        w.level,
                        w.functional_label,
                        sd.id AS sid, 
                        sd.definition,
                        s.cer, 
                        s.wer, 
                        s.reference_text, 
                        s.asr_text,
                        s.normalized_reference,
                        s.normalized_asr,
                        s.filler_present,
                        s.review_required
                    FROM dict_tts_asr_scores s
                    JOIN words w ON s.uuid = w.uuid
                    JOIN shortdef sd ON s.uuid = sd.uuid AND s.sid = sd.id
                    WHERE {where_sql} AND s.sid > 0
                    ORDER BY s.cer DESC, s.wer DESC, w.word, sd.id
                    LIMIT %s OFFSET %s
                """

                params.extend([limit, offset])
                cursor.execute(query, params)

                rows = []
                for row in cursor.fetchall():
                    rows.append(
                        {
                            "uuid": row[0],
                            "word": row[1],
                            "level": row[2],
                            "function_label": row[3],
                            "sid": row[4],
                            "definition": row[5],
                            "cer": float(row[6]) if row[6] is not None else 0.0,
                            "wer": float(row[7]) if row[7] is not None else 0.0,
                            "reference_text": row[8] or "",
                            "asr_text": row[9] or "",
                            "normalized_reference": row[10] or "",
                            "normalized_asr": row[11] or "",
                            "filler_present": row[12] or False,
                            "review_required": row[13] or False,
                            "filename": f"shortdef_{row[0]}_{row[4]}.aac",
                        }
                    )

                return rows
        finally:
            self._put_connection(conn)

    def count_definitions_with_audio_scores(
        self,
        starting_letter: Optional[str] = None,
        level: Optional[str] = None,
        function_label: Optional[str] = None,
        min_cer: Optional[float] = None,
        min_wer: Optional[float] = None,
    ) -> int:
        """
        Count definitions with audio scores, supporting filters.

        Args:
            starting_letter: Filter by word starting letter (a-z or -)
            level: CEFR level filter
            function_label: Part of speech filter
            min_cer: Minimum CER threshold
            min_wer: Minimum WER threshold

        Returns:
            Total count
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                where_clauses = []
                params = []

                if starting_letter:
                    if starting_letter == "-":
                        where_clauses.append("w.word ~ '^[^a-zA-Z]'")
                    else:
                        where_clauses.append("LOWER(SUBSTRING(w.word, 1, 1)) = %s")
                        params.append(starting_letter.lower())

                if level:
                    where_clauses.append("w.level = %s")
                    params.append(level)

                if function_label:
                    where_clauses.append("w.function_label = %s")
                    params.append(function_label)

                if min_cer is not None:
                    where_clauses.append("s.cer >= %s")
                    params.append(min_cer)

                if min_wer is not None:
                    where_clauses.append("s.wer >= %s")
                    params.append(min_wer)

                where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

                query = f"""
                    SELECT COUNT(*)
                    FROM dict_tts_asr_scores s
                    JOIN words w ON s.uuid = w.uuid
                    JOIN shortdef sd ON s.uuid = sd.uuid AND s.sid = sd.id
                    WHERE {where_sql} AND s.sid > 0
                """

                cursor.execute(query, params)
                return cursor.fetchone()[0]
        finally:
            self._put_connection(conn)

    def delete_audio_score(self, uuid: str, sid: int):
        """
        Delete audio score from dict_tts_asr_scores table.

        Args:
            uuid: Word UUID
            sid: Short definition ID
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM dict_tts_asr_scores WHERE uuid = %s AND sid = %s",
                    (uuid, sid),
                )
                conn.commit()
        finally:
            self._put_connection(conn)

    @classmethod
    def close_pool(cls):
        """Class method to close the connection pool. Call on application shutdown."""
        if cls._pool is not None:
            with cls._pool_lock:
                if cls._pool is not None:
                    logger = logging.getLogger(__name__)
                    logger.debug("[PostgresDictionary] Closing connection pool...")
                    cls._pool.closeall()
                    cls._pool = None
