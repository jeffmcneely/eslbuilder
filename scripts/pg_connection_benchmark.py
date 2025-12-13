"""
Standalone script to benchmark PostgreSQL connection, insertion, and disconnect times.

Usage:
    python scripts/pg_connection_benchmark.py [num_runs]

Environment:
    POSTGRES_CONNECT: PostgreSQL connection string
"""

import os
import sys
import time
import psycopg2
from psycopg2.extras import RealDictCursor


NUM_RUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 10
NUM_INSERTS = int(sys.argv[2]) if len(sys.argv) > 2 else 1
DSN = os.getenv("POSTGRES_CONNECTION")
if not DSN:
    print("POSTGRES_CONNECT environment variable not set.")
    sys.exit(1)


def main():
    total_connect = 0.0
    total_insert = 0.0
    total_disconnect = 0.0
    for i in range(NUM_RUNS):
        t0 = time.perf_counter()
        conn = psycopg2.connect(DSN, cursor_factory=RealDictCursor)
        t1 = time.perf_counter()
        with conn.cursor() as cur:
            insert_start = time.perf_counter()
            for j in range(NUM_INSERTS):
                cur.execute(
                    "INSERT INTO logs (caller, uuid, sid, message, level) VALUES (%s, %s, %s, %s, %s)",
                    ("benchmark", None, 0, f"Test log entry {i+1}-{j+1}", 2),
                )
            conn.commit()
            insert_end = time.perf_counter()
        t2 = insert_end
        conn.close()
        t3 = time.perf_counter()
        connect_time = t1 - t0
        insert_time = t2 - t1
        disconnect_time = t3 - t2
        total_connect += connect_time
        total_insert += insert_time
        total_disconnect += disconnect_time
        print(
            f"Run {i+1}: connect={connect_time:.4f}s, insert({NUM_INSERTS})={insert_time:.4f}s, disconnect={disconnect_time:.4f}s, total={t3-t0:.4f}s"
        )
    print("\n--- Summary ---")
    print(f"Total runs: {NUM_RUNS}")
    print(f"Avg connect:    {total_connect/NUM_RUNS:.4f}s")
    print(f"Avg insert:     {total_insert/NUM_RUNS:.4f}s (for {NUM_INSERTS} inserts)")
    print(f"Avg disconnect: {total_disconnect/NUM_RUNS:.4f}s")
    print(
        f"Avg total:      {(total_connect+total_insert+total_disconnect)/NUM_RUNS:.4f}s"
    )


if __name__ == "__main__":
    main()
