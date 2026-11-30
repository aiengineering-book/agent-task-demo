import { DatabaseSync } from 'node:sqlite';

// The job table and the step table.
//
// tasks: one row per Agent run. `epoch` goes up by one every time a worker
//        claims the task, and doubles as the fencing token. `lease_until` is
//        when the current claim expires unless the worker renews it.
// steps: one row per completed step, holding the step's output. This is the
//        "completion marker", and because it stores the output, it is also a
//        small journal: a resumed run reads earlier outputs instead of
//        recomputing them.

export function openDb(path: string): DatabaseSync {
  const db = new DatabaseSync(path);
  db.exec('PRAGMA journal_mode = WAL');
  db.exec('PRAGMA busy_timeout = 5000');
  return db;
}

export function initDb(db: DatabaseSync) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS tasks (
      id          TEXT PRIMARY KEY,
      status      TEXT NOT NULL,          -- pending | running | done
      epoch       INTEGER NOT NULL DEFAULT 0,
      lease_owner TEXT,
      lease_until INTEGER NOT NULL DEFAULT 0,
      attempts    INTEGER NOT NULL DEFAULT 0,
      report      TEXT
    );
    CREATE TABLE IF NOT EXISTS steps (
      task_id TEXT NOT NULL,
      step    TEXT NOT NULL,
      output  TEXT NOT NULL,
      worker  TEXT NOT NULL,
      PRIMARY KEY (task_id, step)
    );
  `);
}

/** Runs `fn` in a write transaction. BEGIN IMMEDIATE takes the write lock up front. */
export function tx<T>(db: DatabaseSync, fn: () => T): T {
  db.exec('BEGIN IMMEDIATE');
  try {
    const result = fn();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}
