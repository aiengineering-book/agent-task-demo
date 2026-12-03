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
// dispatches: one row per attempt at an external side effect, written before
//        the call goes out and completed after it returns. A row without
//        `completed_at` means "outcome unknown": the call may or may not have
//        reached the provider. That is what an operator reconciles, using the
//        idempotency key or the provider's message ID.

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
    CREATE TABLE IF NOT EXISTS dispatches (
      task_id         TEXT NOT NULL,
      step            TEXT NOT NULL,
      epoch           INTEGER NOT NULL,   -- which claim made this attempt
      attempt         INTEGER NOT NULL,   -- tasks.attempts at the time
      worker          TEXT NOT NULL,
      idempotency_key TEXT,               -- NULL when the call carried none
      dispatched_at   INTEGER NOT NULL,
      completed_at    INTEGER,            -- NULL until the call's result is recorded
      message_id      TEXT,               -- the provider's ID for what it did
      PRIMARY KEY (task_id, step, epoch)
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
