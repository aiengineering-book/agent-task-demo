import { openDb, tx } from './db.js';

// One worker process. It claims a task whose lease is free or expired, runs the
// Agent's four steps, and exits when there is nothing left to claim.
//
// Steps (no real LLM: the "LLM" and the mail service are mock HTTP servers run
// by the experiment, which count every call):
//
//   plan          paid LLM call
//   research      paid LLM call
//   send_email    external side effect (mail service)
//   write_report  paid LLM call, then a local DB write that also marks the task done
//
// STRATEGY decides what a resumed run does:
//
//   restart   ignores earlier progress and runs every step again
//   markers   skips steps that have a row in `steps`, reusing their stored output
//   keyed     markers + sends the mail service an Idempotency-Key per task and step
//
// FENCE=1 makes every DB write check that the task's epoch is still this
// worker's. A worker whose lease was taken over then fails its next write and
// stops, instead of carrying on next to the new owner.
//
// With markers or keyed, the email step is also journalled in `dispatches`:
// a row before the call, completed with the provider's message ID afterwards.
// A crash between the two leaves the row open, recording that the outcome is
// unknown rather than that the step failed.
//
// CRASH_AT=<phase>:<step> kills the process with SIGKILL at that point, where
// phase is one of:
//   before        before the step starts
//   after-call    the LLM or mail call returned, the marker is not written yet
//   after-marker  the marker is committed

const env = process.env;
const workerId = env.WORKER_ID ?? `w${process.pid}`;
const strategy = (env.STRATEGY ?? 'markers') as 'restart' | 'markers' | 'keyed';
const fence = env.FENCE === '1';
const crashAt = env.CRASH_AT ?? '';
const leaseMs = Number(env.LEASE_MS ?? 600);
const llmUrl = env.LLM_URL!;
const mailUrl = env.MAIL_URL!;

const db = openDb(env.DB!);
const log = (ev: Record<string, unknown>) =>
  process.stdout.write(JSON.stringify({ worker: workerId, t: Date.now(), ...ev }) + '\n');

function maybeCrash(phase: string, step: string) {
  if (crashAt === `${phase}:${step}`) {
    log({ ev: 'crash', at: crashAt });
    process.kill(process.pid, 'SIGKILL');
  }
}

class LostLease extends Error {}

type Task = { id: string; epoch: number; attempts: number };

function claim(): Task | undefined {
  const now = Date.now();
  return db
    .prepare(
      `UPDATE tasks
          SET status = 'running', epoch = epoch + 1, lease_owner = ?, lease_until = ?,
              attempts = attempts + 1
        WHERE id = (SELECT id FROM tasks
                     WHERE status = 'pending' OR (status = 'running' AND lease_until < ?)
                     LIMIT 1)
    RETURNING id, epoch, attempts`
    )
    .get(workerId, now + leaseMs, now) as Task | undefined;
}

/** Throws LostLease if another worker has claimed the task since we did. */
function checkFence(task: Task) {
  if (!fence) return;
  const row = db.prepare('SELECT epoch FROM tasks WHERE id = ?').get(task.id) as { epoch: number };
  if (row.epoch !== task.epoch) throw new LostLease(`epoch ${task.epoch} superseded by ${row.epoch}`);
}

function markerFor(task: Task, step: string): string | undefined {
  if (strategy === 'restart') return undefined;
  const row = db.prepare('SELECT output FROM steps WHERE task_id = ? AND step = ?').get(task.id, step) as
    | { output: string }
    | undefined;
  return row?.output;
}

function writeMarker(task: Task, step: string, output: string) {
  if (strategy === 'restart') return;
  tx(db, () => {
    checkFence(task);
    // An upsert, as most code would write it: a second writer silently wins.
    db.prepare(
      `INSERT INTO steps (task_id, step, output, worker) VALUES (?, ?, ?, ?)
       ON CONFLICT (task_id, step) DO UPDATE SET output = excluded.output, worker = excluded.worker`
    ).run(task.id, step, output, workerId);
  });
}

async function callLlm(step: string, input: string): Promise<string> {
  const res = await fetch(llmUrl, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ worker: workerId, step, input }),
  });
  return ((await res.json()) as { text: string }).text;
}

const idempotencyKey = (task: Task) => (strategy === 'keyed' ? `${task.id}:send_email` : null);

/** Records that the email is about to go out. Fenced, like every write. */
function recordDispatch(task: Task) {
  if (strategy === 'restart') return;
  tx(db, () => {
    checkFence(task);
    db.prepare(
      `INSERT INTO dispatches (task_id, step, epoch, attempt, worker, idempotency_key, dispatched_at)
       VALUES (?, 'send_email', ?, ?, ?, ?, ?)`
    ).run(task.id, task.epoch, task.attempts, workerId, idempotencyKey(task), Date.now());
  });
}

/** The marker and the dispatch's completion commit together. */
function completeEmail(task: Task, messageId: string) {
  if (strategy === 'restart') return;
  tx(db, () => {
    checkFence(task);
    db.prepare(
      `INSERT INTO steps (task_id, step, output, worker) VALUES (?, 'send_email', ?, ?)
       ON CONFLICT (task_id, step) DO UPDATE SET output = excluded.output, worker = excluded.worker`
    ).run(task.id, messageId, workerId);
    db.prepare(
      `UPDATE dispatches SET completed_at = ?, message_id = ?
        WHERE task_id = ? AND step = 'send_email' AND epoch = ?`
    ).run(Date.now(), messageId, task.id, task.epoch);
  });
}

async function sendEmail(task: Task, body: string): Promise<string> {
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  const key = idempotencyKey(task);
  if (key) headers['Idempotency-Key'] = key;
  const res = await fetch(mailUrl, {
    method: 'POST',
    headers,
    body: JSON.stringify({ worker: workerId, body }),
  });
  return ((await res.json()) as { messageId: string }).messageId;
}

async function runTask(task: Task) {
  const heartbeat = setInterval(() => {
    // Renew the lease. With fencing the renewal is tied to our epoch; without
    // it, to our worker id. Either way a taken-over lease is not renewed.
    const sql = fence
      ? 'UPDATE tasks SET lease_until = ? WHERE id = ? AND epoch = ?'
      : 'UPDATE tasks SET lease_until = ? WHERE id = ? AND lease_owner = ?';
    db.prepare(sql).run(Date.now() + leaseMs, task.id, fence ? task.epoch : workerId);
  }, leaseMs / 3);

  try {
    const outputs: Record<string, string> = {};

    for (const step of ['plan', 'research', 'send_email', 'write_report']) {
      maybeCrash('before', step);
      const done = markerFor(task, step);
      if (done !== undefined) {
        outputs[step] = done;
        log({ ev: 'skip', step });
        continue;
      }
      checkFence(task);
      log({ ev: 'call-start', step });

      if (step === 'send_email') {
        recordDispatch(task);
        outputs[step] = await sendEmail(task, outputs.research!);
        maybeCrash('after-call', step);
        completeEmail(task, outputs[step]);
      } else if (step === 'write_report') {
        const report = await callLlm(step, `${outputs.plan} | ${outputs.research}`);
        maybeCrash('after-call', step);
        // The local effect and its marker commit together, so this step can
        // never be half done.
        tx(db, () => {
          checkFence(task);
          db.prepare(`UPDATE tasks SET report = ?, status = 'done' WHERE id = ?`).run(report, task.id);
          if (strategy !== 'restart') {
            db.prepare(
              `INSERT INTO steps (task_id, step, output, worker) VALUES (?, ?, ?, ?)
               ON CONFLICT (task_id, step) DO UPDATE SET output = excluded.output, worker = excluded.worker`
            ).run(task.id, step, report, workerId);
          }
        });
        outputs[step] = report;
      } else {
        outputs[step] = await callLlm(step, outputs.plan ?? 'task');
        maybeCrash('after-call', step);
        writeMarker(task, step, outputs[step]);
      }

      maybeCrash('after-marker', step);
      log({ ev: 'step-done', step });
    }
    log({ ev: 'task-done', task: task.id, epoch: task.epoch });
  } catch (error) {
    if (!(error instanceof LostLease)) throw error;
    log({ ev: 'lost-lease', reason: error.message });
  } finally {
    clearInterval(heartbeat);
  }
}

for (let task = claim(); task; task = claim()) {
  log({ ev: 'claimed', task: task.id, epoch: task.epoch });
  await runTask(task);
}
log({ ev: 'idle-exit' });
