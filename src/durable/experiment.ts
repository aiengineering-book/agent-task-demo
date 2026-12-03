import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { initDb, openDb } from './db.js';

// What happens to an Agent run when its worker dies, or only pauses?
//
// Part 1, crash matrix: for every point in the run, worker 1 is killed with
// SIGKILL there, worker 2 picks the task up after the lease expires, and we
// count emails delivered and paid LLM calls. Once per recovery strategy.
//
// Part 2, paused worker: worker 1 is frozen with SIGSTOP in the middle of a
// step (a long GC pause, a stalled VM, a laptop lid). Its lease expires,
// worker 2 takes over, and worker 1 is resumed while worker 2 is still
// working. Repeated, because the outcome depends on timing.

const LEASE_MS = 600;
const SERVICE_MS = 150; // latency of the mock LLM and mail service
const ZOMBIE_RUNS = Number(process.env.ZOMBIE_RUNS ?? 20);
const STEPS = ['plan', 'research', 'send_email', 'write_report'];
const PHASES = ['before', 'after-call', 'after-marker'];
const workerFile = fileURLToPath(new URL('./worker.ts', import.meta.url));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// ---------------- mock LLM and mail service ----------------

type LlmCall = { worker: string; step: string };
type MailCall = { worker: string; key?: string; delivered: boolean };
const calls = { llm: [] as LlmCall[], mail: [] as MailCall[] };
const seenKeys = new Map<string, string>();

async function readJson(req: http.IncomingMessage) {
  let body = '';
  for await (const chunk of req) body += chunk;
  return JSON.parse(body);
}

const services = http.createServer(async (req, res) => {
  const body = await readJson(req);
  await sleep(SERVICE_MS);
  if (req.url === '/llm') {
    const n = calls.llm.push({ worker: body.worker, step: body.step });
    const text = body.step === 'write_report' ? `report(${body.input})` : `${body.step}#${n}`;
    res.end(JSON.stringify({ text }));
  } else {
    const key = req.headers['idempotency-key'] as string | undefined;
    // A keyed request the service has already accepted returns the first
    // result and sends nothing.
    if (key && seenKeys.has(key)) {
      calls.mail.push({ worker: body.worker, key, delivered: false });
      res.end(JSON.stringify({ messageId: seenKeys.get(key) }));
      return;
    }
    const messageId = `msg-${calls.mail.length + 1}`;
    if (key) seenKeys.set(key, messageId);
    calls.mail.push({ worker: body.worker, key, delivered: true });
    res.end(JSON.stringify({ messageId }));
  }
});
await new Promise<void>((r) => services.listen(0, '127.0.0.1', r));
const base = `http://127.0.0.1:${(services.address() as AddressInfo).port}`;

// ---------------- workers ----------------

type Ev = { worker: string; ev: string; step?: string; [k: string]: unknown };
type Worker = {
  proc: ChildProcess;
  events: Ev[];
  exit: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
  waitFor: (pred: (e: Ev) => boolean, timeoutMs?: number) => Promise<void>;
};

function startWorker(id: string, db: string, env: Record<string, string>): Worker {
  const proc = spawn(process.execPath, ['--no-warnings', '--import', 'tsx', workerFile], {
    env: {
      ...process.env,
      WORKER_ID: id,
      DB: db,
      LEASE_MS: String(LEASE_MS),
      LLM_URL: `${base}/llm`,
      MAIL_URL: `${base}/mail`,
      ...env,
    },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const events: Ev[] = [];
  const waiters: { pred: (e: Ev) => boolean; resolve: () => void }[] = [];
  let buf = '';
  proc.stdout!.on('data', (chunk) => {
    buf += chunk;
    const lines = buf.split('\n');
    buf = lines.pop()!;
    for (const line of lines) {
      const e = JSON.parse(line) as Ev;
      events.push(e);
      for (const w of [...waiters]) if (w.pred(e)) w.resolve();
    }
  });
  const exit = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((r) =>
    proc.on('exit', (code, signal) => r({ code, signal }))
  );
  const waitFor = (pred: (e: Ev) => boolean, timeoutMs = 10_000) =>
    new Promise<void>((resolve, reject) => {
      if (events.some(pred)) return resolve();
      const t = setTimeout(() => reject(new Error(`${id}: timed out waiting for event`)), timeoutMs);
      waiters.push({ pred, resolve: () => (clearTimeout(t), resolve()) });
    });
  return { proc, events, exit, waitFor };
}

function freshDb() {
  const dir = mkdtempSync(join(tmpdir(), 'durable-'));
  const path = join(dir, 'tasks.db');
  const db = openDb(path);
  initDb(db);
  db.prepare(`INSERT INTO tasks (id, status) VALUES ('task-1', 'pending')`).run();
  return { path, db, cleanup: () => (db.close(), rmSync(dir, { recursive: true, force: true })) };
}

function resetCalls() {
  calls.llm.length = 0;
  calls.mail.length = 0;
  seenKeys.clear();
}

const delivered = () => calls.mail.filter((m) => m.delivered).length;

// ---------------- part 1: crash matrix ----------------

type CrashRow = {
  strategy: string;
  crashAt: string;
  emails: number;
  llmCalls: number;
  status: string;
  openDispatches: number; // email attempts whose outcome was never recorded
};
const crashRows: CrashRow[] = [];
let exampleJournal: unknown[] = []; // the dispatches table after keyed, after-call:send_email

for (const strategy of ['restart', 'markers', 'keyed']) {
  for (const step of STEPS) {
    for (const phase of PHASES) {
      const crashAt = `${phase}:${step}`;
      resetCalls();
      const { path, db, cleanup } = freshDb();

      const w1 = startWorker('w1', path, { STRATEGY: strategy, FENCE: '1', CRASH_AT: crashAt });
      const r1 = await w1.exit;
      assert.equal(r1.signal, 'SIGKILL', `${strategy} ${crashAt}: worker 1 should have crashed`);

      await sleep(LEASE_MS + 100); // nobody renews a dead worker's lease
      const w2 = startWorker('w2', path, { STRATEGY: strategy, FENCE: '1' });
      const r2 = await w2.exit;
      assert.equal(r2.code, 0, `${strategy} ${crashAt}: worker 2 should finish cleanly`);

      const task = db.prepare(`SELECT status FROM tasks WHERE id = 'task-1'`).get() as { status: string };
      const open = db.prepare(`SELECT COUNT(*) AS n FROM dispatches WHERE completed_at IS NULL`).get() as { n: number };
      crashRows.push({
        strategy,
        crashAt,
        emails: delivered(),
        llmCalls: calls.llm.length,
        status: task.status,
        openDispatches: open.n,
      });
      if (strategy === 'keyed' && crashAt === 'after-call:send_email') {
        exampleJournal = db
          .prepare(
            `SELECT worker, epoch, attempt, idempotency_key, message_id,
                    CASE WHEN completed_at IS NULL THEN 'outcome unknown' ELSE 'completed' END AS state
               FROM dispatches ORDER BY epoch`
          )
          .all();
      }
      cleanup();
    }
  }
}

// ---------------- part 2: paused worker ----------------

type ZombieRow = {
  variant: string;
  runs: number;
  'runs with 2 emails': number;
  'paid LLM calls (avg)': string;
  'runs where w1 wrote after takeover': number;
};
const zombieRows: ZombieRow[] = [];
const traces: string[] = [];

for (const [strategy, fence] of [
  ['markers', '0'],
  ['keyed', '0'],
  ['keyed', '1'],
] as const) {
  let twoEmails = 0;
  let llmTotal = 0;
  let staleWrites = 0;
  let trace = '';

  for (let i = 0; i < ZOMBIE_RUNS; i++) {
    resetCalls();
    const { path, db, cleanup } = freshDb();
    const env = { STRATEGY: strategy, FENCE: fence };

    const w1 = startWorker('w1', path, env);
    await w1.waitFor((e) => e.ev === 'call-start' && e.step === 'research');
    w1.proc.kill('SIGSTOP'); // frozen mid-call: no heartbeats, lease runs out

    await sleep(LEASE_MS + 200);
    const w2 = startWorker('w2', path, env);
    await w2.waitFor((e) => e.ev === 'call-start' && e.step === 'research');
    const resumedAt = w1.events.length;
    w1.proc.kill('SIGCONT'); // wakes up next to the new owner

    await Promise.all([w1.exit, w2.exit]);

    if (delivered() > 1) twoEmails++;
    llmTotal += calls.llm.length;
    if (w1.events.slice(resumedAt).some((e) => e.ev === 'step-done')) staleWrites++;

    const task = db.prepare(`SELECT status FROM tasks WHERE id = 'task-1'`).get() as { status: string };
    assert.equal(task.status, 'done');
    if (i === 0) {
      // One timeline per variant, relative to the moment worker 1 resumed.
      const t0 = w1.events[resumedAt]?.t as number;
      trace = [...w1.events.slice(resumedAt), ...w2.events]
        .filter((e) => (e.t as number) >= t0 - 1 && e.ev !== 'claimed' && e.ev !== 'idle-exit')
        .sort((a, b) => (a.t as number) - (b.t as number))
        .map((e) => `  +${String((e.t as number) - t0).padStart(4)} ms  ${e.worker}  ${e.ev}${e.step ? ' ' + e.step : ''}`)
        .join('\n');
    }
    cleanup();
  }

  zombieRows.push({
    variant: `${strategy}${fence === '1' ? ' + fencing' : ''}`,
    runs: ZOMBIE_RUNS,
    'runs with 2 emails': twoEmails,
    'paid LLM calls (avg)': (llmTotal / ZOMBIE_RUNS).toFixed(1),
    'runs where w1 wrote after takeover': staleWrites,
  });
  traces.push(`${strategy}${fence === '1' ? ' + fencing' : ''}:\n${trace}`);
}

services.close();

// ---------------- report ----------------

console.log('\nPart 1: worker 1 killed (SIGKILL) at each point, worker 2 recovers.');
console.log('A clean run sends 1 email and makes 3 paid LLM calls.\n');
const matrix = STEPS.flatMap((step) =>
  PHASES.map((phase) => {
    const crashAt = `${phase}:${step}`;
    const row: Record<string, string> = { 'crash at': crashAt };
    for (const s of ['restart', 'markers', 'keyed']) {
      const r = crashRows.find((x) => x.strategy === s && x.crashAt === crashAt)!;
      row[s] = `${r.emails} email${r.emails === 1 ? '' : 's'}, ${r.llmCalls} LLM`;
    }
    return row;
  })
);
console.table(matrix);

const summary = ['restart', 'markers', 'keyed'].map((s) => {
  const rows = crashRows.filter((r) => r.strategy === s);
  return {
    strategy: s,
    'crash points': rows.length,
    'duplicate email': rows.filter((r) => r.emails > 1).length,
    'extra LLM calls (total)': rows.reduce((n, r) => n + r.llmCalls - 3, 0),
    'task done': rows.filter((r) => r.status === 'done').length,
    'open dispatch rows': s === 'restart' ? 'n/a (no journal)' : rows.reduce((n, r) => n + r.openDispatches, 0),
  };
});
console.table(summary);

console.log(
  '\nThe email journal (`dispatches`) after keyed, crash at after-call:send_email.\n' +
    "Worker 1's attempt stays open: the email went out, but nothing recorded it.\n"
);
console.table(exampleJournal);

console.log(`\nPart 2: worker 1 paused (SIGSTOP) mid-step, lease taken over, then resumed. ${ZOMBIE_RUNS} runs each.\n`);
console.table(zombieRows);
if (process.env.TRACE === '1') console.log('\nFirst run of each variant, from the moment worker 1 resumed:\n\n' + traces.join('\n\n'));

// The claims the article makes, checked on every run.
for (const r of crashRows) {
  assert.equal(r.status, 'done', `${r.strategy} ${r.crashAt}: task should complete`);
  if (r.strategy === 'keyed') assert.equal(r.emails, 1, `keyed ${r.crashAt}: exactly one email`);
  if (r.strategy === 'markers')
    assert.equal(r.emails, r.crashAt === 'after-call:send_email' ? 2 : 1, `markers ${r.crashAt}`);
}
const fenced = zombieRows.find((z) => z.variant === 'keyed + fencing')!;
// Only a crash between the call and its record leaves an open dispatch row.
for (const r of crashRows.filter((x) => x.strategy !== 'restart')) {
  assert.equal(r.openDispatches, r.crashAt === 'after-call:send_email' ? 1 : 0, `${r.strategy} ${r.crashAt}: open dispatches`);
}
assert.equal(fenced['runs with 2 emails'], 0);
assert.equal(fenced['runs where w1 wrote after takeover'], 0);
console.log('\nAll checks passed.');
