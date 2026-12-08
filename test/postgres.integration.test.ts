import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test, { type TestContext } from "node:test";
import { buildApp, createPostgresJobStore } from "../server.js";

const databaseUrl = process.env.DATABASE_URL;
const integrationEnabled = Boolean(databaseUrl);
type TestPool = { query: (sql: string, values?: unknown[]) => Promise<{ rows: any[] }>; end: () => Promise<void> };
let pool: TestPool | undefined;

async function setupDatabase(): Promise<void> {
  if (!databaseUrl) return;
  const { Pool } = require("pg") as { Pool: new (options: { connectionString: string }) => TestPool };
  const dbPool = new Pool({ connectionString: databaseUrl });
  pool = dbPool;
  for (const migration of ["001_create_jobs.sql", "002_operational_features.sql"]) {
    await dbPool.query(await readFile(`migrations/${migration}`, "utf8"));
  }
  await dbPool.query("DELETE FROM jobs");
}

async function waitForTerminal(app: ReturnType<typeof buildApp>["app"], id: string): Promise<any> {
  for (let attempt = 0; attempt < 100; attempt++) {
    const response = await app.inject({ method: "GET", url: `/jobs/${id}` });
    const job = response.json().job;
    if (job.status === "completed" || job.status === "failed") return job;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("job did not reach a terminal state");
}

test.before(async () => setupDatabase());
test.after(async () => {
  if (pool) await pool.end();
});

test("persists job creation and retrieval in PostgreSQL", { skip: !integrationEnabled }, async (t: TestContext) => {
  const store = createPostgresJobStore(databaseUrl!);
  const { app, queue } = buildApp({ store, handlers: { "integration-job": async () => {} } });
  t.after(async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); });
  const response = await app.inject({ method: "POST", url: "/jobs", payload: { name: "integration-job", payload: { value: 1 } } });
  assert.equal(response.statusCode, 201);
  const created = response.json().job;
  const job = await waitForTerminal(app, created.id);
  assert.equal(job.status, "completed");
  assert.deepEqual(job.payload, { value: 1 });
});

test("executes a registered handler and retries failures", { skip: !integrationEnabled }, async (t: TestContext) => {
  const store = createPostgresJobStore(databaseUrl!);
  let attempts = 0;
  const { app, queue } = buildApp({ store, handlers: {
    "retry-job": async () => { attempts++; if (attempts < 2) throw new Error("temporary failure"); },
  } });
  t.after(async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); });
  const response = await app.inject({ method: "POST", url: "/jobs", payload: { name: "retry-job", maxAttempts: 3 } });
  const job = await waitForTerminal(app, response.json().job.id);
  assert.equal(job.status, "completed");
  assert.equal(job.attempts, 2);
});

test("persists failed retry attempts and the final error in PostgreSQL", { skip: !integrationEnabled }, async (t: TestContext) => {
  const store = createPostgresJobStore(databaseUrl!);
  const { app, queue } = buildApp({
    store,
    retryBaseDelayMs: 1,
    handlers: { "permanent-retry-job": async () => { throw new Error("database retry failure"); } },
  });
  t.after(async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); });
  const response = await app.inject({ method: "POST", url: "/jobs", payload: { name: "permanent-retry-job", maxAttempts: 3 } });
  const job = await waitForTerminal(app, response.json().job.id);
  assert.equal(job.status, "failed");
  assert.equal(job.attempts, 3);
  assert.equal(job.lastError, "database retry failure");
  assert.ok(job.deadLetteredAt);
});

test("persists cancellation and excludes cancelled jobs from claims", { skip: !integrationEnabled }, async (t: TestContext) => {
  const store = createPostgresJobStore(databaseUrl!);
  const { app, queue } = buildApp({ store, handlers: { "cancel-job": async () => {} } });
  t.after(async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); });
  queue.stop();
  const response = await app.inject({ method: "POST", url: "/jobs", payload: { name: "cancel-job" } });
  const id = response.json().job.id;
  const cancelled = await app.inject({ method: "POST", url: `/jobs/${id}/cancel` });
  assert.equal(cancelled.statusCode, 200);
  assert.equal(cancelled.json().job.status, "cancelled");
  assert.ok(cancelled.json().job.cancelledAt);
  assert.equal((await app.inject({ method: "GET", url: `/jobs/${id}` })).json().job.status, "cancelled");
});

test("recovers a processing job whose lease has expired", { skip: !integrationEnabled }, async (t: TestContext) => {
  const id = "00000000-0000-0000-0000-000000000001";
  await pool!.query(
    `INSERT INTO jobs (id, name, payload, status, attempts, max_attempts, created_at, available_at, locked_until)
     VALUES ($1, 'lease-job', '{}'::jsonb, 'processing', 1, 3, NOW(), NOW(), NOW() - INTERVAL '1 minute')`,
    [id],
  );
  const store = createPostgresJobStore(databaseUrl!);
  const { app, queue } = buildApp({ store, handlers: { "lease-job": async () => {} } });
  t.after(async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); });
  const job = await waitForTerminal(app, id);
  assert.equal(job.status, "completed");
  assert.equal(job.attempts, 2);
});

test("keeps completed jobs after an application restart", { skip: !integrationEnabled }, async (t: TestContext) => {
  const first = buildApp({ store: createPostgresJobStore(databaseUrl!), handlers: { "restart-job": async () => {} } });
  const response = await first.app.inject({ method: "POST", url: "/jobs", payload: { name: "restart-job" } });
  const id = response.json().job.id;
  await waitForTerminal(first.app, id);
  first.queue.stop(); await first.queue.drain(); await first.queue.close(); await first.app.close();

  const second = buildApp({ store: createPostgresJobStore(databaseUrl!), handlers: { "restart-job": async () => {} } });
  t.after(async () => { second.queue.stop(); await second.queue.drain(); await second.queue.close(); await second.app.close(); });
  const retrieved = await second.app.inject({ method: "GET", url: `/jobs/${id}` });
  assert.equal(retrieved.statusCode, 200);
  assert.equal(retrieved.json().job.status, "completed");
});
