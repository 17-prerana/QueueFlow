import assert from "node:assert/strict";
import test from "node:test";
import { buildApp, loadConfig, type Job, type JobStore } from "../server.js";

class TestJobStore implements JobStore {
  private readonly jobs = new Map<string, Job>();
  readonly retrySchedules: Array<{ attempts: number; availableAt: number; delayMs: number }> = [];
  constructor(private readonly readyValue = true) {}

  async create(job: Job): Promise<void> { this.jobs.set(job.id, { ...job }); }
  async get(id: string): Promise<Job | undefined> { const job = this.jobs.get(id); return job && { ...job }; }
  async list(status: Job["status"] | undefined, limit: number, offset = 0, name?: string, deadLettered?: boolean): Promise<{ jobs: Job[]; total: number }> {
    const filtered = [...this.jobs.values()]
      .filter((job) => !status || job.status === status)
      .filter((job) => !name || job.name === name)
      .filter((job) => deadLettered === undefined || Boolean(job.deadLetteredAt) === deadLettered)
      .sort((a, b) => b.createdAt.localeCompare(a.createdAt));
    const jobs = filtered
      
      
      
      
      
      .slice(offset, offset + limit)
      .map((job) => ({ ...job }));
    return { jobs, total: filtered.length };
  }
  async claim(limit: number): Promise<Job[]> {
    const jobs = [...this.jobs.values()]
      .filter((job) => job.status === "queued" && (!job.availableAt || Date.parse(job.availableAt) <= Date.now()))
      .slice(0, limit)
      .map((job) => {
        job.status = "processing";
        job.attempts++;
        job.startedAt ??= new Date().toISOString();
        return { ...job };
      });
    return jobs;
  }
  async complete(job: Job): Promise<boolean> {
    const stored = this.jobs.get(job.id)!;
    if (stored.status !== "processing") return false;
    stored.status = "completed";
    stored.completedAt = new Date().toISOString();
    stored.lastError = undefined;
    return true;
  }
  async retry(job: Job, availableAt: Date): Promise<void> {
    const stored = this.jobs.get(job.id)!;
    stored.status = "queued";
    stored.availableAt = availableAt.toISOString();
    stored.lastError = job.lastError;
    this.retrySchedules.push({
      attempts: job.attempts,
      availableAt: availableAt.getTime(),
      delayMs: availableAt.getTime() - Date.now(),
    });
  }
  async fail(job: Job, _workerId?: string, deadLettered = false): Promise<void> {
    const stored = this.jobs.get(job.id)!;
    if (stored.status !== "processing") return;
    stored.status = "failed";
    stored.failedAt = new Date().toISOString();
    stored.lastError = job.lastError;
    if (deadLettered) stored.deadLetteredAt = new Date().toISOString();
  }
  async cancel(id: string): Promise<Job | undefined> {
    const stored = this.jobs.get(id);
    if (!stored || !["queued", "processing"].includes(stored.status)) return undefined;
    stored.status = "cancelled";
    stored.cancelledAt = new Date().toISOString();
    return { ...stored };
  }
  async ready(): Promise<boolean> { return this.readyValue; }
  async close(): Promise<void> {}
}

function testApp() {
  return buildApp({
    store: new TestJobStore(),
    retryBaseDelayMs: 1,
  });
}

test("accepts valid configuration and applies defaults", () => {
  assert.deepEqual(loadConfig({ DATABASE_URL: "postgres://queueflow:secret@localhost:5432/queueflow" }), {
    databaseUrl: "postgres://queueflow:secret@localhost:5432/queueflow",
    port: 3000,
    host: "0.0.0.0",
    workerConcurrency: 4,
    rateLimitMax: 100,
    rateLimitWindowMs: 60_000,
  });
});

test("rejects missing required configuration", () => {
  assert.throws(() => loadConfig({ PORT: "3000", HOST: "0.0.0.0" }), /DATABASE_URL is required/);
});

test("rejects invalid port values", () => {
  for (const port of ["0", "65536", "3000.5", "http", ""]) {
    assert.throws(
      () => loadConfig({ DATABASE_URL: "postgres://localhost/queueflow", PORT: port }),
      /PORT must be an integer between 1 and 65535/,
    );
  }
});

test("rejects malformed database URLs without exposing credentials", () => {
  assert.throws(
    () => loadConfig({ DATABASE_URL: "http://queueflow:secret@localhost/queueflow" }),
    (error: unknown) => error instanceof Error
      && /DATABASE_URL must be a valid PostgreSQL connection string/.test(error.message)
      && !error.message.includes("secret"),
  );
});

test("submits a job and exposes it by id", async t => {
  const { app, queue } = testApp(); t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "send-email", payload: { to: "a@example.com", subject: "Test message" } } });
  assert.equal(create.statusCode, 201); const created = create.json().job;
  assert.ok(["queued", "processing", "completed"].includes(created.status));
  await queue.drain();
  const get = await app.inject({ method: "GET", url: `/jobs/${created.id}` }); assert.equal(get.statusCode, 200); assert.equal(get.json().job.status, "completed");
});

test("fails an invalid send-email payload", async t => {
  const { app, queue } = testApp(); t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "send-email", payload: { to: "not-an-email" } } });
  assert.equal(create.statusCode, 201);
  await queue.drain();
  const job = (await app.inject({ method: "GET", url: `/jobs/${create.json().job.id}` })).json().job;
  assert.equal(job.status, "failed");
  assert.match(job.lastError, /send-email payload\.to must be a valid email address/);
});

test("retries transient failures with exponential backoff and completes", async t => {
  const store = new TestJobStore();
  let attempts = 0;
  const { app, queue } = buildApp({
    store,
    retryBaseDelayMs: 10,
    handlers: {
      "retry-job": async () => {
        attempts++;
        if (attempts < 4) throw new Error(`temporary failure ${attempts}`);
      },
    },
  });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });

  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "retry-job", maxAttempts: 4 } });
  await queue.drain();
  const job = (await app.inject({ method: "GET", url: `/jobs/${create.json().job.id}` })).json().job;
  assert.equal(job.status, "completed");
  assert.equal(job.attempts, 4);
  assert.deepEqual(store.retrySchedules.map((retry) => retry.attempts), [1, 2, 3]);
  const delays = store.retrySchedules.map((retry) => retry.delayMs);
  assert.ok(delays[0] >= 10 && delays[0] < 30);
  assert.ok(delays[1] >= 20 && delays[1] < 40);
  assert.ok(delays[2] >= 40 && delays[2] < 60);
});

test("eventually fails after maxAttempts and preserves the last error", async t => {
  const store = new TestJobStore();
  const { app, queue } = buildApp({
    store,
    retryBaseDelayMs: 1,
    handlers: { "permanent-job": async () => { throw new Error("permanent failure"); } },
  });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });

  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "permanent-job", maxAttempts: 3 } });
  await queue.drain();
  const job = (await app.inject({ method: "GET", url: `/jobs/${create.json().job.id}` })).json().job;
  assert.equal(job.status, "failed");
  assert.equal(job.attempts, 3);
  assert.equal(job.lastError, "permanent failure");
});

test("adds request IDs, consistent errors, metrics, and pagination", async t => {
  const { app, queue } = testApp(); t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  const invalid = await app.inject({ method: "POST", url: "/jobs", headers: { "x-request-id": "request-test-1" }, payload: {} });
  assert.equal(invalid.statusCode, 400);
  assert.equal(invalid.headers["x-request-id"], "request-test-1");
  assert.deepEqual(invalid.json().error, { code: "INVALID_JOB", message: "Job name is required", requestId: "request-test-1" });

  await app.inject({ method: "POST", url: "/jobs", payload: { name: "page-job-1" } });
  await app.inject({ method: "POST", url: "/jobs", payload: { name: "page-job-2" } });
  await queue.drain();
  const page = await app.inject({ method: "GET", url: "/jobs?status=failed&page=2&limit=1" });
  assert.equal(page.statusCode, 200);
  assert.equal(page.json().page, 2);
  assert.equal(page.json().pageSize, 1);
  assert.equal(page.json().total, 2);
  const metrics = await app.inject({ method: "GET", url: "/metrics" });
  assert.equal(metrics.statusCode, 200);
  assert.ok(metrics.json().submitted >= 2);
});

test("reports database-aware readiness", async t => {
  const { app, queue } = buildApp({ store: new TestJobStore(false) });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  const response = await app.inject({ method: "GET", url: "/ready" });
  assert.equal(response.statusCode, 503);
  assert.equal(response.json().error.code, "DATABASE_NOT_READY");
});

test("cancellation wins a race with an in-flight completion", async t => {
  const store = new TestJobStore();
  let started!: () => void;
  let release!: () => void;
  const startedPromise = new Promise<void>((resolve) => { started = resolve; });
  const releasePromise = new Promise<void>((resolve) => { release = resolve; });
  const { app, queue } = buildApp({
    store,
    handlers: { "slow-job": async () => { started(); await releasePromise; } },
  });
  t.after(async () => { queue.stop(); release(); await queue.drain(); await app.close(); });
  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "slow-job" } });
  await startedPromise;
  const cancelled = await app.inject({ method: "POST", url: `/jobs/${create.json().job.id}/cancel` });
  assert.equal(cancelled.statusCode, 200);
  release();
  await queue.drain();
  const result = await app.inject({ method: "GET", url: `/jobs/${create.json().job.id}` });
  assert.equal(result.json().job.status, "cancelled");
});

test("rate limits requests without leaking details", async t => {
  const { app, queue } = buildApp({ store: new TestJobStore(), rateLimitMax: 1, rateLimitWindowMs: 60_000 });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  assert.equal((await app.inject({ method: "GET", url: "/health" })).statusCode, 200);
  const limited = await app.inject({ method: "GET", url: "/health" });
  assert.equal(limited.statusCode, 429);
  assert.equal(limited.json().error.code, "RATE_LIMITED");
});

test("a delayed retry does not block another eligible job", async t => {
  const store = new TestJobStore();
  let retryAttempts = 0;
  let firstFailure!: () => void;
  const failed = new Promise<void>((resolve) => { firstFailure = resolve; });
  const events: string[] = [];
  const { app, queue } = buildApp({
    store,
    concurrency: 1,
    retryBaseDelayMs: 10,
    handlers: {
      "retry-job": async () => {
        retryAttempts++;
        events.push(`retry-${retryAttempts}`);
        if (retryAttempts === 1) {
          firstFailure();
          throw new Error("temporary failure");
        }
      },
      "other-job": async () => { events.push("other"); },
    },
  });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });

  await app.inject({ method: "POST", url: "/jobs", payload: { name: "retry-job" } });
  await failed;
  await new Promise<void>((resolve) => setImmediate(resolve));
  await app.inject({ method: "POST", url: "/jobs", payload: { name: "other-job" } });
  await queue.drain();
  assert.deepEqual(events.slice(0, 2), ["retry-1", "other"]);
});

test("rejects invalid input and missing jobs", async t => {
  const { app, queue } = testApp(); t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  assert.equal((await app.inject({ method: "POST", url: "/jobs", payload: {} })).statusCode, 400);
  assert.equal((await app.inject({ method: "GET", url: "/jobs/nope" })).statusCode, 404);
});

test("fails clearly when no handler is registered", async t => {
  const { app, queue } = testApp(); t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });
  const create = await app.inject({ method: "POST", url: "/jobs", payload: { name: "unknown-job" } });
  assert.equal(create.statusCode, 201);
  await queue.drain();
  const job = (await app.inject({ method: "GET", url: `/jobs/${create.json().job.id}` })).json().job;
  assert.equal(job.status, "failed");
  assert.match(job.lastError, /No handler registered/);
});

test("requeues an in-flight failure during shutdown", async t => {
  const store = new TestJobStore();
  let started!: () => void;
  let release!: () => void;
  const handlerStarted = new Promise<void>((resolve) => { started = resolve; });
  const handlerRelease = new Promise<void>((resolve) => { release = resolve; });
  const { app, queue } = buildApp({
    store,
    handlers: {
      "shutdown-job": async () => {
        started();
        await handlerRelease;
        throw new Error("temporary failure");
      },
    },
  });
  t.after(async () => { queue.stop(); await queue.drain(); await app.close(); });

  await app.inject({ method: "POST", url: "/jobs", payload: { name: "shutdown-job" } });
  await handlerStarted;
  queue.stop();
  release();
  await queue.drain();

  const queued = await store.list("queued", 10);
  assert.equal(queued.jobs.length, 1);
  assert.equal(queued.jobs[0].lastError, "temporary failure");
});
