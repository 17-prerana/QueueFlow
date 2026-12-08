import Fastify, { type FastifyInstance } from "fastify";
import { randomUUID } from "node:crypto";

export type JobStatus = "queued" | "processing" | "completed" | "failed" | "cancelled";
export type Job = {
  id: string;
  name: string;
  payload: unknown;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  createdAt: string;
  startedAt?: string;
  completedAt?: string;
  failedAt?: string;
  lastError?: string;
  availableAt?: string;
  cancelledAt?: string;
  deadLetteredAt?: string;
};

export type JobHandler = (job: Job) => Promise<void>;
export type HandlerRegistry = Readonly<Record<string, JobHandler>>;

export type QueueMetrics = {
  submitted: number;
  claimed: number;
  completed: number;
  failed: number;
  retried: number;
  cancelled: number;
  deadLettered: number;
  activeJobs: number;
  workerErrors: number;
};

type AppLogger = { info: (obj: unknown, message?: string) => void; error: (obj: unknown, message?: string) => void; warn: (obj: unknown, message?: string) => void };

function createMetrics(): QueueMetrics {
  return { submitted: 0, claimed: 0, completed: 0, failed: 0, retried: 0, cancelled: 0, deadLettered: 0, activeJobs: 0, workerErrors: 0 };
}

export type AppConfig = {
  databaseUrl: string;
  port: number;
  host: string;
  workerConcurrency: number;
  rateLimitMax: number;
  rateLimitWindowMs: number;
};

function parsePositiveInteger(value: string | undefined, name: string, fallback: number): number {
  const raw = value === undefined ? String(fallback) : value.trim();
  if (!/^\d+$/.test(raw)) throw new Error(`Configuration error: ${name} must be a positive integer`);
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new Error(`Configuration error: ${name} must be a positive integer`);
  return parsed;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  const databaseUrl = env.DATABASE_URL?.trim();
  if (!databaseUrl) {
    throw new Error("Configuration error: DATABASE_URL is required and must be a PostgreSQL connection string");
  }

  try {
    const parsed = new URL(databaseUrl);
    if (!["postgres:", "postgresql:"].includes(parsed.protocol) || !parsed.hostname) throw new Error();
  } catch {
    throw new Error("Configuration error: DATABASE_URL must be a valid PostgreSQL connection string");
  }

  const rawPort = env.PORT === undefined ? "3000" : env.PORT.trim();
  if (!/^\d+$/.test(rawPort)) {
    throw new Error("Configuration error: PORT must be an integer between 1 and 65535");
  }
  const port = Number(rawPort);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65535) {
    throw new Error("Configuration error: PORT must be an integer between 1 and 65535");
  }

  const host = env.HOST === undefined ? "0.0.0.0" : env.HOST.trim();
  if (!host) {
    throw new Error("Configuration error: HOST must be a non-empty host name or address");
  }

  return {
    databaseUrl,
    port,
    host,
    workerConcurrency: parsePositiveInteger(env.WORKER_CONCURRENCY, "WORKER_CONCURRENCY", 4),
    rateLimitMax: parsePositiveInteger(env.RATE_LIMIT_MAX, "RATE_LIMIT_MAX", 100),
    rateLimitWindowMs: parsePositiveInteger(env.RATE_LIMIT_WINDOW_MS, "RATE_LIMIT_WINDOW_MS", 60_000),
  };
}

const defaultHandlers: HandlerRegistry = {
  "send-email": async (job) => {
    const payload = job.payload;
    if (typeof payload !== "object" || payload === null) {
      throw new Error("send-email payload must be an object");
    }

    const { to, subject } = payload as { to?: unknown; subject?: unknown };
    if (typeof to !== "string" || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to.trim())) {
      throw new Error("send-email payload.to must be a valid email address");
    }
    if (typeof subject !== "string" || !subject.trim()) {
      throw new Error("send-email payload.subject must be a non-empty string");
    }

    // Simulate processing without sending an external email.
  },
};

export interface JobStore {
  create(job: Job): Promise<void>;
  get(id: string): Promise<Job | undefined>;
  list(status: JobStatus | undefined, limit: number, offset?: number, name?: string, deadLettered?: boolean): Promise<{ jobs: Job[]; total: number }>;
  claim(limit: number, workerId: string, leaseMs: number): Promise<Job[]>;
  complete(job: Job, workerId: string): Promise<boolean>;
  retry(job: Job, availableAt: Date, workerId: string): Promise<void>;
  fail(job: Job, workerId: string, deadLettered?: boolean): Promise<void>;
  cancel(id: string): Promise<Job | undefined>;
  ready(): Promise<boolean>;
  close(): Promise<void>;
}

type CreateJobInput = { name: string; payload: unknown; maxAttempts?: number };

function createJob(input: CreateJobInput): Job {
  return {
    id: randomUUID(),
    name: input.name.trim(),
    payload: input.payload,
    status: "queued",
    attempts: 0,
    maxAttempts: input.maxAttempts ?? 3,
    createdAt: new Date().toISOString(),
  };
}

type PgPool = {
  query<T = Record<string, unknown>>(text: string, values?: unknown[]): Promise<{ rows: T[]; rowCount?: number }>;
  end(): Promise<void>;
};

type PgRow = {
  id: string;
  name: string;
  payload: unknown;
  status: JobStatus;
  attempts: number;
  max_attempts: number;
  created_at: Date | string;
  started_at: Date | string | null;
  completed_at: Date | string | null;
  failed_at: Date | string | null;
  last_error: string | null;
  available_at: Date | string;
  cancelled_at: Date | string | null;
  dead_lettered_at: Date | string | null;
};

function toJob(row: PgRow): Job {
  return {
    id: row.id,
    name: row.name,
    payload: row.payload,
    status: row.status,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    createdAt: new Date(row.created_at).toISOString(),
    startedAt: row.started_at ? new Date(row.started_at).toISOString() : undefined,
    completedAt: row.completed_at ? new Date(row.completed_at).toISOString() : undefined,
    failedAt: row.failed_at ? new Date(row.failed_at).toISOString() : undefined,
    lastError: row.last_error ?? undefined,
    availableAt: new Date(row.available_at).toISOString(),
    cancelledAt: row.cancelled_at ? new Date(row.cancelled_at).toISOString() : undefined,
    deadLetteredAt: row.dead_lettered_at ? new Date(row.dead_lettered_at).toISOString() : undefined,
  };
}

export function createPostgresJobStore(databaseUrl: string): JobStore {
  // pg is loaded here so tests can inject a store without requiring PostgreSQL locally.
  const { Pool } = require("pg") as { Pool: new (options: { connectionString: string }) => PgPool };
  const pool = new Pool({ connectionString: databaseUrl });
  let closePromise: Promise<void> | undefined;

  return {
    async create(job) {
      await pool.query(
        `INSERT INTO jobs (id, name, payload, status, attempts, max_attempts, created_at, available_at)
         VALUES ($1, $2, $3::jsonb, 'queued', $4, $5, $6, $6)`,
        [job.id, job.name, JSON.stringify(job.payload), job.attempts, job.maxAttempts, job.createdAt],
      );
    },
    async get(id) {
      const result = await pool.query<PgRow>("SELECT * FROM jobs WHERE id = $1", [id]);
      return result.rows[0] ? toJob(result.rows[0]) : undefined;
    },
    async list(status, limit, offset = 0, name, deadLettered) {
      const conditions: string[] = [];
      const values: unknown[] = [];
      const add = (value: unknown) => { values.push(value); return `$${values.length}`; };
      if (status) conditions.push(`status = ${add(status)}`);
      if (name) conditions.push(`name = ${add(name)}`);
      if (deadLettered !== undefined) conditions.push(`dead_lettered_at IS ${deadLettered ? "NOT " : ""}NULL`);
      const where = conditions.length ? ` WHERE ${conditions.join(" AND ")}` : "";
      const limitParam = add(limit);
      const offsetParam = add(offset);
      const result = await pool.query<PgRow & { total_count: number }>(
        `SELECT jobs.*, COUNT(*) OVER()::int AS total_count FROM jobs${where} ORDER BY created_at DESC LIMIT ${limitParam} OFFSET ${offsetParam}`,
        [...values],
      );
      return { jobs: result.rows.map(toJob), total: result.rows[0]?.total_count ?? 0 };
    },
    async claim(limit, workerId, leaseMs) {
      const result = await pool.query<PgRow>(
        `WITH candidates AS (
           SELECT id FROM jobs
           WHERE ((status = 'queued' AND available_at <= NOW())
              OR (status = 'processing' AND locked_until < NOW()))
             AND cancelled_at IS NULL AND dead_lettered_at IS NULL
           ORDER BY available_at, created_at
           FOR UPDATE SKIP LOCKED
           LIMIT $1
         )
         UPDATE jobs AS jobs
         SET status = 'processing',
             attempts = jobs.attempts + 1,
             started_at = COALESCE(jobs.started_at, NOW()),
             locked_by = $2,
             locked_until = NOW() + ($3 * INTERVAL '1 millisecond')
         FROM candidates
         WHERE jobs.id = candidates.id
         RETURNING jobs.*`,
        [limit, workerId, leaseMs],
      );
      return result.rows.map(toJob);
    },
    async complete(job, workerId) {
      const result = await pool.query(
        `UPDATE jobs SET status = 'completed', completed_at = NOW(),
         locked_by = NULL, locked_until = NULL, last_error = NULL
         WHERE id = $1 AND status = 'processing' AND locked_by = $2`,
        [job.id, workerId],
      );
      return (result.rowCount ?? 0) > 0;
    },
    async retry(job, availableAt, workerId) {
      await pool.query(
        `UPDATE jobs SET status = 'queued', available_at = $2,
         locked_by = NULL, locked_until = NULL, last_error = $3
         WHERE id = $1 AND status = 'processing' AND locked_by = $4`,
        [job.id, availableAt, job.lastError ?? "Job failed", workerId],
      );
    },
    async fail(job, workerId, deadLettered = false) {
      await pool.query(
        `UPDATE jobs SET status = 'failed', failed_at = NOW(),
         locked_by = NULL, locked_until = NULL, last_error = $2,
         dead_lettered_at = CASE WHEN $4 THEN NOW() ELSE dead_lettered_at END
         WHERE id = $1 AND status = 'processing' AND locked_by = $3 AND cancelled_at IS NULL`,
        [job.id, job.lastError ?? "Job failed", workerId, deadLettered],
      );
    },
    async cancel(id) {
      const result = await pool.query<PgRow>(
        `UPDATE jobs SET status = 'cancelled', cancelled_at = NOW(), locked_by = NULL, locked_until = NULL
         WHERE id = $1 AND status IN ('queued', 'processing') AND cancelled_at IS NULL
         RETURNING *`,
        [id],
      );
      return result.rows[0] ? toJob(result.rows[0]) : undefined;
    },
    async ready() {
      await pool.query("SELECT 1");
      return true;
    },
    close: () => closePromise ??= pool.end(),
  };
}

class Worker {
  private running = false;
  private active = 0;
  private outstanding = 0;
  private wakeResolver: (() => void) | undefined;
  private drainResolvers: Array<() => void> = [];

  constructor(
    private readonly store: JobStore,
    private readonly handlers: HandlerRegistry,
    private readonly workerId: string = randomUUID(),
    private readonly concurrency = 4,
    private readonly leaseMs = 30_000,
    private readonly retryBaseDelayMs = 100,
    private readonly metrics: QueueMetrics = createMetrics(),
    private readonly logger?: AppLogger,
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    void this.loop();
  }

  async enqueue(job: Job): Promise<void> {
    this.outstanding++;
    this.metrics.submitted++;
    try {
      await this.store.create(job);
    } catch (error) {
      this.outstanding--;
      throw error;
    }
    this.wakeResolver?.();
    this.wakeResolver = undefined;
  }

  stop(): void {
    this.running = false;
    this.wakeResolver?.();
    this.wakeResolver = undefined;
  }

  async close(): Promise<void> {
    this.stop();
    await this.drain();
    await this.store.close();
  }

  async drain(timeoutMs = 10_000): Promise<void> {
    if (this.outstanding === 0 && this.active === 0) return;
    await new Promise<void>((resolve) => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        const index = this.drainResolvers.indexOf(finish);
        if (index >= 0) this.drainResolvers.splice(index, 1);
        resolve();
      };
      const timer = setTimeout(finish, timeoutMs);
      this.drainResolvers.push(finish);
    });
  }

  private async loop(): Promise<void> {
    while (this.running) {
      try {
        const jobs = await this.store.claim(Math.max(1, this.concurrency - this.active), this.workerId, this.leaseMs);
        for (const job of jobs) {
          this.active++;
          this.metrics.claimed++;
          this.metrics.activeJobs++;
          void this.process(job)
            .then((finished) => { if (finished) this.outstanding--; })
            .catch((error) => { this.metrics.workerErrors++; this.logger?.error({ err: error, jobId: job.id }, "Queue job error"); this.outstanding--; })
            .finally(() => {
              this.active--;
              this.metrics.activeJobs--;
              if (this.outstanding === 0 && this.active === 0) this.drainResolvers.splice(0).forEach((resolve) => resolve());
            });
        }
        if (jobs.length === 0) await this.waitForWork();
      } catch (error) {
        this.metrics.workerErrors++;
        this.logger?.error({ err: error }, "Queue worker error");
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
  }

  private async process(job: Job): Promise<boolean> {
    const handler = this.handlers[job.name];
    if (!handler) {
      job.lastError = `No handler registered for job '${job.name}'`;
      await this.store.fail(job, this.workerId);
      this.metrics.failed++;
      return true;
    }
    try {
      await handler(job);
      if (await this.store.complete(job, this.workerId)) this.metrics.completed++;
    } catch (error) {
      job.lastError = error instanceof Error ? error.message : String(error);
      if (job.attempts < job.maxAttempts) {
        const delayMs = 2 ** (job.attempts - 1) * this.retryBaseDelayMs;
        await this.store.retry(job, new Date(Date.now() + delayMs), this.workerId);
        this.metrics.retried++;
        this.wakeResolver?.();
        this.wakeResolver = undefined;
        // A stopped worker leaves the job queued for a future worker, so this
        // attempt is complete from this worker's point of view.
        return !this.running;
      } else {
        await this.store.fail(job, this.workerId, true);
        this.metrics.failed++;
        this.metrics.deadLettered++;
      }
    }
    return true;
  }

  private async waitForWork(): Promise<void> {
    await Promise.race([
      new Promise<void>((resolve) => { this.wakeResolver = resolve; }),
      new Promise<void>((resolve) => setTimeout(resolve, 250)),
    ]);
    this.wakeResolver = undefined;
  }
}

type CreateJobBody = { name?: unknown; payload?: unknown; maxAttempts?: unknown };
class AppError extends Error {
  constructor(readonly statusCode: number, readonly code: string, message: string) { super(message); }
}

type BuildAppOptions = {
  store?: JobStore;
  databaseUrl?: string;
  handlers?: HandlerRegistry;
  workerId?: string;
  concurrency?: number;
  leaseMs?: number;
  retryBaseDelayMs?: number;
  logger?: boolean;
  rateLimitMax?: number;
  rateLimitWindowMs?: number;
};

function publicJob(job: Job): Omit<Job, "availableAt"> {
  const { availableAt: _availableAt, ...result } = job;
  return result;
}

export function buildApp(options: BuildAppOptions = {}): { app: FastifyInstance; queue: Worker } {
  const store = options.store ?? createPostgresJobStore(options.databaseUrl ?? loadConfig().databaseUrl);
  const metrics = createMetrics();
  const app = Fastify({
    logger: options.logger ?? false,
    requestIdHeader: "x-request-id",
    genReqId: () => randomUUID(),
    bodyLimit: 1_048_576,
  });
  const logger = app.log as unknown as AppLogger;
  const queue = new Worker(
    store,
    options.handlers ?? defaultHandlers,
    options.workerId,
    options.concurrency,
    options.leaseMs,
    options.retryBaseDelayMs,
    metrics,
    logger,
  );
  const rateLimitMax = options.rateLimitMax ?? 100;
  const rateLimitWindowMs = options.rateLimitWindowMs ?? 60_000;
  const rateBuckets = new Map<string, { count: number; resetAt: number }>();
  app.addHook("onRequest", async (request, reply) => {
    const now = Date.now();
    const current = rateBuckets.get(request.ip);
    const bucket = !current || current.resetAt <= now ? { count: 0, resetAt: now + rateLimitWindowMs } : current;
    bucket.count++;
    rateBuckets.set(request.ip, bucket);
    if (bucket.count > rateLimitMax) {
      reply.header("Retry-After", Math.ceil((bucket.resetAt - now) / 1000));
      throw new AppError(429, "RATE_LIMITED", "Too many requests; try again later");
    }
  });
  app.addHook("onSend", async (request, reply) => {
    reply.header("x-request-id", request.id);
    reply.header("x-content-type-options", "nosniff");
    reply.header("x-frame-options", "DENY");
  });
  app.setErrorHandler((error, request, reply) => {
    const frameworkStatus = typeof (error as { statusCode?: unknown }).statusCode === "number"
      ? (error as { statusCode: number }).statusCode : undefined;
    const statusCode = error instanceof AppError ? error.statusCode : (frameworkStatus && frameworkStatus >= 400 && frameworkStatus < 500 ? frameworkStatus : 500);
    const code = error instanceof AppError ? error.code : (statusCode < 500 ? "HTTP_ERROR" : "INTERNAL_ERROR");
    const message = error instanceof AppError
      ? error.message
      : statusCode === 404 ? "Route not found" : statusCode < 500 ? "Request could not be processed" : "Internal server error";
    if (statusCode >= 500) request.log.error({ err: error, requestId: request.id }, "Request failed");
    else request.log.warn({ requestId: request.id, code }, "Request rejected");
    return reply.status(statusCode).send({ error: { code, message, requestId: request.id } });
  });
  queue.start();
  app.addHook("onClose", async () => { await queue.close(); });

  app.get("/health", async () => ({ status: "healthy", project: "QueueFlow" }));
  app.get("/ready", async (_request, reply) => {
    try {
      if (!(await store.ready())) throw new Error("database not ready");
      return { status: "ready" };
    } catch {
      throw new AppError(503, "DATABASE_NOT_READY", "Database is not ready");
    }
  });
  app.get("/metrics", async () => ({ ...metrics }));
  app.post<{ Body: CreateJobBody }>("/jobs", async (request, reply) => {
    const body = request.body ?? {};
    if (typeof body.name !== "string" || !body.name.trim()) throw new AppError(400, "INVALID_JOB", "Job name is required");
    if (body.name.trim().length > 100) throw new AppError(400, "INVALID_JOB", "Job name must be 100 characters or fewer");
    if (body.maxAttempts !== undefined && (!Number.isInteger(body.maxAttempts) || (body.maxAttempts as number) < 1 || (body.maxAttempts as number) > 10)) {
      throw new AppError(400, "INVALID_JOB", "maxAttempts must be an integer between 1 and 10");
    }
    const job = createJob({ name: body.name, payload: body.payload ?? {}, maxAttempts: body.maxAttempts as number | undefined });
    await queue.enqueue(job);
    return reply.code(201).send({ job: publicJob(job) });
  });
  const listJobs = async (request: { query: { status?: string; limit?: string; page?: string; name?: string; deadLettered?: string } }, reply: any) => {
    const limit = request.query.limit === undefined ? 50 : Number(request.query.limit);
    const page = request.query.page === undefined ? 1 : Number(request.query.page);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw new AppError(400, "INVALID_QUERY", "limit must be an integer between 1 and 100");
    if (!Number.isInteger(page) || page < 1) throw new AppError(400, "INVALID_QUERY", "page must be a positive integer");
    const allowed = new Set<JobStatus>(["queued", "processing", "completed", "failed", "cancelled"]);
    if (request.query.status && !allowed.has(request.query.status as JobStatus)) throw new AppError(400, "INVALID_QUERY", "invalid status");
    if (request.query.deadLettered && !["true", "false"].includes(request.query.deadLettered)) throw new AppError(400, "INVALID_QUERY", "deadLettered must be true or false");
    const result = await store.list(request.query.status as JobStatus | undefined, limit, (page - 1) * limit, request.query.name, request.query.deadLettered === undefined ? undefined : request.query.deadLettered === "true");
    return { total: result.total, page, pageSize: limit, jobs: result.jobs.map(publicJob) };
  };
  app.get("/jobs", async (request) => listJobs(request as any, undefined));
  app.get("/jobs/dead-letter", async (request: any) => listJobs({ query: { ...request.query, deadLettered: "true" } }, undefined));
  app.post<{ Params: { id: string } }>("/jobs/:id/cancel", async (request, reply) => {
    const existing = await store.get(request.params.id);
    if (!existing) throw new AppError(404, "JOB_NOT_FOUND", "Job not found");
    if (!["queued", "processing"].includes(existing.status)) throw new AppError(409, "JOB_NOT_CANCELLABLE", "Job is no longer cancellable");
    const cancelled = await store.cancel(request.params.id);
    if (!cancelled) throw new AppError(409, "JOB_CANCEL_RACE", "Job could not be cancelled because its state changed");
    metrics.cancelled++;
    return { job: publicJob(cancelled) };
  });
  app.get<{ Params: { id: string } }>("/jobs/:id", async (request, reply) => {
    const job = await store.get(request.params.id);
    if (!job) throw new AppError(404, "JOB_NOT_FOUND", "Job not found");
    return { job: publicJob(job) };
  });
  return { app, queue };
}

async function start(): Promise<void> {
  const config = loadConfig();
  const { app, queue } = buildApp({
    databaseUrl: config.databaseUrl,
    concurrency: config.workerConcurrency,
    logger: true,
    rateLimitMax: config.rateLimitMax,
    rateLimitWindowMs: config.rateLimitWindowMs,
  });
  await app.listen({ port: config.port, host: config.host });
  app.log.info(`QueueFlow running on port ${config.port}`);
  const shutdown = async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); };
  process.once("SIGTERM", () => void shutdown());
  process.once("SIGINT", () => void shutdown());
}

const isServerEntryPoint = /\/server\.(ts|js)$/.test(process.argv[1]?.replaceAll("\\", "/") ?? "");
if (isServerEntryPoint) start().catch((error) => { console.error(error); process.exitCode = 1; });
