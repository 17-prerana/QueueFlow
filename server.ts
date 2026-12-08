import Fastify, { type FastifyInstance } from "fastify";
import { randomUUID } from "node:crypto";

export type JobStatus = "queued" | "processing" | "completed" | "failed";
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
};

export type JobHandler = (job: Job) => Promise<void>;
export type HandlerRegistry = Readonly<Record<string, JobHandler>>;

export type AppConfig = {
  databaseUrl: string;
  port: number;
  host: string;
};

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

  return { databaseUrl, port, host };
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
  list(status: JobStatus | undefined, limit: number): Promise<Job[]>;
  claim(limit: number, workerId: string, leaseMs: number): Promise<Job[]>;
  complete(job: Job, workerId: string): Promise<void>;
  retry(job: Job, availableAt: Date, workerId: string): Promise<void>;
  fail(job: Job, workerId: string): Promise<void>;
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
  query<T = Record<string, unknown>>(text: string, values?: unknown[]): Promise<{ rows: T[] }>;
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
    async list(status, limit) {
      const result = status
        ? await pool.query<PgRow>("SELECT * FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2", [status, limit])
        : await pool.query<PgRow>("SELECT * FROM jobs ORDER BY created_at DESC LIMIT $1", [limit]);
      return result.rows.map(toJob);
    },
    async claim(limit, workerId, leaseMs) {
      const result = await pool.query<PgRow>(
        `WITH candidates AS (
           SELECT id FROM jobs
           WHERE (status = 'queued' AND available_at <= NOW())
              OR (status = 'processing' AND locked_until < NOW())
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
      await pool.query(
        `UPDATE jobs SET status = 'completed', completed_at = NOW(),
         locked_by = NULL, locked_until = NULL, last_error = NULL
         WHERE id = $1 AND status = 'processing' AND locked_by = $2`,
        [job.id, workerId],
      );
    },
    async retry(job, availableAt, workerId) {
      await pool.query(
        `UPDATE jobs SET status = 'queued', available_at = $2,
         locked_by = NULL, locked_until = NULL, last_error = $3
         WHERE id = $1 AND status = 'processing' AND locked_by = $4`,
        [job.id, availableAt, job.lastError ?? "Job failed", workerId],
      );
    },
    async fail(job, workerId) {
      await pool.query(
        `UPDATE jobs SET status = 'failed', failed_at = NOW(),
         locked_by = NULL, locked_until = NULL, last_error = $2
         WHERE id = $1 AND status = 'processing' AND locked_by = $3`,
        [job.id, job.lastError ?? "Job failed", workerId],
      );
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
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    void this.loop();
  }

  async enqueue(job: Job): Promise<void> {
    this.outstanding++;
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
          void this.process(job)
            .then((finished) => { if (finished) this.outstanding--; })
            .catch((error) => { console.error("Queue job error:", error); this.outstanding--; })
            .finally(() => {
              this.active--;
              if (this.outstanding === 0 && this.active === 0) this.drainResolvers.splice(0).forEach((resolve) => resolve());
            });
        }
        if (jobs.length === 0) await this.waitForWork();
      } catch (error) {
        console.error("Queue worker error:", error);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
  }

  private async process(job: Job): Promise<boolean> {
    const handler = this.handlers[job.name];
    if (!handler) {
      job.lastError = `No handler registered for job '${job.name}'`;
      await this.store.fail(job, this.workerId);
      return true;
    }
    try {
      await handler(job);
      await this.store.complete(job, this.workerId);
    } catch (error) {
      job.lastError = error instanceof Error ? error.message : String(error);
      if (job.attempts < job.maxAttempts) {
        const delayMs = 2 ** (job.attempts - 1) * this.retryBaseDelayMs;
        await this.store.retry(job, new Date(Date.now() + delayMs), this.workerId);
        this.wakeResolver?.();
        this.wakeResolver = undefined;
        // A stopped worker leaves the job queued for a future worker, so this
        // attempt is complete from this worker's point of view.
        return !this.running;
      } else {
        await this.store.fail(job, this.workerId);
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
type BuildAppOptions = {
  store?: JobStore;
  databaseUrl?: string;
  handlers?: HandlerRegistry;
  workerId?: string;
  concurrency?: number;
  leaseMs?: number;
  retryBaseDelayMs?: number;
};

function publicJob(job: Job): Omit<Job, "availableAt"> {
  const { availableAt: _availableAt, ...result } = job;
  return result;
}

export function buildApp(options: BuildAppOptions = {}): { app: FastifyInstance; queue: Worker } {
  const store = options.store ?? createPostgresJobStore(options.databaseUrl ?? loadConfig().databaseUrl);
  const queue = new Worker(
    store,
    options.handlers ?? defaultHandlers,
    options.workerId,
    options.concurrency,
    options.leaseMs,
    options.retryBaseDelayMs,
  );
  const app = Fastify({ logger: false });
  queue.start();
  app.addHook("onClose", async () => { await queue.close(); });

  app.get("/health", async () => ({ status: "healthy", project: "QueueFlow" }));
  app.get("/ready", async () => ({ status: "ready" }));
  app.post<{ Body: CreateJobBody }>("/jobs", async (request, reply) => {
    const body = request.body ?? {};
    if (typeof body.name !== "string" || !body.name.trim()) return reply.code(400).send({ error: "Job name is required" });
    if (body.name.trim().length > 100) return reply.code(400).send({ error: "Job name must be 100 characters or fewer" });
    if (body.maxAttempts !== undefined && (!Number.isInteger(body.maxAttempts) || (body.maxAttempts as number) < 1 || (body.maxAttempts as number) > 10)) {
      return reply.code(400).send({ error: "maxAttempts must be an integer between 1 and 10" });
    }
    const job = createJob({ name: body.name, payload: body.payload ?? {}, maxAttempts: body.maxAttempts as number | undefined });
    await queue.enqueue(job);
    return reply.code(201).send({ job: publicJob(job) });
  });
  app.get<{ Querystring: { status?: string; limit?: string } }>("/jobs", async (request, reply) => {
    const limit = request.query.limit === undefined ? 50 : Number(request.query.limit);
    if (!Number.isInteger(limit) || limit < 1 || limit > 100) return reply.code(400).send({ error: "limit must be an integer between 1 and 100" });
    const allowed = new Set<JobStatus>(["queued", "processing", "completed", "failed"]);
    if (request.query.status && !allowed.has(request.query.status as JobStatus)) return reply.code(400).send({ error: "invalid status" });
    const jobs = await store.list(request.query.status as JobStatus | undefined, limit);
    return { total: jobs.length, jobs: jobs.map(publicJob) };
  });
  app.get<{ Params: { id: string } }>("/jobs/:id", async (request, reply) => {
    const job = await store.get(request.params.id);
    if (!job) return reply.code(404).send({ error: "Job not found" });
    return { job: publicJob(job) };
  });
  return { app, queue };
}

async function start(): Promise<void> {
  const config = loadConfig();
  const { app, queue } = buildApp({ databaseUrl: config.databaseUrl });
  await app.listen({ port: config.port, host: config.host });
  app.log.info(`QueueFlow running on port ${config.port}`);
  const shutdown = async () => { queue.stop(); await queue.drain(); await queue.close(); await app.close(); };
  process.once("SIGTERM", () => void shutdown());
  process.once("SIGINT", () => void shutdown());
}

const isServerEntryPoint = /\/server\.(ts|js)$/.test(process.argv[1]?.replaceAll("\\", "/") ?? "");
if (isServerEntryPoint) start().catch((error) => { console.error(error); process.exitCode = 1; });
