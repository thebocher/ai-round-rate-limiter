import type { Decision, Job, Policy, Rejection, ScheduleRequest, Scheduler } from './contracts.ts';
import type { Store } from './store.ts';

export class ExerciseNotImplemented extends Error {
  constructor() {
    super('Implement createScheduler in src/scheduler.ts, using the contract in README.md.');
  }
}

export function createScheduler({ store, now, policy }: {
  store: Store;
  now: () => number;
  policy: Policy;
}): Scheduler {
  const { limit, windowMs } = policy;
  const windowStart = (t: number) => Math.floor(t / windowMs) * windowMs;

  const used = (key: string, t: number) => {
    const u = store.usage(key);
    return u && u.windowStart === windowStart(t) ? u.used : 0;
  };
  const charge = (key: string, t: number, n: number) => store.setUsage(key, windowStart(t), used(key, t) + n);
  const retryAfter = (t: number) => windowStart(t) + windowMs - t;

  const logAllowed = (id: string, key: string, at: number) => store.log({ id, key, at, allowed: true });
  const logDenied = (id: string, key: string, at: number, reason: Rejection, retryAfterMs?: number) =>
    store.log({ id, key, at, allowed: false, reason, ...(retryAfterMs === undefined ? {} : { retryAfterMs }) });

  const validGraph = (req: ScheduleRequest): boolean => {
    const subtasks = req.subtasks ?? [];
    const ids = new Set<string>([req.id]);
    for (const s of subtasks) {
      if (ids.has(s.id)) return false;
      ids.add(s.id);
    }
    const indegree = new Map<string, number>();
    const dependents = new Map<string, string[]>();
    for (const s of subtasks) {
      const deps = new Set(s.runAfter ?? []);
      for (const d of deps) {
        if (d === s.id || d === req.id || !ids.has(d)) return false;
        (dependents.get(d) ?? dependents.set(d, []).get(d)!).push(s.id);
      }
      indegree.set(s.id, deps.size);
    }
    const queue = [...indegree].filter(([, n]) => n === 0).map(([id]) => id);
    let seen = 0;
    while (queue.length) {
      const id = queue.pop()!;
      seen++;
      for (const next of dependents.get(id) ?? []) {
        const n = indegree.get(next)! - 1;
        indegree.set(next, n);
        if (n === 0) queue.push(next);
      }
    }
    return seen === subtasks.length;
  };

  const admitRoot = (req: ScheduleRequest, t: number): Decision => {
    const reject = (reason: Rejection, retryAfterMs?: number): Decision => {
      logDenied(req.id, req.key, t, reason, retryAfterMs);
      return retryAfterMs === undefined ? { allowed: false, reason } : { allowed: false, reason, retryAfterMs };
    };
    if (!validGraph(req)) return reject('invalid_graph');
    const subtasks = req.subtasks ?? [];
    if ([req.id, ...subtasks.map(s => s.id)].some(id => store.job(id))) return reject('duplicate_id');
    const cost = req.cost ?? 1;
    if (cost > limit) return reject('cost_exceeds_limit');
    if (used(req.key, t) + cost > limit) return reject('quota_exceeded', retryAfter(t));

    store.insert({ id: req.id, key: req.key, priority: req.priority, cost, parentId: null, runAfter: [], status: 'running', runAt: t, retryAt: null });
    for (const s of subtasks) {
      store.insert({ id: s.id, key: req.key, priority: req.priority, cost: 1, parentId: req.id, runAfter: [...new Set(s.runAfter ?? [])], status: 'waiting', runAt: null, retryAt: null });
    }
    charge(req.key, t, cost);
    logAllowed(req.id, req.key, t);
    return { allowed: true, runAt: t };
  };

  const eligible = (job: Job) => {
    if (job.parentId === null) return false;
    return [job.parentId, ...job.runAfter].every(id => store.job(id)?.status === 'completed');
  };

  // pending() is already ordered by priority DESC, insertion order ASC.
  const drain = (t: number) => {
    for (const job of store.pending(t)) {
      if (!eligible(job)) continue;
      if (used(job.key, t) + job.cost <= limit) {
        store.update(job.id, 'running', t, null);
        charge(job.key, t, job.cost);
        logAllowed(job.id, job.key, t);
      } else {
        store.update(job.id, 'delayed', null, windowStart(t) + windowMs);
        if (job.status === 'waiting') logDenied(job.id, job.key, t, 'quota_exceeded', retryAfter(t));
      }
    }
  };

  const scheduleBatch = async (requests: ScheduleRequest[]): Promise<Decision[]> => {
    const t = now();
    const order = requests.map((req, i) => ({ req, i })).sort((a, b) => b.req.priority - a.req.priority || a.i - b.i);
    const out: Decision[] = new Array(requests.length);
    store.transaction(() => {
      for (const { req, i } of order) out[i] = admitRoot(req, t);
    });
    return out;
  };

  return {
    scheduleBatch,
    schedule: async request => (await scheduleBatch([request]))[0],
    complete: async id => {
      const t = now();
      store.transaction(() => {
        const job = store.job(id);
        if (!job || job.status !== 'running') return;
        store.update(id, 'completed', job.runAt, null);
        drain(t);
      });
    },
    tick: async () => {
      const t = now();
      store.transaction(() => drain(t));
    },
  };
}
