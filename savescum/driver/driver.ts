import * as sdk from "@jakubsokolowski/savescum";

const NODES = (
  process.env.RQLITE_NODES ?? "http://rqlite1:4001,http://rqlite2:4001,http://rqlite3:4001"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const WORKER_COUNT = 3;
const ACCOUNT_COUNT = 10;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL = ACCOUNT_COUNT * INITIAL_BALANCE;

interface HttpResp {
  ok: boolean;
  status: number;
  json: Record<string, unknown> | null;
}

interface QueryResult {
  columns?: string[];
  types?: string[];
  values?: unknown[][];
  error?: string;
}

interface ExecResult {
  last_insert_id?: number;
  rows_affected?: number;
  error?: string;
}

async function req(
  baseUrl: string,
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 1000
): Promise<HttpResp> {
  try {
    const res = await fetch(`${baseUrl}${path}`, {
      method,
      headers: body !== undefined ? { "content-type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    let json: Record<string, unknown> | null = null;
    try {
      json = (await res.json()) as Record<string, unknown>;
    } catch {
      json = null;
    }
    return { ok: true, status: res.status, json };
  } catch {
    return { ok: false, status: 0, json: null };
  }
}

async function execSql(
  node: string,
  stmts: unknown[],
  tx = false,
  timeoutMs = 1200
): Promise<{ ok: boolean; results: ExecResult[] }> {
  const path = tx ? "/db/execute?transaction" : "/db/execute";
  const r = await req(node, "POST", path, stmts, timeoutMs);
  if (!r.ok || r.status !== 200 || !r.json || !Array.isArray(r.json.results)) {
    return { ok: false, results: [] };
  }
  const results = r.json.results as ExecResult[];
  if (results.length !== stmts.length) {
    return { ok: false, results };
  }
  if (results.some((entry) => typeof entry.error === "string" && entry.error.length > 0)) {
    return { ok: false, results };
  }
  return { ok: true, results };
}

async function querySql(
  node: string,
  stmts: unknown[],
  level: "strong" | "linearizable",
  timeoutMs = 1200
): Promise<{ ok: boolean; results: QueryResult[] }> {
  const r = await req(node, "POST", `/db/query?level=${level}`, stmts, timeoutMs);
  if (!r.ok || r.status !== 200 || !r.json || !Array.isArray(r.json.results)) {
    return { ok: false, results: [] };
  }
  const results = r.json.results as QueryResult[];
  if (results.length !== stmts.length) {
    return { ok: false, results };
  }
  if (results.some((entry) => typeof entry.error === "string" && entry.error.length > 0)) {
    return { ok: false, results };
  }
  return { ok: true, results };
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for ${NODES.length} rqlite nodes`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    let readyCount = 0;
    let hasLeader = false;
    for (const node of NODES) {
      const r = await req(node, "GET", "/status", undefined, 500);
      if (!r.ok || r.status !== 200 || !r.json) continue;
      const store = r.json.store as Record<string, unknown> | undefined;
      const raft = store?.raft as Record<string, unknown> | undefined;
      const state = String(raft?.state ?? "");
      const leaderAddr = String((store?.leader as Record<string, unknown> | undefined)?.addr ?? "");
      if (state === "Leader" || state === "Follower") {
        readyCount += 1;
      }
      if (state === "Leader" || leaderAddr.length > 0) {
        hasLeader = true;
      }
    }
    if (readyCount === NODES.length && hasLeader) {
      const probe = await querySql(NODES[0], ["SELECT 1"], "strong", 1500);
      if (probe.ok) {
        console.log(`driver: 3-node rqlite cluster healthy attempt=${attempt}`);
        return;
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for 3-node rqlite cluster");
}

async function initSchema(): Promise<void> {
  const initStmts: unknown[] = [
    "CREATE TABLE IF NOT EXISTS ledger (id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS mono (id INTEGER PRIMARY KEY, ver INTEGER NOT NULL, tag TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS accounts (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK(bal >= 0))",
    "CREATE TABLE IF NOT EXISTS locks (slot INTEGER PRIMARY KEY, owner TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS slots (id INTEGER PRIMARY KEY, tag TEXT NOT NULL)",
  ];
  for (let i = 1; i <= ACCOUNT_COUNT; i++) {
    initStmts.push([
      "INSERT OR IGNORE INTO accounts (id, bal) VALUES (?, ?)",
      i,
      INITIAL_BALANCE,
    ]);
  }
  for (let attempt = 1; attempt <= 60; attempt++) {
    const res = await execSql(NODES[attempt % NODES.length], initStmts, true, 3000);
    if (res.ok) {
      console.log(`driver: schema initialized attempt=${attempt}`);
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error("failed to initialize rqlite schema");
}

async function dumpDiag(tag: string): Promise<void> {
  for (const n of NODES) {
    const st = await req(n, "GET", "/status", undefined, 500);
    if (st.ok && st.status === 200 && st.json) {
      const store = st.json.store as Record<string, unknown> | undefined;
      const raft = store?.raft as Record<string, unknown> | undefined;
      console.error(
        `DIAG_RAFT[${tag}] ${n} state=${raft?.state} term=${raft?.term} commit=${raft?.commit_index} applied=${raft?.applied_index} last_snap=${raft?.last_snapshot_index}`
      );
    } else {
      console.error(`DIAG_RAFT[${tag}] ${n} err=${st.status}`);
    }
  }
}

await waitForClusterReady();
await initSchema();
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting 3-node rqlite ${prepared.engine} workload`);

// State trackers (strictly zero false-positive design)
const ackedLedger = new Map<number, { tag: string; node: string }>();
let nextLedgerId = 1;

interface MonoTracker {
  id: number;
  ackedVer: number;
  nextVer: number;
  clean: boolean;
}
let nextMonoId = 1;
const workerMono: MonoTracker[] = Array.from({ length: WORKER_COUNT + 1 }, () => ({
  id: nextMonoId++,
  ackedVer: 0,
  nextVer: 0,
  clean: true,
}));
const allAckedMono = new Map<number, { ackedVer: number; clean: boolean }>();

let nextSlotId = 1;
const liveSlots: Array<{ id: number; tag: string }> = [];
const deletedSlots = new Set<number>();

let nextLockSlot = 1;

function makePayload(seed: number): string {
  // 1-2 KB payload to trigger WAL growth and Raft snapshots rapidly
  const chunk = `p_${seed}_${sdk.randomU32().toString(16)}_`;
  return chunk.repeat(48);
}

async function opLedgerInsert(workerId: number): Promise<void> {
  const id = nextLedgerId++;
  const node = sdk.randomChoice(NODES);
  const tag = `l_${id}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const payload = makePayload(id);
  const res = await execSql(
    node,
    [["INSERT INTO ledger (id, tag, payload) VALUES (?, ?, ?)", id, tag, payload]],
    false,
    1200
  );
  if (res.ok && res.results[0]?.rows_affected === 1) {
    ackedLedger.set(id, { tag, node });
    sdk.reachable("ledger_insert_acked");
    sdk.explore("ledger_count", String(Math.min(40, ackedLedger.size)));
  } else {
    sdk.reachable("ledger_insert_failed");
  }
}

async function opMonoUpdate(workerId: number): Promise<void> {
  const tracker = workerMono[workerId];
  const node = sdk.randomChoice(NODES);
  const nextVer = tracker.nextVer + 1;
  tracker.nextVer = nextVer;
  const tag = `m_${tracker.id}_v${nextVer}_${sdk.randomU32().toString(16)}`;

  let res: { ok: boolean; results: ExecResult[] };
  if (tracker.ackedVer === 0) {
    res = await execSql(
      node,
      [["INSERT INTO mono (id, ver, tag) VALUES (?, ?, ?)", tracker.id, nextVer, tag]],
      false,
      1200
    );
  } else {
    res = await execSql(
      node,
      [
        [
          "UPDATE mono SET ver = ?, tag = ? WHERE id = ? AND ver = ?",
          nextVer,
          tag,
          tracker.id,
          tracker.ackedVer,
        ],
      ],
      false,
      1200
    );
  }

  if (res.ok && res.results[0]?.rows_affected === 1) {
    tracker.ackedVer = nextVer;
    allAckedMono.set(tracker.id, { ackedVer: nextVer, clean: tracker.clean });
    sdk.reachable("mono_update_acked");
    sdk.explore("mono_ver", String(Math.min(25, nextVer)));
  } else {
    // Ambiguous/failed update: stop strict rollback checks on this ID, rotate to a fresh clean ID.
    const existing = allAckedMono.get(tracker.id);
    if (existing) existing.clean = false;
    workerMono[workerId] = {
      id: nextMonoId++,
      ackedVer: 0,
      nextVer: 0,
      clean: true,
    };
    sdk.reachable("mono_update_failed");
  }
}

async function opTransfer(): Promise<void> {
  const from = sdk.randomInt(ACCOUNT_COUNT) + 1;
  let to = sdk.randomInt(ACCOUNT_COUNT) + 1;
  if (to === from) to = (to % ACCOUNT_COUNT) + 1;
  const amt = sdk.randomInt(50) + 1;
  const node = sdk.randomChoice(NODES);
  const res = await execSql(
    node,
    [
      ["UPDATE accounts SET bal = bal - ? WHERE id = ?", amt, from],
      ["UPDATE accounts SET bal = bal + ? WHERE id = ?", amt, to],
    ],
    true,
    1200
  );
  if (res.ok) {
    sdk.reachable("transfer_committed");
  } else {
    sdk.reachable("transfer_aborted");
  }
}

async function opSlotLifecycle(): Promise<void> {
  const node = sdk.randomChoice(NODES);
  const shouldDelete = liveSlots.length > 0 && sdk.randomInt(2) === 0;
  if (!shouldDelete) {
    const id = nextSlotId++;
    const tag = `s_${id}_${sdk.randomU32().toString(16)}`;
    const res = await execSql(
      node,
      [["INSERT INTO slots (id, tag) VALUES (?, ?)", id, tag]],
      false,
      1200
    );
    if (res.ok && res.results[0]?.rows_affected === 1) {
      liveSlots.push({ id, tag });
      sdk.reachable("slot_created");
    }
  } else {
    const idx = sdk.randomInt(liveSlots.length);
    const slot = liveSlots[idx];
    liveSlots.splice(idx, 1);
    const res = await execSql(
      node,
      [["DELETE FROM slots WHERE id = ?", slot.id]],
      false,
      1200
    );
    if (res.ok && res.results[0]?.rows_affected === 1) {
      deletedSlots.add(slot.id);
      sdk.reachable("slot_deleted");
    }
  }
}

async function opLockRace(): Promise<void> {
  const slot = nextLockSlot++;
  const n1 = sdk.randomChoice(NODES);
  const n2 = sdk.randomChoice(NODES);
  const [r1, r2] = await Promise.all([
    execSql(n1, [["INSERT INTO locks (slot, owner) VALUES (?, ?)", slot, "a"]], false, 1000),
    execSql(n2, [["INSERT INTO locks (slot, owner) VALUES (?, ?)", slot, "b"]], false, 1000),
  ]);
  const w1 = r1.ok && r1.results[0]?.rows_affected === 1;
  const w2 = r2.ok && r2.results[0]?.rows_affected === 1;
  const ok = !(w1 && w2);
  sdk.always("rqlite_cas_mutual_exclusion", ok, `slot=${slot}_n1=${n1}_n2=${n2}`);
  if (!ok) {
    console.error(`DEFECT rqlite_cas_mutual_exclusion slot=${slot} both nodes committed!`);
    await dumpDiag("cas");
    await sdk.flush();
  }
  if (w1 || w2) {
    sdk.reachable("lock_race_winner");
  }
}

async function opVerify(): Promise<void> {
  const node = sdk.randomChoice(NODES);
  const level: "strong" | "linearizable" = sdk.randomInt(2) === 0 ? "linearizable" : "strong";

  // 1. Conservation of money + non-negative balances
  const balQ = await querySql(node, ["SELECT SUM(bal), MIN(bal), COUNT(*) FROM accounts"], level);
  if (balQ.ok && balQ.results[0]?.values?.[0]) {
    const [sumVal, minVal, cntVal] = balQ.results[0].values[0] as [number, number, number];
    const ok = sumVal === EXPECTED_TOTAL && minVal >= 0 && cntVal === ACCOUNT_COUNT;
    sdk.always(
      "rqlite_conservation_of_money",
      ok,
      `level=${level}_node=${node}_sum=${sumVal}_min=${minVal}_cnt=${cntVal}`
    );
    if (!ok) {
      console.error(
        `DEFECT rqlite_conservation_of_money node=${node} level=${level} sum=${sumVal} min=${minVal} cnt=${cntVal}`
      );
      await dumpDiag("money");
      await sdk.flush();
    } else {
      sdk.reachable(`verify_money_${level}`);
    }
  }

  // 2. Acked ledger durability & payload integrity (sample up to 12)
  if (ackedLedger.size > 0) {
    const keys = Array.from(ackedLedger.keys());
    const sample: number[] = [];
    const count = Math.min(12, keys.length);
    for (let i = 0; i < count; i++) {
      const k = keys[sdk.randomInt(keys.length)];
      if (!sample.includes(k)) sample.push(k);
    }
    const placeholders = sample.map(() => "?").join(",");
    const q = await querySql(
      node,
      [[`SELECT id, tag FROM ledger WHERE id IN (${placeholders})`, ...sample]],
      level
    );
    if (q.ok) {
      const found = new Map<number, string>();
      for (const row of q.results[0]?.values ?? []) {
        found.set(Number(row[0]), String(row[1]));
      }
      for (const id of sample) {
        const exp = ackedLedger.get(id)!;
        const got = found.get(id);
        const exists = got !== undefined;
        sdk.always(
          "rqlite_acked_row_durable",
          exists,
          `id=${id}_level=${level}_read=${node}_acked=${exp.node}`
        );
        if (!exists) {
          console.error(
            `DEFECT rqlite_acked_row_durable id=${id} missing on ${node} level=${level} (acked on ${exp.node})`
          );
          await dumpDiag(`missing_${id}`);
          await sdk.flush();
        } else if (got !== exp.tag) {
          sdk.always(
            "rqlite_row_data_intact",
            false,
            `id=${id}_exp=${exp.tag}_got=${got}_level=${level}`
          );
          console.error(
            `DEFECT rqlite_row_data_intact id=${id} exp=${exp.tag} got=${got} level=${level}`
          );
          await dumpDiag(`corrupt_${id}`);
          await sdk.flush();
        } else {
          sdk.always("rqlite_row_data_intact", true);
        }
      }
      sdk.explore("verified_ledger_level", level);
    }
  }

  // 3. Monotonic counter durability & non-rollback
  if (allAckedMono.size > 0) {
    const ids = Array.from(allAckedMono.keys());
    const id = ids[sdk.randomInt(ids.length)];
    const exp = allAckedMono.get(id)!;
    const q = await querySql(node, [["SELECT ver FROM mono WHERE id = ?", id]], level);
    if (q.ok) {
      const row = q.results[0]?.values?.[0];
      const exists = row !== undefined;
      sdk.always("rqlite_mono_never_vanishes", exists, `id=${id}_level=${level}_node=${node}`);
      if (!exists) {
        console.error(`DEFECT rqlite_mono_never_vanishes id=${id} level=${level} node=${node}`);
        await dumpDiag(`mono_missing_${id}`);
        await sdk.flush();
      } else if (exp.clean) {
        const gotVer = Number(row[0]);
        const noRollback = gotVer >= exp.ackedVer;
        sdk.always(
          "rqlite_mono_no_rollback",
          noRollback,
          `id=${id}_got=${gotVer}_exp=${exp.ackedVer}_level=${level}_node=${node}`
        );
        if (!noRollback) {
          console.error(
            `DEFECT rqlite_mono_no_rollback id=${id} got=${gotVer} < acked=${exp.ackedVer} level=${level} node=${node}`
          );
          await dumpDiag(`mono_rollback_${id}`);
          await sdk.flush();
        }
      }
    }
  }

  // 4. Deleted clean slots must never resurrect
  if (deletedSlots.size > 0) {
    const ids = Array.from(deletedSlots);
    const sample = ids.slice(-10);
    const placeholders = sample.map(() => "?").join(",");
    const q = await querySql(
      node,
      [[`SELECT id FROM slots WHERE id IN (${placeholders})`, ...sample]],
      level
    );
    if (q.ok) {
      const resurrected = (q.results[0]?.values ?? []).map((r) => Number(r[0]));
      const ok = resurrected.length === 0;
      sdk.always(
        "rqlite_delete_stays_deleted",
        ok,
        `resurrected=${resurrected.join(",")}_level=${level}_node=${node}`
      );
      if (!ok) {
        console.error(
          `DEFECT rqlite_delete_stays_deleted ids=${resurrected.join(",")} level=${level} node=${node}`
        );
        await dumpDiag("resurrect");
        await sdk.flush();
      }
    }
  }

  // 5. Explore Raft snapshot progress to push explorer into post-snapshot crash states
  const st = await req(node, "GET", "/status", undefined, 400);
  if (st.ok && st.status === 200 && st.json) {
    const store = st.json.store as Record<string, unknown> | undefined;
    const raft = store?.raft as Record<string, unknown> | undefined;
    const snapIdx = Number(raft?.last_snapshot_index ?? 0);
    const term = Number(raft?.term ?? 0);
    if (snapIdx > 0) {
      sdk.reachable("raft_snapshot_taken");
      sdk.explore("snap_bucket", String(Math.min(20, Math.floor(snapIdx / 20))));
    }
    if (term > 1) {
      sdk.explore("raft_term", String(Math.min(15, term)));
    }
  }
}

const WORKLOAD_FEATURES = [
  "ledger_insert",
  "mono_update",
  "transfers",
  "slot_lifecycle",
  "lock_race",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.ledger_insert) weighted.push([28, () => opLedgerInsert(workerId)]);
    if (enabled.mono_update) weighted.push([22, () => opMonoUpdate(workerId)]);
    if (enabled.transfers) weighted.push([18, () => opTransfer()]);
    if (enabled.slot_lifecycle) weighted.push([10, () => opSlotLifecycle()]);
    if (enabled.lock_race) weighted.push([6, () => opLockRace()]);
    weighted.push([16, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(15) + 5);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    ledger_insert: true,
    mono_update: true,
    transfers: true,
    slot_lifecycle: true,
    lock_race: true,
  };
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      ledger_insert: {
        weight: 3,
        apply: async (ctx, s) => {
          await opLedgerInsert(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      mono_update: {
        weight: 2,
        apply: async (ctx, s) => {
          await opMonoUpdate(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      transfers: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opTransfer();
          s.step += 1;
        },
      },
      slot_lifecycle: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opSlotLifecycle();
          s.step += 1;
        },
      },
      lock_race: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opLockRace();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
