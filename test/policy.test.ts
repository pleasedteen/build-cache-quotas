import assert from 'node:assert/strict';
import test from 'node:test';
import { isOutOfSpace, OutOfSpaceError, QuotaResizeError } from '../src/index.js';
import { borrowedEntries, planEvictions, planResize } from '../src/policy.js';
import type { CacheConfig, EntryMeta, UsageSnapshot } from '../src/policy.js';

function entry(group: string, key: string, size: number, lastAccess: number): EntryMeta {
  return {
    key,
    keyHash: `h:${key}`,
    group,
    size,
    digest: `d:${key}`,
    createdAt: lastAccess,
    lastAccess,
  };
}

const CONFIG: CacheConfig = {
  version: 1,
  totalBudget: 1000,
  guarantees: { mainline: 500, regression: 500 },
};

function snapshot(partial: Partial<UsageSnapshot> & { entries: EntryMeta[] }): UsageSnapshot {
  return {
    stagingBytes: new Map(),
    trashBytes: 0,
    leased: new Set(),
    ...partial,
  };
}

test('borrowed set: coldest whole entries beyond the guarantee', () => {
  const entries = [
    entry('regression', 'r1', 100, 1),
    entry('regression', 'r2', 100, 2),
    entry('regression', 'r3', 100, 3),
    entry('regression', 'r4', 100, 4),
    entry('regression', 'r5', 100, 5),
    entry('regression', 'r6', 100, 6),
  ];
  // 600 published, guarantee 500 -> exactly one entry (the coldest) is borrowed.
  assert.deepEqual(
    borrowedEntries(entries, 'regression', 500).map((e) => e.key),
    ['r1'],
  );
  // 600 published, guarantee 450 -> two entries.
  assert.deepEqual(
    borrowedEntries(entries, 'regression', 450).map((e) => e.key),
    ['r1', 'r2'],
  );
  // Within guarantee -> nothing borrowed.
  assert.deepEqual(borrowedEntries(entries, 'regression', 600), []);
});

test('guaranteed write reclaims other group\'s borrowed entries before its own', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('mainline', 'm2', 100, 2),
    entry('regression', 'r1', 100, 3),
    entry('regression', 'r2', 100, 4),
    entry('regression', 'r3', 100, 5),
    entry('regression', 'r4', 100, 6),
    entry('regression', 'r5', 100, 7),
    entry('regression', 'r6', 100, 8),
  ];
  // used = 800, free = 200. mainline writes 300 (guaranteed: 200+300 <= 500).
  const plan = planEvictions(snapshot({ entries }), CONFIG, 'mainline', 300);
  assert.equal(plan.guaranteed, true);
  // regression borrowed = r1, r2 (600-500=100 -> r1 only? 600-100=500 <= 500 -> just r1)
  assert.deepEqual(
    plan.evict.map((e) => e.key),
    ['r1'],
    'only the borrowed entry of the other group is reclaimed',
  );
});

test('guaranteed write falls back to own group when borrowed entries are insufficient', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('mainline', 'm2', 100, 2),
    entry('mainline', 'm3', 100, 3),
    entry('regression', 'r1', 100, 4),
    entry('regression', 'r2', 100, 5),
    entry('regression', 'r3', 100, 6),
    entry('regression', 'r4', 100, 7),
    entry('regression', 'r5', 100, 8),
    entry('regression', 'r6', 100, 9),
  ];
  // used = 900, free = 100. mainline writes 300 (guaranteed: 300+300 > 500? no: 300 published + 300 = 600 > 500 -> NOT guaranteed)
  const plan = planEvictions(snapshot({ entries }), CONFIG, 'mainline', 200);
  // mainline: 300 + 200 = 500 <= 500 -> guaranteed. need = 100. regression borrowed: r1.
  assert.equal(plan.guaranteed, true);
  assert.deepEqual(
    plan.evict.map((e) => e.key),
    ['r1'],
  );

  const plan2 = planEvictions(snapshot({ entries }), CONFIG, 'mainline', 300);
  // 300 + 300 = 600 > 500 -> not guaranteed -> own group only, coldest first.
  assert.equal(plan2.guaranteed, false);
  assert.deepEqual(
    plan2.evict.map((e) => e.key),
    ['m1', 'm2'],
  );
});

test('leased entries are never reclaimed', () => {
  const entries = [entry('mainline', 'm1', 100, 1), entry('mainline', 'm2', 100, 2)];
  const snap = snapshot({
    entries: [...entries, entry('regression', 'r1', 800, 3)],
    leased: new Set(['h:r1']),
  });
  // regression writes 100 beyond its guarantee; its only entry is leased.
  assert.throws(
    () => planEvictions(snap, CONFIG, 'regression', 100),
    (err: unknown) => err instanceof OutOfSpaceError && err.reclaimableBytes === 0,
  );
});

test('out of space reports the reclaimable bytes', () => {
  const entries = [entry('mainline', 'm1', 100, 1), entry('mainline', 'm2', 150, 2)];
  const snap = snapshot({ entries: [...entries, entry('regression', 'r1', 500, 3)] });
  // used = 750, free = 250. mainline writes 600 -> need 350, own reclaimable = 250.
  assert.throws(
    () => planEvictions(snap, CONFIG, 'mainline', 600),
    (err: unknown) =>
      err instanceof OutOfSpaceError &&
      err.requiredBytes === 350 &&
      err.reclaimableBytes === 250,
  );
});

test('staging reservations and trash consume the budget', () => {
  const entries = [entry('mainline', 'm1', 100, 1)];
  const snap = snapshot({
    entries,
    stagingBytes: new Map([['regression', 800]]),
    trashBytes: 50,
  });
  // used = 950, free = 50.
  assert.throws(
    () => planEvictions(snap, CONFIG, 'mainline', 200),
    OutOfSpaceError,
  );
  const plan = planEvictions(snap, CONFIG, 'mainline', 150);
  assert.deepEqual(
    plan.evict.map((e) => e.key),
    ['m1'],
  );
});

// ---------------------------------------------------------------------------
// planResize: online quota adjustment
// ---------------------------------------------------------------------------

const SHRINK_CONFIG: CacheConfig = {
  version: 1,
  totalBudget: 600,
  guarantees: { mainline: 300, regression: 300 },
};

test('planResize: only the NEW guarantee borrow range is eligible, coldest first', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('mainline', 'm2', 100, 2),
    entry('mainline', 'm3', 100, 3),
    entry('regression', 'r1', 100, 4),
    entry('regression', 'r2', 100, 5),
    entry('regression', 'r3', 100, 6),
    entry('regression', 'r4', 100, 7),
    entry('regression', 'r5', 100, 8),
    entry('regression', 'r6', 100, 9),
  ];
  // used = 900; new total 600 -> required 300. Mainline exactly fits its
  // new 300 floor; regression's new borrow range is r1,r2,r3.
  const plan = planResize(snapshot({ entries }), CONFIG, SHRINK_CONFIG);
  assert.equal(plan.requiredBytes, 300);
  assert.deepEqual(plan.candidates.map((e) => e.key), ['r1', 'r2', 'r3']);
  assert.deepEqual(plan.evict.map((e) => e.key), ['r1', 'r2', 'r3']);
  assert.equal(plan.freedBytes, 300);
  assert.equal(plan.reclaimableBytes, 300);
});

test('planResize: candidates from both groups merge in global coldest order', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('mainline', 'm2', 100, 2),
    entry('mainline', 'm3', 100, 3),
    entry('regression', 'r1', 100, 4),
    entry('regression', 'r2', 100, 5),
    entry('regression', 'r3', 100, 6),
    entry('regression', 'r4', 100, 7),
    entry('regression', 'r5', 100, 8),
    entry('regression', 'r6', 100, 9),
  ];
  // New floors 200/500 sum to 700. Mainline borrows m1; regression borrows r1.
  const newConfig: CacheConfig = {
    version: 1,
    totalBudget: 700,
    guarantees: { mainline: 200, regression: 500 },
  };
  const plan = planResize(snapshot({ entries }), CONFIG, newConfig);
  assert.deepEqual(plan.candidates.map((e) => e.key), ['m1', 'r1']);
  // used 900 - 700 = 200 required; m1 (100) then r1 (100) cover it.
  assert.deepEqual(plan.evict.map((e) => e.key), ['m1', 'r1']);
});

test('planResize: leased candidates are skipped and insufficiency is a recognizable NOSPC error', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('regression', 'r1', 100, 2),
    entry('regression', 'r2', 100, 3),
    entry('regression', 'r3', 100, 4),
  ];
  const snap = snapshot({ entries, leased: new Set(['h:r1']) });
  const newConfig: CacheConfig = {
    version: 1,
    totalBudget: 400,
    guarantees: { mainline: 100, regression: 300 },
  };
  // New regression floor 300 with 300 published -> nothing borrowed;
  // mainline fits 100. No candidates at all -> required = used(400)-400 = 0.
  const ok = planResize(snap, CONFIG, newConfig);
  assert.deepEqual(ok.evict, []);

  // Tighter shrink where r1 (coldest new-borrow candidate) is leased.
  const tight: CacheConfig = {
    version: 1,
    totalBudget: 200,
    guarantees: { mainline: 100, regression: 100 },
  };
  // used = 400 -> required 200. New regression borrow range: r1,r2
  // (300 published beyond the 100 floor after whole-entry walk); r1 leased.
  assert.throws(
    () => planResize(snap, CONFIG, tight),
    (err: unknown) =>
      err instanceof QuotaResizeError &&
      err instanceof OutOfSpaceError &&
      isOutOfSpace(err) &&
      (err as QuotaResizeError).code === 'E_CACHE_NOSPC' &&
      err.requiredBytes === 200 &&
      err.reclaimableBytes === 100,
  );
});

test('planResize: staging reservations and trash are counted before judging sufficiency', () => {
  const entries = [
    entry('mainline', 'm1', 100, 1),
    entry('regression', 'r1', 100, 2),
    entry('regression', 'r2', 100, 3),
    entry('regression', 'r3', 100, 4),
  ];
  const snap = snapshot({
    entries,
    stagingBytes: new Map([['regression', 150]]),
    trashBytes: 50,
    leased: new Set(['h:r1']),
  });
  const newConfig: CacheConfig = {
    version: 1,
    totalBudget: 300,
    guarantees: { mainline: 150, regression: 150 },
  };
  // used = 400 objects + 150 reservations + 50 trash = 600; required = 300.
  // New regression borrow range is r1,r2; r1 leased -> reclaimable only r2 = 100.
  assert.throws(
    () => planResize(snap, CONFIG, newConfig),
    (err: unknown) =>
      err instanceof QuotaResizeError &&
      err.requiredBytes === 300 &&
      err.reclaimableBytes === 100 &&
      (err as QuotaResizeError).oldConfig === CONFIG &&
      (err as QuotaResizeError).newConfig === newConfig,
  );
});

test('planResize: expansion needs no reclamation', () => {
  const entries = [entry('mainline', 'm1', 100, 1), entry('regression', 'r1', 100, 2)];
  const expanded: CacheConfig = {
    version: 1,
    totalBudget: 2000,
    guarantees: { mainline: 1000, regression: 1000 },
  };
  const plan = planResize(snapshot({ entries }), CONFIG, expanded);
  assert.equal(plan.requiredBytes, 0);
  assert.deepEqual(plan.candidates, []);
  assert.deepEqual(plan.evict, []);
});
