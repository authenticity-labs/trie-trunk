import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createSeeds } from './seeds.mjs';

const fixture = name => readFileSync(new URL('../../../testdata/registered-indexed/' + name, import.meta.url));
function pointers(...values) {
  const bytes = new Uint8Array(values.length * 8);
  const view = new DataView(bytes.buffer);
  values.forEach((v, i) => view.setBigUint64(i * 8, v, true));
  return bytes;
}

test('Beds executes origin pointers against its pinned time and leaf indexes', async () => {
  const files = [undefined, fixture('indexed.beds'), fixture('indexed.indx')];
  const io = [];
  const seeds = await createSeeds(readFileSync(new URL('./trunk.wasm', import.meta.url)), {
    files: id => ({
      read(target, {at}) {
        io.push({id, at});
        const b = files[id].subarray(at, at + target.length);
        target.set(b);
        return b.length;
      },
    }),
  });
  const info = JSON.parse(fixture('fixture.json'));
  const trunk = seeds.trunk(fixture('trunk.trie'));
  trunk.prescribeFile('indexed.rx', fixture('indexed.rx'));
  const branches = trunk.trie().branches().select([info.branches[1]]);
  const scope = branches.packs();
  const time = branches.time(fixture('indexed.time'));
  const roots = info.branches.map(b => trunk.trie().branches().select([b]).leaves().read(fixture('sample.leaf')));
  const base = scope.reader(1, files[1].length, info.addresses).index(2, files[2].length, time, info.hours, roots);
  assert.equal(base.permitsTextPostings('region'), false, 'published leaf owns region');
  assert.equal(base.permitsTextPostings('missing'), false);
  const header = time.info();
  const stamp = { generation: header.generation, retained: header.first, sealed: header.sealed };
  const address = (hour, row) => BigInt((info.hours[hour] - header.origin) / 3600000) << 32n | BigInt(row + 1);
  const wire = pointers(address(0, 1), address(1, 2), address(1, 3), address(1, 9));
  const selected = base.recordPointers(wire, stamp);
  const subset = selected.ranges([[info.hours[1]+3, info.hours[1]+4], [info.hours[1]+9, info.hours[1]+10]]);
  const empty = base.recordPointers(pointers(), stamp);
  try {
    const q = selected.query().filter('region', '=', 'eAsT').select('sequence');
    try { assert.deepEqual(q.objects().map(r => r.sequence), [2, 3, 9]); } finally { q.dispose(); }
    for (const [sql, expected] of [
      ['region COLLATE "C" = \'EAST\'', []],
      ['region COLLATE "C" != \'EAST\'', [1, 2, 3, 9]],
      ['POSITION(\'as\' IN region COLLATE "C") > 0', [2, 3, 9]],
    ]) {
      const fields = ['region', 'sequence'];
      const {plan} = seeds.language({op: 'prepare', text: `SELECT sequence FROM events WHERE ${sql}`, fields});
      const predicate = seeds.language({op: 'predicate', plan, fields});
      const query = selected.query().filter(predicate).select('sequence');
      try { assert.deepEqual(query.objects().map(row => row.sequence), expected, sql); }
      finally { query.dispose(); }
    }
    const narrowed = subset.query().select('sequence');
    try { assert.deepEqual(narrowed.objects().map(r => r.sequence), [3, 9]); } finally { narrowed.dispose(); }
    io.length = 0;
    const none = empty.query();
    try { empty.prepare(0, 2); assert.deepEqual(none.objects(), []); } finally { none.dispose(); }
    assert.equal(io.length, 0);
    assert.throws(() => base.recordPointers(wire, {...stamp, sealed: stamp.sealed - 3600000}), /publication/);
    assert.throws(() => base.recordPointers(wire, {...stamp, generation: stamp.generation.map(b => b ^ 1)}), /publication/);
    assert.throws(() => base.recordPointers(wire.subarray(1), stamp), /incomplete/);
    assert.throws(() => base.recordPointers(pointers(address(0, 0), address(0, 0)), stamp), /sorted/);
    assert.throws(() => base.recordPointers(pointers(address(0, -1)), stamp), /outside/);
    assert.throws(() => base.recordPointers(pointers(address(1, 99999)), stamp), /outside/);
  } finally {
    for (const handle of [empty, subset, selected, base, ...roots, time, scope, trunk]) handle.dispose();
  }
});
