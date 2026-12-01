import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createSeeds } from './seeds.mjs';

test('Node opens the packaged Seed runtime by default and by file URL', async () => {
  const url = new URL('./trunk.wasm', import.meta.url);
  for (const source of [undefined, url, url.href]) {
    const runtime = await createSeeds(source);
    const beds = runtime.beds();
    const query = beds.query();
    try {
      assert.deepEqual(query.objects(), []);
    } finally {
      query.dispose();
      beds.dispose();
    }
  }
});

test('control metadata round-trips byte strings, exact offsets and literal marker keys', async () => {
  const runtime = await createSeeds();
  const value = {
    offset: (1n << 60n) + 3n, common: Uint8Array.of(3, 0, 255),
    literal: {$integer: 'plain text'}, nested: [{$map: [1]}, {$bytes: 'property'}],
  };
  assert.deepEqual(runtime.readControl(runtime.writeControl(value)), value);
});

test('sparse replica gaps and uncovered hours produce disjoint event scans', async () => {
  const runtime = await createSeeds();
  const branch = {source:'events', definition:'rx'};
  const hour = 3600000;
  const table = runtime.summaryTable({
    plan:{filters:[],relational:{groupBy:[],selection:[{function:'count',field:null,alias:'n'}]}},
    from:100, to:hour+5000,
    coverage:[{...branch,time:0,count:2}],
    gaps:[{...branch,from:hour-10,to:hour+2000},{...branch,from:hour,to:hour+9000}],
  });
  try { assert.deepEqual(table.remaining(),[['events','rx',[[100,hour+5000]]]]); }
  finally { table.dispose(); }
});
