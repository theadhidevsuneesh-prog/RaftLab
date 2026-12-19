import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, seeded } from '../src/cluster.js';
import { startNode } from '../src/server.js';

function elect(cluster) {
  for (let i = 0; i < 500 && !cluster.leader(); i++) cluster.step();
  assert.ok(cluster.leader(), 'a leader should be elected');
  return cluster.leader();
}

test('elects a single leader', () => {
  const c = new Cluster(5);
  elect(c);
  c.step(50);
  assert.equal([...c.nodes.values()].filter(n => n.role === 'leader').length, 1);
  assert.deepEqual(c.violations, []);
});

test('replicates writes to every node', () => {
  const c = new Cluster(5, { seed: 2 });
  elect(c);
  c.set('a', 1);
  c.set('b', 2);
  c.step(20);
  for (const state of c.states.values()) assert.deepEqual(state, { a: 1, b: 2 });
});

test('survives a leader crash and catches the old leader up', () => {
  const c = new Cluster(5, { seed: 3 });
  const old = elect(c).id;
  c.set('a', 1);
  c.step(10);
  c.crash(old);
  assert.notEqual(elect(c).id, old);
  c.set('a', 2);
  c.step(20);
  c.restart(old);
  c.step(40);
  assert.equal(c.states.get(old).a, 2);
});

test('a minority partition cannot commit and its writes are discarded', () => {
  const c = new Cluster(5, { seed: 4 });
  const lead = elect(c);
  const minority = [lead.id, lead.id % 5 + 1];
  const majority = c.ids.filter(i => !minority.includes(i));
  c.partition(minority, majority);
  const before = lead.commitIndex;
  lead.propose({ key: 'lost', value: true });
  c.step(100);
  assert.equal(lead.commitIndex, before);
  c.set('kept', true);
  c.step(20);
  c.heal();
  c.step(60);
  for (const state of c.states.values()) assert.deepEqual(state, { kept: true });
  assert.deepEqual(c.violations, []);
});

test('randomised chaos never breaks safety, then converges', () => {
  for (let seed = 1; seed <= 100; seed++) {
    const c = new Cluster(5, { seed, dropRate: 0.1 });
    const rnd = seeded(seed * 7919);
    const committed = [];
    for (let round = 0; round < 60; round++) {
      const roll = rnd();
      const id = 1 + Math.floor(rnd() * 5);
      if (roll < 0.1 && c.nodes.size > 3) c.crash(id);
      else if (roll < 0.25 && !c.nodes.has(id)) c.restart(id);
      else if (roll < 0.3) c.partition([id, id % 5 + 1], c.ids.filter(i => i !== id && i !== id % 5 + 1));
      else if (roll < 0.4) c.heal();
      c.set('k', round);
      c.step(5);
      for (const n of c.nodes.values()) {
        for (let i = 0; i < n.commitIndex; i++) {
          const entry = JSON.stringify(n.log[i]);
          committed[i] ??= entry;
          assert.equal(entry, committed[i], `seed ${seed}: committed entry ${i + 1} changed`);
        }
      }
    }
    c.heal();
    c.dropRate = 0;
    for (const id of c.ids) if (!c.nodes.has(id)) c.restart(id);
    c.step(200);
    c.set('final', seed);
    c.step(50);
    assert.deepEqual(c.violations, [], `seed ${seed}`);
    for (const state of c.states.values()) assert.equal(state.final, seed, `seed ${seed} did not converge`);
  }
});

test('real HTTP nodes elect a leader and replicate', async () => {
  const urls = { 1: 'http://127.0.0.1:47101', 2: 'http://127.0.0.1:47102', 3: 'http://127.0.0.1:47103' };
  const nodes = Object.keys(urls).map(id => startNode({ id, urls, tickMs: 20 }));
  const until = async cond => {
    for (let i = 0; i < 200; i++) {
      if (cond()) return;
      await new Promise(r => setTimeout(r, 25));
    }
    assert.fail('timed out');
  };
  try {
    await until(() => nodes.some(n => n.node.role === 'leader'));
    const leader = nodes.find(n => n.node.role === 'leader');
    const res = await fetch(`${urls[leader.node.id]}/kv/city`, { method: 'PUT', body: 'Kochi' });
    assert.equal(res.status, 202);
    await until(() => nodes.every(n => n.state.city === 'Kochi'));
  } finally {
    nodes.forEach(n => n.stop());
  }
});
