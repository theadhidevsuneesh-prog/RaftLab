// A deterministic simulated cluster: seeded randomness, a lossy network,
// crashes, restarts and partitions. Used by the tests and the dashboard.
import { RaftNode } from './raft.js';

export function seeded(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class Cluster {
  constructor(size = 5, { seed = 1, dropRate = 0 } = {}) {
    this.random = seeded(seed);
    this.dropRate = dropRate;
    this.ids = Array.from({ length: size }, (_, i) => i + 1);
    this.disks = new Map();
    this.nodes = new Map();
    this.states = new Map();
    this.queue = [];
    this.groups = null;
    this.time = 0;
    this.leadersByTerm = new Map();
    this.violations = [];
    for (const id of this.ids) this.restart(id);
  }

  restart(id) {
    const state = {};
    this.states.set(id, state);
    this.nodes.set(id, new RaftNode({
      id,
      peers: this.ids.filter(p => p !== id),
      random: this.random,
      storage: {
        load: () => this.disks.has(id) ? JSON.parse(this.disks.get(id)) : null,
        save: s => this.disks.set(id, JSON.stringify(s)),
      },
      apply: ({ key, value }) => { state[key] = value; },
      send: (to, msg) => this.queue.push({ to, msg: structuredClone(msg), at: this.time + 1 }),
    }));
  }

  crash(id) { this.nodes.delete(id); this.states.delete(id); }

  /** partition([1,2],[3,4,5]) isolates the groups from each other. */
  partition(...groups) { this.groups = groups; }
  heal() { this.groups = null; }

  #reachable(a, b) {
    return !this.groups || this.groups.some(g => g.includes(a) && g.includes(b));
  }

  step(ticks = 1) {
    for (let i = 0; i < ticks; i++) {
      this.time++;
      const due = this.queue.filter(m => m.at <= this.time);
      this.queue = this.queue.filter(m => m.at > this.time);
      for (const { to, msg } of due) {
        if (this.#reachable(msg.from, to) && this.random() >= this.dropRate) {
          this.nodes.get(to)?.receive(msg);
        }
      }
      for (const node of this.nodes.values()) node.tick();
      this.#checkElectionSafety();
    }
  }

  #checkElectionSafety() {
    for (const n of this.nodes.values()) {
      if (n.role !== 'leader') continue;
      const seen = this.leadersByTerm.get(n.term);
      if (seen !== undefined && seen !== n.id) this.violations.push(`two leaders in term ${n.term}`);
      this.leadersByTerm.set(n.term, n.id);
    }
  }

  leader() {
    return [...this.nodes.values()]
      .filter(n => n.role === 'leader')
      .sort((a, b) => b.term - a.term)[0] ?? null;
  }

  set(key, value) { return this.leader()?.propose({ key, value }) ?? null; }
}
