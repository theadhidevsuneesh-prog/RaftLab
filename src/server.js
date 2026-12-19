// A real Raft node: one OS process, messages over HTTP, state on disk.
// node src/server.js --id 1 --cluster 1=http://localhost:4001,2=http://localhost:4002,3=http://localhost:4003
import http from 'node:http';
import fs from 'node:fs';
import { parseArgs } from 'node:util';
import { pathToFileURL } from 'node:url';
import { RaftNode } from './raft.js';

export function fileStorage(path) {
  return {
    load: () => fs.existsSync(path) ? JSON.parse(fs.readFileSync(path, 'utf8')) : null,
    save(state) {
      // write, fsync, rename: a crash leaves either the old or the new file
      const fd = fs.openSync(`${path}.tmp`, 'w');
      fs.writeSync(fd, JSON.stringify(state));
      fs.fsyncSync(fd);
      fs.closeSync(fd);
      fs.renameSync(`${path}.tmp`, path);
    },
  };
}

export function startNode({ id, urls, dataFile, tickMs = 30 }) {
  const state = Object.create(null);
  const node = new RaftNode({
    id,
    peers: Object.keys(urls).filter(p => p !== id),
    storage: dataFile ? fileStorage(dataFile) : undefined,
    apply: ({ key, value }) => { state[key] = value; },
    send: (to, msg) => {
      fetch(`${urls[to]}/raft`, { method: 'POST', body: JSON.stringify(msg), signal: AbortSignal.timeout(500) })
        .catch(() => {}); // Raft tolerates lost messages
    },
  });

  const server = http.createServer(async (req, res) => {
    const reply = (code, body) => {
      res.writeHead(code, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body));
    };
    let body = '';
    for await (const chunk of req) body += chunk;
    try {
      if (req.url === '/raft' && req.method === 'POST') {
        node.receive(JSON.parse(body));
        return reply(200, {});
      }
      if (req.url === '/status') {
        const { role, term, leaderId, commitIndex } = node;
        return reply(200, { id, role, term, leaderId, commitIndex, state });
      }
      if (req.url.startsWith('/kv/')) {
        const key = decodeURIComponent(req.url.slice(4));
        if (req.method === 'GET') return reply(200, { key, value: state[key] ?? null });
        if (req.method === 'PUT') {
          const index = node.propose({ key, value: body });
          if (index === null) return reply(409, { error: 'not leader', leader: urls[node.leaderId] ?? null });
          return reply(202, { index });
        }
      }
      reply(404, { error: 'not found' });
    } catch (err) {
      reply(400, { error: err.message });
    }
  });

  server.listen(Number(new URL(urls[id]).port), '127.0.0.1');
  const timer = setInterval(() => node.tick(), tickMs);
  return { node, state, server, stop() { clearInterval(timer); server.closeAllConnections(); server.close(); } };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const { values } = parseArgs({ options: { id: { type: 'string' }, cluster: { type: 'string' } } });
  if (!values.id || !values.cluster) {
    console.error('usage: node src/server.js --id 1 --cluster 1=http://127.0.0.1:4001,...');
    process.exit(1);
  }
  const urls = Object.fromEntries(values.cluster.split(',').map(p => p.split('=')));
  startNode({ id: values.id, urls, dataFile: `raft-node-${values.id}.json` });
  console.log(`node ${values.id} listening on ${urls[values.id]}`);
}
