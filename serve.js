// Static server for the dashboard.
import http from 'node:http';
import { readFile } from 'node:fs/promises';

const files = {
  '/': ['public/index.html', 'text/html'],
  '/src/raft.js': ['src/raft.js', 'text/javascript'],
  '/src/cluster.js': ['src/cluster.js', 'text/javascript'],
};
const port = Number(process.env.PORT ?? 3000);

http.createServer(async (req, res) => {
  const entry = files[req.url.split('?')[0]];
  if (!entry) return res.writeHead(404).end('not found');
  res.writeHead(200, { 'content-type': `${entry[1]}; charset=utf-8` });
  res.end(await readFile(new URL(entry[0], import.meta.url)));
}).listen(port, '127.0.0.1', () => console.log(`dashboard: http://localhost:${port}`));
