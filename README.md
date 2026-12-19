# RaftLab

The Raft consensus algorithm written from scratch in JavaScript, with a visual dashboard for breaking it. No dependencies.

![RaftLab dashboard](docs/screenshot.png)

## What is inside

- **Core** (`src/raft.js`): leader election, log replication, commit rules and persisted state, as a pure state machine driven by `tick()` and `receive()`.
- **Simulator** (`src/cluster.js`): seeded, deterministic network with message loss, crashes, restarts and partitions.
- **Real nodes** (`src/server.js`): one process per node, HTTP transport, fsynced state on disk, a small key-value API.

## Run it

Needs Node 22 or newer.

```sh
npm start        # dashboard at http://localhost:3000
npm test         # includes 100 seeded chaos runs
```

A real three-node cluster (run each line in its own terminal):

```sh
C=1=http://127.0.0.1:4001,2=http://127.0.0.1:4002,3=http://127.0.0.1:4003
node src/server.js --id 1 --cluster $C
node src/server.js --id 2 --cluster $C
node src/server.js --id 3 --cluster $C
curl -X PUT http://127.0.0.1:4001/kv/city -d Kochi   # 409 names the leader if this node is not it
curl http://127.0.0.1:4002/status
```

In PowerShell, use `$C = "1=...,2=...,3=..."` and `curl.exe`.

## Design choices

- **Pure core.** Time and the network are injected, so any failure found by a seed can be replayed exactly.
- **No-op on election.** A new leader appends an empty entry so older-term entries can commit (§5.4.2 of the paper).
- **Safety is tested, not assumed.** The chaos test checks that a term never has two leaders and that committed entries never change.

## Limits

No snapshots or log compaction, no membership changes, and the whole log is rewritten on each save. `GET` reads a node's local state, so it can be stale. This is a learning project, not a production database.

Reference: Ongaro and Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf).
