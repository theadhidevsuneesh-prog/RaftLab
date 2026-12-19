// Raft consensus (leader election + log replication + persistence rules).
// The node is a pure state machine: time arrives through tick(), messages
// through receive(), and output leaves through the injected send().

export class RaftNode {
  constructor({ id, peers, send, storage, apply = () => {}, random = Math.random,
    electionTicks = 10, heartbeatTicks = 2 }) {
    Object.assign(this, { id, peers, send, storage, apply, random, electionTicks, heartbeatTicks });
    const saved = storage?.load();
    this.term = saved?.term ?? 0;
    this.votedFor = saved?.votedFor ?? null;
    this.log = saved?.log ?? []; // entry: { term, command }; Raft index = position + 1
    this.role = 'follower';
    this.leaderId = null;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.#resetElectionTimer();
  }

  get lastIndex() { return this.log.length; }
  termAt(index) { return index === 0 ? 0 : this.log[index - 1]?.term; }
  get #majority() { return Math.floor((this.peers.length + 1) / 2) + 1; }

  #persist() {
    this.storage?.save({ term: this.term, votedFor: this.votedFor, log: this.log });
  }

  #resetElectionTimer() {
    this.elapsed = 0;
    this.timeout = this.electionTicks + Math.floor(this.random() * this.electionTicks);
  }

  tick() {
    this.elapsed++;
    if (this.role === 'leader') {
      if (this.elapsed >= this.heartbeatTicks) this.#broadcastAppend();
    } else if (this.elapsed >= this.timeout) {
      this.#startElection();
    }
  }

  /** Returns the log index of the command, or null when this node is not the leader. */
  propose(command) {
    if (this.role !== 'leader') return null;
    this.log.push({ term: this.term, command });
    this.#persist();
    this.#advanceCommit();
    this.#broadcastAppend();
    return this.lastIndex;
  }

  receive(msg) {
    if (msg.term > this.term) this.#becomeFollower(msg.term);
    const handler = {
      requestVote: m => this.#onRequestVote(m),
      vote: m => this.#onVote(m),
      append: m => this.#onAppend(m),
      appendReply: m => this.#onAppendReply(m),
    }[msg.type];
    handler?.(msg);
  }

  #emit(to, type, body) {
    this.send(to, { type, from: this.id, term: this.term, ...body });
  }

  #becomeFollower(term) {
    this.term = term;
    this.role = 'follower';
    this.votedFor = null;
    this.leaderId = null;
    this.#persist();
    this.#resetElectionTimer();
  }

  #startElection() {
    this.role = 'candidate';
    this.term++;
    this.votedFor = this.id;
    this.leaderId = null;
    this.votes = new Set([this.id]);
    this.#persist();
    this.#resetElectionTimer();
    for (const p of this.peers) {
      this.#emit(p, 'requestVote', { lastLogIndex: this.lastIndex, lastLogTerm: this.termAt(this.lastIndex) });
    }
    if (this.votes.size >= this.#majority) this.#becomeLeader();
  }

  #onRequestVote(m) {
    const myLastTerm = this.termAt(this.lastIndex);
    const upToDate = m.lastLogTerm > myLastTerm ||
      (m.lastLogTerm === myLastTerm && m.lastLogIndex >= this.lastIndex);
    const granted = m.term === this.term && upToDate &&
      (this.votedFor === null || this.votedFor === m.from);
    if (granted) {
      this.votedFor = m.from;
      this.#persist();
      this.#resetElectionTimer();
    }
    this.#emit(m.from, 'vote', { granted });
  }

  #onVote(m) {
    if (this.role !== 'candidate' || m.term !== this.term || !m.granted) return;
    this.votes.add(m.from);
    if (this.votes.size >= this.#majority) this.#becomeLeader();
  }

  #becomeLeader() {
    this.role = 'leader';
    this.leaderId = this.id;
    this.nextIndex = Object.fromEntries(this.peers.map(p => [p, this.lastIndex + 1]));
    this.matchIndex = Object.fromEntries(this.peers.map(p => [p, 0]));
    // A no-op lets the new leader commit entries left over from earlier terms (Raft §5.4.2).
    this.propose(null);
  }

  #broadcastAppend() {
    this.elapsed = 0;
    for (const p of this.peers) this.#sendAppend(p);
  }

  #sendAppend(peer) {
    const prevIndex = this.nextIndex[peer] - 1;
    this.#emit(peer, 'append', {
      prevIndex,
      prevTerm: this.termAt(prevIndex),
      entries: this.log.slice(prevIndex),
      leaderCommit: this.commitIndex,
    });
  }

  #onAppend(m) {
    if (m.term < this.term) return this.#emit(m.from, 'appendReply', { success: false });
    this.role = 'follower';
    this.leaderId = m.from;
    this.#resetElectionTimer();
    if (m.prevIndex > this.lastIndex || this.termAt(m.prevIndex) !== m.prevTerm) {
      const hint = Math.min(m.prevIndex - 1, this.lastIndex);
      return this.#emit(m.from, 'appendReply', { success: false, hint });
    }
    let changed = false;
    m.entries.forEach((entry, i) => {
      const index = m.prevIndex + i + 1;
      if (this.termAt(index) === entry.term) return;
      this.log.length = index - 1; // drop the conflicting suffix
      this.log.push(entry);
      changed = true;
    });
    if (changed) this.#persist();
    const match = m.prevIndex + m.entries.length;
    if (m.leaderCommit > this.commitIndex) {
      this.commitIndex = Math.max(this.commitIndex, Math.min(m.leaderCommit, match));
      this.#applyCommitted();
    }
    this.#emit(m.from, 'appendReply', { success: true, match });
  }

  #onAppendReply(m) {
    if (this.role !== 'leader' || m.term !== this.term) return;
    if (m.success) {
      this.matchIndex[m.from] = Math.max(this.matchIndex[m.from], m.match);
      this.nextIndex[m.from] = this.matchIndex[m.from] + 1;
      this.#advanceCommit();
    } else {
      this.nextIndex[m.from] = Math.max(1, (m.hint ?? this.nextIndex[m.from] - 2) + 1);
      this.#sendAppend(m.from);
    }
  }

  #advanceCommit() {
    for (let n = this.lastIndex; n > this.commitIndex; n--) {
      if (this.termAt(n) !== this.term) break; // only current-term entries commit by counting
      const copies = 1 + this.peers.filter(p => this.matchIndex[p] >= n).length;
      if (copies >= this.#majority) {
        this.commitIndex = n;
        this.#applyCommitted();
        break;
      }
    }
  }

  #applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      const { command } = this.log[this.lastApplied++];
      if (command !== null) this.apply(command, this.lastApplied);
    }
  }
}
