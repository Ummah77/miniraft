# MiniRaft

A distributed, fault-tolerant key/value store built from scratch on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf) — the same
algorithm that powers etcd, the database behind Kubernetes.

Three (or more) nodes form a cluster. You can read and write from any node,
kill the leader in the middle of traffic, and the cluster elects a new leader
in under a second **without losing any committed data**.

```
$ miniraftctl set course mca
OK
$ # ...the leader node crashes...
$ miniraftctl get course
mca
```

## Why this project

Most student projects are CRUD apps. This one is a **systems project**: you
implement distributed consensus yourself — leader election, log replication,
commit rules, write-ahead persistence — and can defend every line in a viva:

- How does a cluster agree on one order of writes when nodes can crash?
- What happens if two nodes think they are leader? (They can't: majority vote.)
- Why is the election timeout randomized? (To avoid split votes.)
- Why can't we commit entries from an old term by counting? (Raft §5.4.2.)
- Why does every read also go through the log? (Linearizability.)

## Architecture

```
cmd/node        one raft peer: HTTP API + dashboard + raft + WAL
cmd/miniraftctl CLI client that follows leader hints across nodes
raft/           the consensus implementation (no external dependencies)
  raft.go       node state machine: elections, replication, commit, apply
  rpc.go        RPC structs + Transport interface (pluggable, fakes in tests)
  http.go       HTTP/JSON transport + receiver-side RPC endpoints
  persist.go    fsync-per-record write-ahead log (term/vote + entries)
  log.go        log helpers (up-to-date check, truncation)
store/          the replicated state machine: an in-memory KV store
```

### What Raft guarantees here

| Property | How |
|---|---|
| Leader election | Randomized 400–800 ms timeouts; majority vote; log up-to-date check |
| Replication | Leader appends + fans out `AppendEntries`; conflict-index backtracking for fast catch-up |
| Commit safety | Entry committed only when a majority stores it **and** it is from the leader's current term |
| Linearizable reads | GETs travel through the log like writes, so every read observes all prior committed writes |
| Durability | Term/vote and every entry are fsynced to a WAL before responding; a restarted node replays it |

### The API

Each node exposes:

| Endpoint | Purpose |
|---|---|
| `PUT /kv` `{"key","value"}` | write (linearizable) |
| `GET /kv/{key}` | read (linearizable, via log) |
| `DELETE /kv/{key}` | delete |
| `GET /status` | id, state, term, leader, commit/applied indexes |
| `GET /` | live cluster dashboard |
| `POST /raft/vote`, `/raft/append` | internal consensus RPCs |

A non-leader answers `503 {"error":"not leader","leader":"..."}`; the CLI uses
that hint to reroute automatically.

## Quick start

Requirements: Go 1.22+.

```bash
make run          # starts 3 nodes on ports 7001-7003
# in another terminal
make ctl ARGS="set name miniraft"
make ctl ARGS="get name"
make dashboard    # prints the dashboard URL
```

### The demo that wins vivas

```bash
make demo
```

`scripts/demo.sh` starts 3 nodes, writes two keys, **kills the leader**, shows
the cluster electing a new leader while every value stays readable, writes
again, then restarts the dead node and shows it rejoining and catching up.

## Tests

```bash
make test         # go test with the race detector
```

Five scenarios, all over real HTTP sockets and on-disk WALs:

1. `TestLeaderElection` — exactly one leader emerges; followers are not behind.
2. `TestReplicationAndNotLeader` — 10 writes replicate; a follower refuses to
   accept writes and points at the leader.
3. `TestLeaderFailover` — leader crashed mid-cluster; new leader elected,
   old data intact, new writes accepted.
4. `TestRestartRestoresPersistedState` — node crashed, cluster kept writing,
   node restarted from its WAL and rejoined consistently.
5. `TestConcurrentWritesAllApplied` — 5 goroutines × 20 writes, all committed.

## Known limitations (say these in the viva — it shows you understand)

- Single-node change only: no joint-consensus cluster reconfiguration.
- No log compaction/snapshots yet: the WAL grows forever (fine for demo scale).
- A fresh node joining an existing cluster must be empty; there is no snapshot
  transfer, so the leader replays the whole log to it.
- Reads are linearizable but not read-index/lease optimized (each read costs a
  log round trip).

## Roadmap ideas (extension semester work)

- Log compaction + InstallSnapshot RPC
- Pre-Vote to stop disruptive elections in unstable networks
- Batching and pipelining of AppendEntries
- gRPC transport; Prometheus metrics
- Client sessions with deduplication (exactly-once semantics)
