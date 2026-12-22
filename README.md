M1 — Protocol

[ ] Framing
[ ] Request and response types (request ID, op, key, value, status)
[ ] Round trips
[ ] Back-to-back frames
[ ] OneByteReader input
[ ] Truncated and oversized frames
[ ] Fuzz test never panics

M2 — TCP server and client

[ ] Listener
[ ] Persistent connections
[ ] Deadlines
[ ] Clean shutdown
[ ] Client handles many requests on one connection
[ ] Dead peer detected

M3 — Storage and dispatch

[ ] Storage interface
[ ] In-memory map with locking
[ ] SET, GET, DELETE
[ ] Missing keys
[ ] 50 concurrent clients under -race
[ ] Invalid operations return errors, not panics

M4 — WAL

[ ] Records with length, CRC, term, index and payload
[ ] Append with fsync
[ ] Replay
[ ] Truncate from index
[ ] Simulated crash: cut file mid-record
[ ] Torn tail dropped; earlier records intact

M5 — Cluster plumbing

[ ] Node ID and peer configuration
[ ] Peer transport using the same framing
[ ] Fake network for tests
[ ] Three real processes exchange pings
[ ] Test harness can partition nodes

M6 — Raft election

[ ] Terms
[ ] RequestVote
[ ] Heartbeats
[ ] Randomized election timeouts
[ ] Persist currentTerm and votedFor
[ ] One leader per term
[ ] Re-election after leader cutoff
[ ] No leader without a majority
[ ] Restart preserves its vote

M7 — Raft replication

[ ] AppendEntries consistency check
[ ] Commit rule
[ ] Applier into storage
[ ] Leader writes appear on all nodes
[ ] Figure 8 scenario test
[ ] Lagging follower catches up

M8 — Failure testing

[ ] Leader kill
[ ] Network partition and healing
[ ] Crash and restart from WAL
[ ] Measure recovery times over many runs
[ ] Write one postmortem

M9 — Client semantics

[ ] Request IDs and deduplication
[ ] NOT_LEADER redirect
[ ] Client retries
[ ] Linearizable reads
[ ] Retry after lost reply does not apply twice
[ ] Stale-leader read test
