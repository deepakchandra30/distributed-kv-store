# dkv

A replicated key-value store I wrote to actually implement the things distributed
systems courses talk about: partitioning, replication, quorums, conflict
resolution, and what happens when a node dies.

The storage nodes are Java. The client library, CLI and load generator are C++17.
Both sides implement the same hash ring and the same wire format, and there's a
script that diffs their routing decisions key by key to make sure they agree.

No frameworks and no dependencies, just a JDK, a C++ compiler and cmake.

```
$ make test
ALL TESTS PASSED - 30 passed, 0 failed
ALL TESTS PASSED - 21 passed, 0 failed
ring parity ok: 2000 keys over [n1,n2,n3,n4,n5], rf=3
```

## Running it

```bash
make build
make cluster        # n1, n2, n3 on 127.0.0.1:7101-7103

P=n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103
./build/cpp/dkvctl --peers $P put user:1 alice --cl quorum
./build/cpp/dkvctl --peers $P get user:1
./build/cpp/dkvctl --peers $P owners user:1
./build/cpp/dkvctl --peers $P status

make bench
make stop
```

`make demo` is the interesting one. It starts a cluster, writes through the C++
client, kills a node, shows that quorum writes still go through while hints pile
up for the dead node, restarts it and waits for it to catch up, then restarts the
whole cluster to show the data coming back off disk. Trimmed output:

```
== 3. the write reached every replica (reading each node's local copy)
   n1: VALUE n1:1 1787677506360 V alice
   n2: VALUE n1:1 1787677506360 V alice
   n3: VALUE n1:1 1787677506360 V alice

== 4. kill n3
   n1 STATUS id=n1 keys=1 rf=3 peers=n1:SELF,n2:UP,n3:DOWN hints=0

== 5. the cluster keeps serving writes and reads with one replica down
   OK n1:2
   read back at QUORUM: alice-updated
   n1 STATUS id=n1 keys=1 rf=3 peers=n1:SELF,n2:UP,n3:DOWN hints=n3:1

== 6. load while degraded (4 threads, 5s)
   34115 ops, 0 errors, 6820 ops/s, p50 0.30 ms, p99 5.28 ms

== 7. restart n3
   n3's local copy after recovery: VALUE n1:2 1787677724254 V alice-updated
   17:08:50.084 INFO  [n1 gossip] n3 is UP
   17:08:50.027 INFO  [n2 hint] handed off 5157 hint(s) to n3

== 9. durability: stop everything and restart from the write-ahead logs
   after a full cluster restart: alice-updated
```

## How it fits together

```
  C++ client                          Java cluster
  ----------                          ------------

  dkvctl / dkvbench                        n1
  libdkv                             +-------------------------+
    ring (same tokens        TCP     |  NodeServer             |
     as the Java one)  ------------> |  Coordinator            |
    routes to an owner    line proto |    fan out, read repair |
    fails over on error              |    hint on failure      |
                                     |  StorageEngine + WAL    |
                                     |  FailureDetector        |
                                     |  HintedHandoff          |
                                     |  AntiEntropy            |
                                     +-----+-------------+-----+
                                           |             |
                                        +--v--+       +--v--+
                                        | n2  |       | n3  |
                                        +-----+       +-----+
```

A write with rf=3 at QUORUM:

1. the client hashes the key and connects to a node that owns it
2. that node coordinates: reads the current clock off the replica set, stamps the
   write with its own increment, sends RPUT to all three replicas in parallel
3. it returns once 2 of 3 ack. the third keeps going in the background, and if it
   fails (or was already known to be down) the coordinator writes a hint for it
4. when the failure detector sees that node come back, the hints get replayed

### Partitioning

Every node gets 128 hashed token positions on a 63 bit ring. A key's replicas are
the first N distinct nodes clockwise from its hash. Removing a node only moves the
keys that node owned.

The hash is FNV-1a followed by the murmur3 finalizer. FNV on its own was a bad
time: tokens like `n1#0`, `n1#1` hash to values right next to each other, so a
node's tokens clump together and one node ended up owning 46% of a four node
keyspace. The `keys spread evenly over virtual nodes` test is what caught it. The
mask to 63 bits is so Java's signed TreeMap and C++'s unsigned std::map order the
ring identically.

### Consistency

ONE, QUORUM or ALL, per request. QUORUM on both sides means W + R > N, so the read
set overlaps the write set and you see the last acked write. ONE gives that up in
exchange for staying available when most of a replica set is gone.

Every version carries a vector clock. If one clock descends from the other the
descendant wins. If they're concurrent it falls back to last writer wins, tie
broken on content so every replica picks the same winner without talking to
anyone. Deletes are tombstones so they get ordered like any other version instead
of quietly losing to a concurrent write.

### Failures

Nodes heartbeat each other. Three missed pings marks a peer down, one good ping
marks it up and kicks off the hint handoff. Hints live in their own log per target
so they survive the coordinator crashing too, and the log is only cleared once
every hint has been accepted.

Liveness never changes the ring. Owners come from the hash alone so every node
agrees on them; liveness only decides whether a write goes over the network now or
gets parked.

Three things converge replicas: hinted handoff when a node returns, read repair on
the read path, and anti entropy in the background. Anti entropy compares a digest
of the keys two nodes both replicate before pushing anything, so a healthy cluster
costs one small RPC per peer per round.

### Durability

Every accepted write is appended to the log before it's visible, and startup
replays it. Records are checksummed, so one that was half written when the process
died fails its checksum and gets dropped instead of breaking recovery. The log
gets compacted to one record per live key once it grows past a threshold.

Applying a record goes through the same reconcile as everything else, which makes
it idempotent and order independent. That's what makes replaying hints, repeating
a read repair and re-pushing anti entropy safe.

### Threads

`ConcurrentHashMap.compute` gives per key atomicity without a global lock;
compaction takes a write lock while normal writes take the read lock. Connection
handlers and coordinator fan out use separate pools, because sharing one deadlocks
the moment every thread is blocked waiting on a peer. Connections between nodes are
pooled per peer and dropped on error.

One thing that cost me an evening: a stopped node kept answering heartbeats, so
nobody ever noticed it had died. A handler thread parked in `readLine()` can't be
interrupted, so `NodeServer.close()` has to close the open sockets itself.

## Protocol

One request per line, one response per line, connections stay open. Keys have no
whitespace, values are escaped so they can hold anything.

| request | response |
| --- | --- |
| `PUT <key> <ONE\|QUORUM\|ALL> <value>` | `OK <clock>` or `ERR <reason>` |
| `GET <key> <cl>` | `VALUE <clock> <ts> <value>`, `NOTFOUND`, or `ERR` |
| `DEL <key> <cl>` | `OK <clock>` or `ERR <reason>` |
| `OWNERS <key>` | `OWNERS n1,n2,n3` |
| `STATUS` | `STATUS id=n1 keys=42 rf=3 peers=n1:SELF,n2:UP,n3:DOWN hints=n3:7` |
| `PING` | `PONG` |

Between replicas: `RPUT`, `RGET`, `RDIGEST`. It's all text, so `nc 127.0.0.1 7101`
works fine as a client.

## Tests

```bash
make test
make test-java
make test-cpp
./scripts/cross_check.sh n1,n2,n3,n4,n5 3 5000
```

The Java side covers the ring, vector clocks and the log, then starts a real three
node cluster inside one JVM over real sockets and checks that a quorum write lands
on all three replicas, that quorum writes keep working with a node down and the
node catches up when it returns, that QUORUM actually refuses when it can't reach
a quorum while ONE keeps serving, that a node rebuilds from its log with no peers
running, that deletes replicate, that 8 concurrent clients across 3 nodes lose
nothing, and that anti entropy alone repairs a stale replica once the hints are
deleted.

The C++ side covers the codec, the ring, and the client (request encoding,
response parsing, owner-preferred routing, failover) against a mock node running
in the same process, so it doesn't need a JVM.

`cross_check.sh` diffs `dkv.RingDump` against `dkv_ringdump`. If either hash or
ring walk drifts, CI fails.

## Numbers

`dkvbench`, 4 threads, 70% reads, QUORUM, three nodes on loopback in a container.
This measures the store, not a network.

| | throughput | p50 | p99 | errors |
| --- | --- | --- | --- | --- |
| healthy | ~4.7k ops/s | 0.38 ms | 8.0 ms | 0 |
| one node down | ~6.8k ops/s | 0.30 ms | 5.3 ms | 0 |

Degraded is faster, which surprised me at first but makes sense: with a replica
gone the coordinator only waits on one remote ack instead of two, and writes to a
node already known to be dead skip the network entirely. Zero errors in both runs
is the part that matters.

## Layout

```
java/src/dkv/     nodes
  ConsistentHashRing  partitioning
  VectorClock         causality
  VersionedValue      versions, tombstones, merge rules
  StorageEngine       map + WAL
  WriteAheadLog       append, replay, compaction
  Coordinator         fan out, quorums, read repair
  ReplicaTransport    node to node rpc
  FailureDetector     heartbeats
  HintedHandoff       hints for dead replicas
  AntiEntropy         background repair
  NodeServer          tcp
  Node / Main         wiring
  Client / Cli        java client
java/test/dkv/    tests, no junit
cpp/include/dkv/  codec.hpp, ring.hpp, client.hpp
cpp/src/          client, dkvctl, dkvbench, ringdump
cpp/tests/        tests, no gtest
scripts/          run_cluster, stop_cluster, demo, cross_check
```

## What it doesn't do

Quorums aren't consensus. A write that misses its quorum returns ERR, but it may
already be durable on the replicas that did accept it, so the error means "not
confirmed", not "not applied". Atomic commit needs Raft or Paxos; this takes the
Dynamo style availability trade instead.

Last writer wins throws away one side of a conflict. The clocks detect it, the
resolution then discards it. Returning both versions to the client, or using CRDT
values, would keep them.

Membership is static, nodes are configured up front. Adding one live would need
gossip plus streaming the ranges that moved.

Anti entropy compares one digest per pair rather than a Merkle tree, so a mismatch
re-pushes a batch of keys instead of only the ranges that differ.

Also: no auth, no TLS, single key operations only, and values live in memory with
the log as the durable copy, so the working set has to fit in the heap.

## License

MIT.
