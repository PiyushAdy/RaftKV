# RaftKV

RaftKV is a distributed key-value store written in Go. It supports three operations over gRPC. You can set a value with `Put`, add to it with `Append`, or read it back with `Get`.

The store keeps a copy of the data on each node. If the leader crashes, the remaining nodes elect a replacement and the Go client retries any unfinished request. A three-node cluster can keep serving requests with one node down, and a five-node cluster can tolerate two failures.

The [Raft implementation](pkg/raft) follows Diego Ongaro and John Ousterhout’s paper [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf). Figure 2 was the main reference for leader elections, log replication and the rules for committing entries.

## Quickstart

On Linux with Go 1.24 or later, try the benchmark from the project root.

```sh
make bench
```

This builds the binaries and starts temporary three- and five-node clusters. It measures reads and writes, then kills the leader 10 times per cluster to see how quickly the client can read again. It prints the results and cleans up when it finishes.

To run the tests, use `make test`. This runs `go vet` and repeats the test suite five times with the race detector, which requires a C compiler.

For a cluster you can use from your own Go code, start three nodes with Docker Compose.

```sh
docker compose --profile 3 up -d --build
```

Import `raftkv/pkg/kv` in your Go code and pass the node addresses to the [client](pkg/kv/client.go). It finds the leader automatically.

```go
client, err := kv.Dial([]string{"127.0.0.1:7300", "127.0.0.1:7301", "127.0.0.1:7302"})
```

Run `docker compose --profile 3 down` to stop the cluster and keep its data. For five nodes, use profile `5` and ports 7500–7504. Keep the cluster on a trusted network because the gRPC endpoints have no authentication or TLS.

## Architecture

Each node has its own in-memory map and a persistent Raft log. The leader decides the order of operations, and every node applies committed entries to its map in that same order.

```mermaid
flowchart LR
    C[Go client] -->|gRPC| L[Leader]
    L -->|Replicate| A[Follower A]
    L -->|Replicate| B[Follower B]
    L -->|Majority commit| M[KV map]
    M -->|Result| C
```

For example, when you append to a value in a three-node cluster, the leader writes the operation to its log and sends it to both followers. Once one follower has also saved it, two of the three nodes have the entry. The leader can now commit the append, apply it locally and reply to the client.

Reads go through the log too. This costs an extra round trip, but it keeps reads **linearizable**. An isolated leader can’t get a majority, so it can’t return an outdated value after a new leader has accepted a write.

When the log reaches the configured size, the node saves a snapshot of its map and discards the log entries the snapshot covers. The snapshot also records each client’s last request number and result. If the leader crashes after committing an append but before replying, the new leader can recognize the retry and return the saved result without appending twice.

## Benchmarks

Both clusters ran on Fedora 44 with an AMD Ryzen 7 7735HS.

A single client sent 1,000 requests per operation, one at a time, using one key and 64-byte values.

| Nodes | Operation | ops/s | p50 (ms) | p95 (ms) | p99 (ms) |
|---:|:---|---:|---:|---:|---:|
| 3 | Put | 150.3 | 6.533 | 7.723 | 10.261 |
| 3 | Get | 151.9 | 6.412 | 7.705 | 9.823 |
| 5 | Put | 131.0 | 7.545 | 8.992 | 10.779 |
| 5 | Get | 131.8 | 7.513 | 8.931 | 11.329 |

Failover time includes the election and the time the client takes to find the new leader. Each trial started when the benchmark killed the leader with `SIGKILL` and ended when the first read succeeded through its replacement. With 10 trials per cluster, p95 is the slowest observed trial.

| Nodes | p50 (ms) | p95 (ms) |
|---:|---:|---:|
| 3 | 424.657 | 884.884 |
| 5 | 454.556 | 814.891 |

The [history checker](internal/history/history.go) found **0 linearizability violations** across 140 operations during failover.
