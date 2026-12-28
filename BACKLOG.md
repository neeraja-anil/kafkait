# Kafkait: stories and tasks

**Goal:** as a backend developer, I want to build a small message broker in plain Java, so that I can explain and demo how Kafka works inside.

Build the stories in order. Story 3 is the first shareable version.

## Story 1: Append-only segment
*As a producer, I want messages saved in order, so that I can read any of them back by offset.*

- [x] 1.1 Set up Maven, Java 21, JUnit and a Git repo
- [x] 1.2 Define the record format: `[length][checksum][message]`
- [x] 1.3 Write `append()`, returning the offset
- [x] 1.4 Write `read(offset)` with a checksum check
- [x] 1.5 Test empty, large, corrupt and missing messages

**Done when:** 10,000 messages read back correctly after a clean restart.

## Story 2: Segments and crash recovery
*As an operator, I want the broker to recover from a crash, so that acknowledged messages aren't lost.*

- [x] 2.1 Start a new segment file at a size limit
- [x] 2.2 Add a sparse index and use it for reads
- [x] 2.3 On startup, cut off any half-written last record
- [x] 2.4 Rebuild a missing or damaged index
- [x] 2.5 Add an fsync setting: every write or every N ms

**Done when:** all acknowledged messages survive a force-kill mid-write.

## Story 3: TCP server
*As a client app, I want to connect over the network, so that I can send and fetch messages remotely.*

- [x] 3.1 Design the request and response format
- [x] 3.2 Build the server using virtual threads
- [x] 3.3 Handle `PRODUCE` and `FETCH`
- [x] 3.4 Build a small Java client and CLI
- [x] 3.5 Handle bad requests, disconnects and shutdown

**Done when:** 50 clients can produce at once without lost or mixed-up messages.

## Story 4: Topics and partitions
*As a producer, I want messages with the same key kept in order, so that related events are processed correctly.*

- [x] 4.1 Create topics with N partitions, one segment each
- [x] 4.2 Route by key hash, or round-robin without a key
- [x] 4.3 Add `CREATE_TOPIC` and `METADATA`
- [x] 4.4 Reload topics on restart
- [x] 4.5 Test ordering per key

**Done when:** each key always lands in one partition, in order.

## Story 5: Consumer groups
*As a consumer, I want to share work with my group and resume where I left off, so that processing can scale and survive restarts.*

- [x] 5.1 Save committed offsets per group and partition
- [ ] 5.2 Add join, leave and heartbeat
- [ ] 5.3 Assign partitions to members
- [ ] 5.4 Rebalance when a member joins, leaves or dies
- [ ] 5.5 Reject commits from outdated members

**Done when:** after one of three consumers is killed, the others take over from its last commit.

Tip: do 5.1 first with fixed partition assignment, then add rebalancing.

## Story 6: Benchmark and demo
*As a new user,I want to run a demo and see its performance numbers quickly, so that I can understand how it works and how well it holds up.*

- [ ] 6.1 Measure throughput and p99 latency for each fsync setting
- [ ] 6.2 Build a dashboard for partitions, offsets and lag
- [ ] 6.3 Script the "kill the broker" demo
- [ ] 6.4 Write the README with a diagram, trade-offs and limits
- [ ] 6.5 Record a 60-second video

**Done when:** a stranger can run the demo from the README with one command.

## Out of scope for v1
Replication, leader election and exactly-once delivery.
