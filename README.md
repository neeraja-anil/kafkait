# Kafkait

A small message broker in plain Java 21, built from scratch to learn how Kafka works inside.

Programs send it messages over the network. It saves them to disk in order, and anyone can read them back by number, even after a crash.

## Try it

You need Java 21 and Maven.

```sh
mvn compile
./kafkait serve
```

In a second terminal:

```sh
./kafkait create payments 3                       # a topic with 3 partitions
./kafkait produce payments customer-42 "paid 500" # prints the partition and offset
./kafkait fetch payments 2 0                      # paid 500
./kafkait consume payments ledger                # prints new messages as they arrive
```

Now kill the server with `kill -9`, start it again, and fetch the same message. It is still there.

## How it works

```
client ──► Server ──► Broker ──► Topic ──► Log ──► Segment ──► disk
           network    picks a    picks a   picks    reads and
                      topic      partition a file   writes it
```

| Part | Job |
|---|---|
| `Server` | Gives each client its own virtual thread |
| `Broker` | Creates topics and finds them again after a restart |
| `Topic` | Sends messages with the same key to the same partition |
| `Log` | One partition: splits messages across files and finds the right one |
| `Segment` | One file of messages, plus a small index |
| `Record` | One message as bytes, with a checksum |

A message on disk looks like this:

```
[length: 4 bytes][checksum: 4 bytes][message]
```

## What it can do

- **Keep order where it matters.** Messages with the same key stay in order.
- **Share work.** Consumers in a group split the partitions, and take over when one dies or gets stuck.
- **Survive crashes.** A half-written message is removed on startup.
- **Detect damage.** Every message has a CRC32C checksum.
- **Find messages quickly.** The index stores every 100th position, so it stays small.
- **Trade speed for safety.** Sync to disk on every write, or on a timer.
- **Serve many clients at once.** Tested with 50 clients sending 5,000 messages.

## What I learned

**A crash can't be caught.** After `kill -9`, no `catch` or `finally` runs, so recovery has to happen on the next startup. [A test](src/test/java/dev/kafkait/log/CrashTest.java) kills a real process while it is writing, then checks that every confirmed message is still there.

**Safety has a price.** Forcing every write to disk took my SSD from about 600,000 small writes per second to about 1,350. That is why it is a setting.

**Small network writes can be slow.** My first version sent each request in three pieces, and TCP held some of them back for about 40 ms. Sending each request in one write fixed it.

## What it doesn't do yet

- Cleaning up old commits
- Copies on several machines
- Logins or encryption, so it only accepts connections from your own computer

With the default timer, a power cut can lose roughly the last 100 ms of messages. A crash of the broker alone does not.

## Run the tests

```sh
mvn test
```

---

A learning project, not affiliated with Apache Kafka.
