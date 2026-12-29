# Kafkait

A small message broker in plain Java 21, built from scratch to learn how Kafka works inside.

Programs send it messages over the network. It saves them to disk in order, and anyone can read them back by number, even after a crash.

## See it survive

You need Java 21 and Maven.

```sh
./kafkait demo
```

In about 15 seconds, it kills a real server three times with `kill -9` while it is saving messages, then checks that every confirmed message is still there. After that, it kills one of three consumers, and the other two finish its work.

## Try it yourself

```sh
mvn compile
./kafkait serve
```

In a second terminal:

```sh
./kafkait create payments 3                       # a topic with 3 partitions
./kafkait topics                                  # every topic and its number of partitions
./kafkait produce payments customer-42 "paid 500" # prints the partition and offset
./kafkait fetch payments 2 0                      # paid 500
./kafkait read payments 2 0                       # partition 2, from offset 0 to the end
./kafkait readAll payments                        # every message, from the beginning
./kafkait consume payments ledger                 # prints new messages as they arrive
```

While the server runs, open http://localhost:9096 to see how far behind each group is:

![Dashboard with four consumer groups and the lag in each partition](images/dashboard.png)

Below that, it shows how many messages each partition holds:

![Dashboard table with the number of messages in each partition](images/dashboard-partitions.png)

Now kill the server with `kill -9`, start it again, and fetch the same message. It is still there.

## How it works

Imagine a shop. When someone pays, the email service and the accounts service both need to know. The shop could call each of them, but if one is down, it misses the payment.

So the shop sends a message to a broker instead. The broker saves it, and each service reads it when it's ready. That is what Kafka does, and Kafkait is a small version of it.

### 1. Messages go into a topic

A **topic** is a named list of messages, such as `payments`. It is split into **partitions**, so that several programs can share the reading.

Here are five payments, sent to a topic with 3 partitions. The customer's name is the **key**:

```
partition 0:   0 asha paid 500 │ 1 ravi paid 200 │ 2 asha refund 500 │ 3 ravi paid 50
partition 1:   0 meera paid 900
partition 2:   (empty)
```

- New messages always go at the end. The number in front of each one is its **offset**.
- The same key always goes to the same partition. So Asha's refund always comes after her payment.
- Different keys can share a partition, like Asha and Ravi. There is no fixed order between partitions.

The key is shown here to make it clear. It only picks the partition, and isn't saved with the message.

### 2. Consumers read them

A **consumer** is a program that reads messages. Reading doesn't delete anything, so many programs can read the same ones.

Consumers work in **groups**. Each group gets every message, and the consumers inside a group split the partitions:

```
group "email"       consumer A reads partitions 0 and 2
                    consumer B reads partition 1

group "accounts"    consumer C reads partitions 0, 1 and 2
```

If B dies, A takes over partition 1. This is called a **rebalance**.

### 3. Each group remembers its place

After processing a message, a consumer **commits**: it saves the offset to read next, like a bookmark. After a restart, it continues from there.

If it crashes after processing a message but before committing, it reads that message again. So a message can arrive twice, but it isn't skipped. This is called **at-least-once** delivery.

### 4. Everything is saved to disk

Each partition is a folder of files, and new messages are added at the end. The broker confirms a message only after writing it to the file. If the broker crashes, it reads the files again when it starts.

### Where this is in the code

A message passes through these classes, from top to bottom:

| Class | Question it answers |
|---|---|
| `Server` | What is this client asking for? |
| `Broker` | Which topic? |
| `Topic` | Which partition? |
| `Log` | Which file of that partition? |
| `Segment` | Where in the file? |
| `Record` | What does the message look like as bytes? |

Two more take care of groups: `GroupCoordinator` decides who reads which partition, and `OffsetStore` keeps the bookmarks.

On disk, each message has its length in front, to show where it ends, and a checksum, to detect damage:

```
[length: 4 bytes][checksum: 4 bytes][message]
```

### How real Kafka is different

The ideas above are the same in Kafka. The biggest difference is that Kafka runs on several machines and keeps copies of each partition, so it can survive losing a whole machine. It also deletes old messages after a set time, and reads and writes them in batches to be faster.

## What it can do

- **Keep order where it matters.** Messages with the same key stay in order.
- **Share work.** Consumers in a group split the partitions, and take over when one dies or gets stuck.
- **Survive crashes.** A half-written message is cut off on startup. A copy of the cut bytes is kept, in case they were damaged and not half-written.
- **Detect damage.** Every message has a CRC32C checksum.
- **Find messages quickly.** The index stores every 100th position, so it stays small.
- **Trade speed for safety.** Sync to disk on every write, or on a timer.
- **Serve many clients at once.** Tested with 50 clients sending 5,000 messages.

## How fast is it?

Messages of 100 bytes, on a laptop with an Intel i5-1135G7 and an SSD:

| | Messages per second | Median | p99 |
|---|---:|---:|---:|
| Log only, sync every write | 1,290 | 0.730 ms | 1.355 ms |
| Log only, sync every 10 ms | 598,554 | 0.001 ms | 0.005 ms |
| Log only, sync every 100 ms | 735,351 | 0.001 ms | 0.004 ms |
| Log only, sync every 1000 ms | 728,315 | 0.001 ms | 0.004 ms |
| Network, 1 client, sync every 100 ms | 10,589 | 0.067 ms | 0.791 ms |
| Network, 50 clients, sync every 100 ms | 117,991 | 0.332 ms | 2.371 ms |
| Network, 50 clients, sync every write | 2,587 | 18.332 ms | 26.235 ms |

"Log only" skips the network and has one writer. The network tests use a topic with 3 partitions, and the clients run on the same laptop. This is one run, so expect different numbers on yours: `./kafkait bench`.

## What I learned

**A crash can't be caught.** After `kill -9`, no `catch` or `finally` runs, so recovery has to happen on the next startup. [A test](src/test/java/dev/kafkait/log/CrashTest.java) kills a real process while it is writing, then checks that every confirmed message is still there.

**Safety has a price.** Forcing every write to disk took the log from about 735,000 messages per second to about 1,290. That is why it is a setting.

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
