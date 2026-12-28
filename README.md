# Java Redis-Compatible In-Memory Database

A Redis-compatible in-memory database server built from scratch in Java, implementing the Redis Serialization Protocol (RESP), TCP socket communication, concurrent client handling, and a wide range of Redis data structures and commands.

![Java](https://img.shields.io/badge/Java-25-orange?logo=openjdk)
![Redis](https://img.shields.io/badge/Redis-Compatible-red?logo=redis)
![Maven](https://img.shields.io/badge/Maven-Build-blue?logo=apachemaven)
![Networking](https://img.shields.io/badge/Networking-TCP%20Sockets-green)
![Protocol](https://img.shields.io/badge/Protocol-RESP-purple)

---

## Overview

This project is an implementation of a Redis-inspired in-memory database server developed from scratch in Java.

The goal was to understand how Redis works internally by building a server that communicates with Redis clients over TCP, processes commands using the Redis Serialization Protocol (RESP), manages different data structures in memory, and returns protocol-compatible responses.

Starting with basic commands such as `PING`, `SET`, and `GET`, the implementation gradually evolved to support more advanced database functionality, including:

- Multiple Redis data structures.
- Key expiration and time-based operations.
- Concurrent client connections.
- Publish/Subscribe messaging.
- Bitmap operations.
- Sorted sets and geospatial commands.
- Transactions and optimistic concurrency using WATCH.
- Replication-related commands and synchronization.
- RDB loading and Append-Only File (AOF) persistence.
- Authentication and Access Control List (ACL) commands.

The project focuses on understanding the internal mechanics of a database server, from low-level networking and protocol parsing to data management and distributed-system concepts.

## Features

### 1. TCP Server and Concurrent Connections

- TCP server running on port `6379` by default.
- Accepts connections from multiple Redis clients.
- Uses a dedicated thread for each connected client.
- Maintains shared database state across client connections.
- Handles client communication through socket input and output streams.

### 2. Redis Serialization Protocol (RESP)

Implements RESP-based client-server communication.

- Parses RESP arrays and bulk strings.
- Extracts command names and arguments.
- Calculates string lengths using UTF-8 byte lengths.
- Generates RESP-compatible responses.
- Supports nested array responses for commands that return structured data.

### 3. String Operations

Supports fundamental Redis string operations:

| Command | Description |
|---|---|
| `PING` | Checks server connectivity. |
| `ECHO` | Returns the supplied message. |
| `SET` | Stores a string value. |
| `GET` | Retrieves a stored value. |
| `INCR` | Increments an integer value. |
| `STRLEN` | Returns the length of a string. |
| `TYPE` | Returns the type of a stored key. |

**Key expiration:**

- Supports expiration through `SET` with `EX` and `PX` options.
- Tracks expiration timestamps.
- Handles expiration when retrieving stored values.

### 4. Lists

Implements Redis list operations using Java's concurrent collection utilities.

| Command | Description |
|---|---|
| `RPUSH` | Appends one or more elements to a list. |
| `LPUSH` | Prepends one or more elements to a list. |
| `LLEN` | Returns the length of a list. |
| `LPOP` | Removes and returns elements from the beginning. |
| `LRANGE` | Retrieves elements within a specified index range. |
| `BLPOP` | Blocks until an element becomes available or the timeout expires. |

### 5. Sorted Sets

Implements sorted sets using member-score associations.

| Command | Description |
|---|---|
| `ZADD` | Adds members with associated scores. |
| `ZSCORE` | Retrieves the score of a member. |
| `ZRANK` | Retrieves the rank of a member. |
| `ZRANGE` | Returns members ordered by score. |
| `ZREM` | Removes one or more members. |
| `ZCARD` | Returns the number of members. |

Supports score-based ordering and lexicographical ordering for members with equal scores.

### 6. Bitmap Operations

Implements bit-level operations on string values.

| Command | Description |
|---|---|
| `SETBIT` | Sets a bit at a specified offset. |
| `GETBIT` | Retrieves a bit at a specified offset. |
| `BITCOUNT` | Counts set bits within a string or specified range. |
| `BITOP` | Performs supported bitmap operations between strings. |

Supports bitwise operations including AND and OR, including operands of different lengths.

### 7. Geospatial Operations

Implements Redis-style geospatial functionality using coordinate encoding and distance calculations.

| Command | Description |
|---|---|
| `GEOADD` | Stores longitude and latitude coordinates for members. |
| `GEOPOS` | Retrieves the coordinates of stored members. |
| `GEODIST` | Calculates the distance between two members. |
| `GEOSEARCH` | Searches for members within a specified radius. |

The implementation uses geospatial score encoding and geographical distance calculations based on the Earth's radius.

### 8. Publish / Subscribe

Implements a basic Redis Pub/Sub messaging mechanism.

| Command | Description |
|---|---|
| `SUBSCRIBE` | Subscribes a client to one or more channels. |
| `UNSUBSCRIBE` | Removes channel subscriptions. |
| `PUBLISH` | Publishes messages to subscribed clients. |
| `PING` | Supports the subscribed-client response format. |

Features include:

- Channel-based subscriber management.
- Multiple subscriptions per client.
- Message delivery to subscribed clients.
- Subscriber count tracking.
- Separate subscribed-client command handling.

### 9. Streams

Implements Redis stream functionality for storing and retrieving ordered entries.

| Command | Description |
|---|---|
| `XADD` | Adds an entry to a stream. |
| `XRANGE` | Retrieves entries within an ID range. |
| `XREAD` | Reads new entries from one or more streams. |

Supports stream entry IDs, field-value pairs, range-based retrieval and blocking reads.

### 10. Transactions and Concurrency Control

Implements Redis transaction-related functionality.

- `MULTI` – Starts a transaction.
- `EXEC` – Executes queued commands.
- `DISCARD` – Discards queued commands.
- `WATCH` – Monitors keys for modifications.

Uses key-version tracking and optimistic concurrency control to detect modifications to watched keys before transaction execution.

### 11. Replication

Includes master-replica replication functionality and related commands.

| Command | Description |
|---|---|
| `INFO` | Returns server information, including replication details. |
| `REPLCONF` | Handles replication configuration and acknowledgement communication. |
| `PSYNC` | Handles partial synchronization requests. |
| `WAIT` | Waits for replica acknowledgements. |

Includes replication offset tracking, replica registration, write-command propagation and acknowledgement management.

### 12. Persistence

Includes RDB loading and Append-Only File (AOF) functionality.

**RDB:**
- Loads database data from an RDB file during startup.
- Handles RDB metadata and database selection information.
- Supports string entries and their expiration metadata.
- Restores valid, non-expired key-value entries into memory.

**AOF:**
- Supports configurable append-only persistence.
- Initializes the AOF storage directory and file.
- Records write commands.
- Replays stored commands during startup to restore database state.

### 13. Authentication and ACL

Implements basic authentication and default-user ACL functionality.

| Command | Description |
|---|---|
| `AUTH` | Authenticates a client using username and password. |
| `ACL WHOAMI` | Returns the current ACL username. |
| `ACL GETUSER` | Retrieves default-user information. |
| `ACL SETUSER` | Configures supported default-user password rules. |

Includes password hashing and per-connection authentication state.

---

## Architecture

The application follows a layered command-processing approach, with networking, protocol parsing, command execution and data management handled by separate components.

### High-Level Architecture

```text
                 Redis CLI / Client
                         |
                         | TCP Connection
                         |
                         v
                Java Redis Server
                   Main.java
                         |
                         v
                ConnectThread
             (Client Connection)
                         |
                         v
                   RespParser
              (RESP Deserialization)
                         |
                         v
                 CommandHandler
               (Command Dispatch)
                         |
             +-----------+-----------+
             |           |           |
             v           v           v
          Strings      Lists     Sorted Sets
             |           |           |
             +-----------+-----------+
                         |
             +-----------+-----------+
             |           |           |
             v           v           v
          Streams     Bitmaps   Geospatial
                         |
                         v
                Shared Database State
                         |
                         v
                RESP Response Encoding
                         |
                         v
                   Redis Client
```

### Project Structure

```text
codecrafters-redis-java/
│
├── src/
│   └── main/
│       └── java/
│           │
│           ├── Main.java
│           │
│           ├── CommandHandler.java
│           │
│           ├── RedisRdbLoader.java
│           │
│           └── ReplicationManager.java
│
├── Docs/
│   ├── Redis_Project_Study_Report.docx
│   └── Redis_Project_Complete_Study_Report.docx
│
├── pom.xml
├── your_program.sh
├── codecrafters.yml
└── README.md
```

### Core Components

**Main.java**

Responsible for starting the Redis server, configuring the listening port, accepting client connections and managing client threads.

Also contains the RESP parser, client connection handling and replication connection logic.

**CommandHandler.java**

The central command-processing component.

Responsible for:
- Command dispatch and validation.
- Executing Redis operations.
- Managing in-memory data structures.
- Generating RESP-compatible responses.
- Handling transactions, watched keys and command-specific logic.

**RedisRdbLoader.java**

Responsible for reading RDB files and restoring supported database entries during server initialization.

**ReplicationManager.java**

Manages replication-related state, including registered replicas, replication offsets, command propagation and replica acknowledgements.

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 25 | Core implementation language |
| TCP Sockets | Client-server communication |
| RESP | Redis Serialization Protocol |
| Java Threads | Concurrent client handling |
| Java Collections | In-memory data structures |
| ConcurrentHashMap | Shared state management |
| LinkedBlockingDeque | List operations and blocking behavior |
| Maven | Build and dependency management |
| Git & GitHub | Version control |

---

## Getting Started

### Prerequisites

Make sure the following tools are installed:

- Java Development Kit (JDK 25)
- Apache Maven
- Git
- Redis CLI (optional, for interacting with the server)

### 1. Clone the Repository

```bash
git clone https://github.com/officialayush21/redis-compatible-database.git
```

Navigate into the project directory:

```bash
cd redis-compatible-database
```

### 2. Build the Project

Compile and package the application using Maven:

```bash
mvn clean package
```

### 3. Start the Redis Server

Run the provided launcher:

```bash
./your_program.sh
```

The server listens on port `6379` by default.

On Windows, run the launcher through Git Bash or use the equivalent Maven/Java launch configuration.

### 4. Connect Using Redis CLI

Open another terminal and connect:

```bash
redis-cli -p 6379
```

You can now execute supported Redis commands.

---

## Usage Examples

### Basic String Operations

```redis
PING

SET name "Ayush"

GET name

INCR counter

STRLEN name
```

### Key Expiration

```redis
SET session "active" EX 60

GET session
```

### List Operations

```redis
RPUSH tasks "Learn Java" "Build Backend" "Practice DSA"

LRANGE tasks 0 -1

LPUSH tasks "Understand Redis"

LLEN tasks

LPOP tasks
```

### Sorted Set Operations

```redis
ZADD leaderboard 100 Ayush

ZADD leaderboard 200 Rahul

ZADD leaderboard 150 Aman

ZRANGE leaderboard 0 -1

ZSCORE leaderboard Ayush

ZRANK leaderboard Rahul

ZCARD leaderboard
```

### Bitmap Operations

```redis
SETBIT permissions 5 1

GETBIT permissions 5

BITCOUNT permissions
```

### Geospatial Operations

```redis
GEOADD locations 77.5946 12.9716 Bangalore

GEOADD locations 72.8777 19.0760 Mumbai

GEOPOS locations Bangalore

GEODIST locations Bangalore Mumbai km

GEOSEARCH locations FROMLONLAT 77.5946 12.9716 BYRADIUS 100 km
```

### Stream Operations

```redis
XADD events * user Ayush action login

XRANGE events - +

XREAD STREAMS
