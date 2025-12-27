# 🔗 P2P Distributed Hash Table (DHT) Node

A decentralized Peer-to-Peer (P2P) network implementation in Core Java that features a simplified Distributed Hash Table (DHT) for sharded data storage and retrieval.

## 🚀 Overview

This project demonstrates the core principles of Distributed Systems, Computer Networking, and Operating Systems. Each node in the network acts as both a TCP Client and a TCP Server, allowing for a fully decentralized architecture without a central authority.

### Key Features

- **Dual-Role Architecture**: Every node runs a `ServerThread` to accept incoming peer connections while simultaneously managing outgoing connections.
- **Hash-Based Routing**: Data is sharded across the network. Keys are hashed to determine which specific node is responsible for storing that piece of information.
- **Multithreaded Communication**: Uses a `ClientHandler` thread per connection to ensure non-blocking message processing.
- **Thread-Safe State**: Utilizes synchronized collections (`Collections.synchronizedMap`, `Set`) to prevent race conditions during concurrent peer updates.

## 🛠 Tech Stack

- **Language**: Java 8+
- **Networking**: Java Sockets (TCP/IP)
- **Concurrency**: Java Threads, Runnable, Synchronized Collections

## 📖 How it Works: The DHT Logic

1. **Node Identity**: Each node generates a unique `nodeId` based on the hash of its port number.

2. **Storage** (`store <key> <value>`):
   - The key is hashed to an ID.
   - If the ID matches the current node, it's stored in a local `HashMap`.
   - If the ID matches a peer, the command is routed to that peer via the Routing Table.

3. **Retrieval** (`find <key>`):
   - The node identifies the responsible peer via hashing.
   - A lookup request is sent across the network.
   - The responsible node replies with a `FOUND` or `NOT_FOUND` message.

## 🏃 Getting Started

### 1. Compile the Project

Open your terminal in the project directory and run:
```bash
javac P2PNode.java
```

### 2. Launch Multiple Nodes

To see the DHT in action, open three separate terminal windows to simulate three different machines.

**Terminal 1 (Node A):**
```bash
java P2PNode 9000
```

**Terminal 2 (Node B):**
```bash
java P2PNode 9001
```

**Terminal 3 (Node C):**
```bash
java P2PNode 9002
```

## 🧪 Testing the Network

### Step 1: Connect the Peers

In **Terminal 2**, connect to Terminal 1:
```
connect 9000
```

In **Terminal 3**, connect to Terminal 2:
```
connect 9001
```

### Step 2: Store Data (Sharding)

In **Terminal 1**, try to store a value:
```
store username aditya
```

Observe the logs. If the hash of "username" doesn't match Node 9000's ID, you will see:
```
[Node] Routing STORE to peer with ID X
```

### Step 3: Find Data

Go to any other terminal and try to retrieve the data:
```
find username
```

The network will route the request to the correct node, and you will receive:
```
>>> [DHT] Value found on network: username = aditya
```

### Step 4: Chat (Broadcast)

Type any text that doesn't start with a command:
```
Hello everyone!
```

This message will be broadcast to all directly connected peers.

## 🧠 Learning Outcomes

- **Socket Programming**: Gained deep insight into TCP handshakes and persistent stream-based communication.
- **Concurrency**: Handled the "Producer-Consumer" problem where multiple peers send data to a single shared local store.
- **Distributed Logic**: Implemented a basic version of the Chord or Kademlia routing concepts (mapping keys to nodes).

## 📝 Command Reference

| Command | Description | Example |
|---------|-------------|---------|
| `connect <port>` | Connect to another node | `connect 9001` |
| `store <key> <value>` | Store a key-value pair in the DHT | `store username aditya` |
| `find <key>` | Retrieve a value from the DHT | `find username` |
| `peers` | List all connected peers | `peers` |
| `exit` | Disconnect and shut down the node | `exit` |

## 🏗 Architecture Diagram
```
┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│  Node 9000  │◄───────►│  Node 9001  │◄───────►│  Node 9002  │
│             │         │             │         │             │
│ Server:9000 │         │ Server:9001 │         │ Server:9002 │
│ Client:Many │         │ Client:Many │         │ Client:Many │
└─────────────┘         └─────────────┘         └─────────────┘
      ▲                       ▲                       ▲
      │                       │                       │
      └───────────────────────┴───────────────────────┘
              Distributed Hash Table (DHT)
```

## 🔧 Implementation Details

### Core Components

1. **P2PNode**: Main class that initializes the node and handles user input
2. **ServerThread**: Accepts incoming peer connections
3. **ClientHandler**: Manages communication with a single peer
4. **Routing Table**: Maps node IDs to peer connections for efficient routing

### Thread Safety

The implementation uses synchronized collections to ensure thread-safe operations:
- `Collections.synchronizedMap()` for the local data store
- `Collections.synchronizedSet()` for the peer connection set
- Synchronized blocks for critical sections during routing table updates

## 🐛 Known Limitations

- Basic fault tolerance (no node failure recovery)
- Simplified hash function (may not provide uniform distribution)
- No replication (data loss if responsible node disconnects)
- Limited to local network testing

## 🚧 Future Enhancements

- [ ] Implement node failure detection and recovery
- [ ] Add data replication for fault tolerance
- [ ] Implement consistent hashing for better load distribution
- [ ] Add encryption for secure communication
- [ ] Create a web-based monitoring dashboard

## 📄 License

This project is open source and available under the [MIT License](LICENSE).

## 👤 Author

**Aditya**

## 🤝 Contributing

Contributions, issues, and feature requests are welcome! Feel free to check the issues page.

## ⭐ Show your support

Give a ⭐️ if this project helped you understand distributed systems!

---

**Note**: This is an educational project designed to demonstrate P2P networking concepts. It is not production-ready and should be used for learning purposes only.