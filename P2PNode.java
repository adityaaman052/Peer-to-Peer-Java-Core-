/*
 * P2PNode.java
 *
 * This is the foundational code for a Peer-to-Peer (P2P) network node,
 * which is the building block for a Distributed Hash Table (DHT).
 *
 * This program demonstrates two core OS/Networking concepts:
 * 1. Concurrency: It launches a separate thread (ServerThread) to listen
 * for incoming connections, so it doesn't block the main thread.
 * 2. Client-Server Duality: The program acts as BOTH a server (listening)
 * and a client (sending messages) at the same time.
 *
 * This version adds basic DHT functionality:
 * - 'store <key> <value>' command to store data on the network.
 * - 'find <key>' command to retrieve data from the network.
 *
 * See README.md for instructions on how to compile and run.
 */

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashSet;
import java.util.Set;
import java.util.Collections;
import java.util.Map;
import java.util.HashMap;
import java.io.IOException;

public class P2PNode {

    // --- Node Configuration ---
    private int serverPort; // Port this node listens on
    private int nodeId;     // This node's unique ID
    private static final int KEYSPACE_SIZE = 16; // We'll use a small keyspace (0-15)

    // We keep a thread-safe set of all writers to other nodes we are connected to.
    private Set<PrintWriter> connectedWriters = Collections.synchronizedSet(new HashSet<>());

    // --- DHT Data Structures ---
    // A thread-safe HashMap to store our local key-value pairs.
    private Map<String, String> localStore = Collections.synchronizedMap(new HashMap<>());
    
    // The new "Routing Table". Maps a peer's nodeId to its writer.
    private Map<Integer, PrintWriter> peerRoutingTable = Collections.synchronizedMap(new HashMap<>());

    /**
     * Simple hash function to map a string to an ID in our keyspace.
     * @param input The string to hash (e.g., a port number or a key)
     * @return An integer ID between 0 and (KEYSPACE_SIZE - 1)
     */
    private int hash(String input) {
        // Simple hash: sum of chars, modulo the keyspace size
        // This is a "bad" hash, but good for simple demonstration
        return Math.abs(input.hashCode() % KEYSPACE_SIZE);
    }

    /**
     * Constructor.
     * @param serverPort The port this node should listen on.
     */
    public P2PNode(int serverPort) {
        this.serverPort = serverPort;
        // This node's ID is the hash of its port number
        this.nodeId = hash(String.valueOf(serverPort));
    }

    /**
     * Starts the node.
     * This will:
     * 1. Start the server thread to listen for incoming connections.
     * 2. Use the main thread to read user input for sending messages.
     */
    public void start() {
        // 1. Start the server thread
        new ServerThread().start();
        System.out.println("[Node] Listening for connections on port " + serverPort);
        System.out.println("[Node] This node's ID is: " + this.nodeId);

        // 2. Use main thread for user input (to act as a client)
        try (BufferedReader userInput = new BufferedReader(new InputStreamReader(System.in))) {
            System.out.println("[Node] --- P2P DHT Node (Sharded) ---");
            System.out.println("[Node] connect <port>      - Connect to a new peer");
            System.out.println("[Node] store <key> <value> - Store data on the network");
            System.out.println("[Node] find <key>          - Find data on the network");
            System.out.println("[Node] hash <text>         - Show the hash ID for any text");
            System.out.println("[Node] (or type any other message to chat)");

            while (true) {
                String line = userInput.readLine();
                if (line == null) {
                    break;
                }

                if (line.startsWith("connect ")) {
                    // User wants to connect to another node
                    try {
                        int peerPort = Integer.parseInt(line.split(" ")[1]);
                        connectToPeer("localhost", peerPort);
                    } catch (Exception e) {
                        System.err.println("[Client] Invalid connect command. Usage: connect <port>");
                    }
                } else if (line.startsWith("store ")) {
                    // User wants to store data.
                    handleStoreCommand(line);
                } else if (line.startsWith("find ")) {
                    // User wants to find data.
                    handleFindCommand(line);
                } else if (line.startsWith("hash ")) {
                    // User wants to test the hash function
                    try {
                        String[] parts = line.split(" ", 2);
                        if (parts.length == 2) {
                            String input = parts[1];
                            int id = hash(input);
                            System.out.println("[Node] Hash of '" + input + "' is " + id);
                        } else {
                            System.err.println("[Node] Usage: hash <text>");
                        }
                    } catch (Exception e) {
                        System.err.println("[Node] Error in hash command: " + e.getMessage());
                    }
                } else {
                    // User wants to broadcast a chat message
                    broadcast("MSG: " + line);
                }
            }
        } catch (IOException e) {
            System.err.println("[Node] Error reading from console: " + e.getMessage());
        }
    }

    /**
     * Connects this node to another peer.
     * This method runs on the main (user input) thread.
     * @param host The hostname of the peer (e.g., "localhost")
     * @param port The port the peer is listening on
     */
    private void connectToPeer(String host, int port) {
        try {
            Socket socket = new Socket(host, port);
            System.out.println("[Client] Connected to peer at " + host + ":" + port);

            // 1. Get a writer for this new connection and save it for broadcasting.
            PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);
            connectedWriters.add(writer);

            // 2. We ALSO need to listen for messages from this new peer.
            // We start a new ClientHandler thread to handle incoming messages.
            new ClientHandler(socket, writer).start();

            // 3. --- NEW DHT LOGIC ---
            // Send a HELLO message to the new peer to tell them our port/ID.
            writer.println("HELLO " + this.serverPort);

        } catch (IOException e) {
            System.err.println("[Client] Could not connect to peer: " + e.getMessage());
        }
    }

    /**
     * Sends a message to all connected peers. (Used for CHAT only)
     * @param message The message to send.
     */
    private void broadcast(String message) {
        // We must iterate over a synchronized set in a synchronized block
        synchronized (connectedWriters) {
            for (PrintWriter writer : connectedWriters) {
                writer.println(message);
            }
        }
    }

    // --- DHT Logic Methods (called by ClientHandler or main thread) ---

    /**
     * Handles the 'store' command from the user.
     * It hashes the key and routes the command to the correct node.
     */
    private void handleStoreCommand(String line) {
        try {
            String[] parts = line.split(" ", 3);
            if (parts.length != 3) {
                System.err.println("[Node] Invalid STORE command. Usage: store <key> <value>");
                return;
            }
            String key = parts[1];
            int keyId = hash(key);
            System.out.println("[Node] Hashed key '" + key + "' to ID " + keyId);

            if (keyId == this.nodeId) {
                // This key belongs to us! Store it locally.
                handleStore(line);
            } else {
                // This key belongs to another node. Route it.
                PrintWriter peerWriter = peerRoutingTable.get(keyId);
                if (peerWriter != null) {
                    System.out.println("[Node] Routing STORE to peer with ID " + keyId);
                    peerWriter.println(line); // Forward the exact command
                } else {
                    System.err.println("[Node] Error: No known peer with ID " + keyId + " to store this key.");
                }
            }
        } catch (Exception e) {
            System.err.println("[Node] Error in handleStoreCommand: " + e.getMessage());
        }
    }

    /**
     * Handles the 'find' command from the user.
     * It hashes the key and routes the command to the correct node.
     */
    private void handleFindCommand(String line) {
         try {
            String[] parts = line.split(" ", 2);
            if (parts.length != 2) {
                System.err.println("[Node] Invalid FIND command. Usage: find <key>");
                return;
            }
            String key = parts[1];
            int keyId = hash(key);
            System.out.println("[Node] Hashed key '" + key + "' to ID " + keyId);

            if (keyId == this.nodeId) {
                // This key *should* be on our node. Check locally.
                handleFind(line, null); // Pass null, response is for local user
            } else {
                // This key belongs to another node. Route it.
                PrintWriter peerWriter = peerRoutingTable.get(keyId);
                if (peerWriter != null) {
                    System.out.println("[Node] Routing FIND to peer with ID " + keyId);
                    peerWriter.println(line); // Forward the exact command
                } else {
                    System.err.println("[Node] Error: No known peer with ID " + keyId + " to find this key.");
                }
            }
        } catch (Exception e) {
            System.err.println("[Node] Error in handleFindCommand: " + e.getMessage());
        }
    }

    /**
     * Handles an incoming STORE command (routed from another peer or local).
     * @param line The full command, e.g., "store fruit apple"
     */
    private void handleStore(String line) {
        try {
            String[] parts = line.split(" ", 3);
            if (parts.length == 3) {
                String key = parts[1];
                String value = parts[2];
                localStore.put(key, value);
                System.out.println("[DHT] Stored: " + key + " -> " + value);
            } else {
                System.err.println("[DHT] Invalid STORE command: " + line);
            }
        } catch (Exception e) {
            System.err.println("[DHT] Error handling STORE: " + e.getMessage());
        }
    }

    /**
     * Handles an incoming FIND command (routed from another peer or local).
     * @param line The full command, e.g., "find fruit"
     * @param peerWriter The writer to send the response back to.
     * If null, the response is for the local user.
     */
    private void handleFind(String line, PrintWriter peerWriter) {
        try {
            String[] parts = line.split(" ", 2);
            if (parts.length == 2) {
                String key = parts[1];
                String value = localStore.get(key); // Check our local store
                
                if (peerWriter != null) {
                    // This request came from another peer
                    if (value != null) {
                        // We have the key! Send it back to the peer.
                        peerWriter.println("FOUND " + key + " " + value);
                    } else {
                        // We are responsible, but we don't have it.
                        peerWriter.println("NOT_FOUND " + key);
                    }
                } else {
                    // This request is from our local user
                    if (value != null) {
                        System.out.println(">>> [DHT] Value found locally: " + key + " = " + value);
                    } else {
                        System.out.println(">>> [DHT] Value not found for key: " + key);
                    }
                }
            } else {
                System.err.println("[DHT] Invalid FIND command: " + line);
            }
        } catch (Exception e) {
            System.err.println("[DHT] Error handling FIND: " + e.getMessage());
        }
    }

    /**
     * Handles a FOUND command (a response to a FIND)
     * @param line The full command, e.g., "FOUND fruit apple"
     */
    private void handleFound(String line) {
        try {
            String[] parts = line.split(" ", 3);
            if (parts.length == 3) {
                String key = parts[1];
                String value = parts[2];
                // Print it for the user who originally asked
                System.out.println(">>> [DHT] Value found on network: " + key + " = " + value);
            } else {
                System.err.println("[DHT] Invalid FOUND command: " + line);
            }
        } catch (Exception e) {
            System.err.println("[DHT] Error handling FOUND: " + e.getMessage());
        }
    }

    /**
     * Handles a NOT_FOUND command (a response to a FIND)
     * @param line The full command, e.g., "NOT_FOUND fruit"
     */
    private void handleNotFound(String line) {
        try {
            String[] parts = line.split(" ", 2);
            if (parts.length == 2) {
                String key = parts[1];
                System.out.println(">>> [DHT] Value not found on network for key: " + key);
            } else {
                System.err.println("[DHT] Invalid NOT_FOUND command: " + line);
            }
        } catch (Exception e) {
            System.err.println("[DHT] Error handling NOT_FOUND: " + e.getMessage());
        }
    }


    /**
     * This private inner class runs on its own thread.
     * Its only job is to listen on the ServerSocket and accept
     * new incoming connections from other peers.
     */
    private class ServerThread extends Thread {
        @Override
        public void run() {
            try (ServerSocket serverSocket = new ServerSocket(serverPort)) {
                while (true) {
                    // Wait and accept a new connection. This is a blocking call.
                    Socket clientSocket = serverSocket.accept();
                    
                    // A new peer has connected to us.
                    System.out.println("[Server] New peer connected from " + clientSocket.getRemoteSocketAddress());
                    
                    // 1. Get a writer for this new connection and save it.
                    PrintWriter writer = new PrintWriter(clientSocket.getOutputStream(), true);
                    connectedWriters.add(writer);
                    
                    // 2. Create and start a new ClientHandler thread for this new peer.
                    new ClientHandler(clientSocket, writer).start();

                    // 3. --- NEW DHT LOGIC ---
                    // Send a HELLO message to the new peer so they can add us to
                    // their routing table.
                    writer.println("HELLO " + serverPort);
                }
            } catch (IOException e) {
                System.err.println("[Server] Error in server thread (port " + serverPort + "): " + e.getMessage());
            }
        }
    }

    /**
     * This private inner class also runs on its own thread.
     * Its job is to handle all communication *from a single peer*.
     * A new ClientHandler is created for every peer that connects to us,
     * or that we connect to.
     */
    private class ClientHandler extends Thread {
        private Socket socket;
        private PrintWriter writer; // The writer for THIS specific client
        private BufferedReader reader;

        public ClientHandler(Socket socket, PrintWriter writer) {
            this.socket = socket;
            this.writer = writer;
            try {
                // Create a reader to receive messages from this peer
                this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            } catch (IOException e) {
                System.err.println("[Handler] Error creating reader: " + e.getMessage());
            }
        }

        @Override
        public void run() {
            try {
                String line;
                // Loop forever, waiting for messages from this peer
                while ((line = reader.readLine()) != null) {
                    
                    // --- This is the new DHT Protocol Logic ---
                    
                    // Log the raw message
                    System.out.println("[Peer " + socket.getRemoteSocketAddress() + "] " + line);

                    if (line.startsWith("HELLO ")) {
                        // A peer is introducing itself
                        String peerPortStr = line.split(" ")[1];
                        int peerNodeId = hash(peerPortStr);
                        peerRoutingTable.put(peerNodeId, writer);
                        System.out.println("[Node] Added peer " + peerPortStr + " (ID: " + peerNodeId + ") to routing table.");
                    
                    } else if (line.startsWith("store ")) {
                        handleStore(line);
                    } else if (line.startsWith("find ")) {
                        handleFind(line, writer); // Pass writer to send response back
                    } else if (line.startsWith("FOUND ")) {
                        handleFound(line);
                    } else if (line.startsWith("NOT_FOUND ")) {
                        handleNotFound(line);
                    } else if (line.startsWith("MSG: ")) {
                        // It's a chat message, just log it (already done)
                    } else {
                        System.err.println("[Handler] Unknown command: " + line);
                    }
                }
            } catch (IOException e) {
                // Connection lost (e.g., the other node disconnected)
                System.out.println("[Handler] Peer " + socket.getRemoteSocketAddress() + " disconnected.");
            } finally {
                // Clean up
                connectedWriters.remove(writer);
                // Also remove from routing table
                // This is a simple way; a better way is to find the key (nodeId) for this writer
                Integer peerIdToRemove = null;
                for (Map.Entry<Integer, PrintWriter> entry : peerRoutingTable.entrySet()) {
                    if (entry.getValue() == writer) {
                        peerIdToRemove = entry.getKey();
                        break;
                    }
                }
                if (peerIdToRemove != null) {
                    peerRoutingTable.remove(peerIdToRemove);
                    System.out.println("[Node] Peer with ID " + peerIdToRemove + " disconnected, removed from routing table.");
                }
                
                try {
                    socket.close();
                } catch (IOException e) {
                    // ignore
                }
            }
        }
    }


    /**
     * Main method to launch the node.
     */
    public static void main(String[] args) {
        // We expect one argument: the port number for this node to listen on.
        if (args.length != 1) {
            System.out.println("Usage: java P2PNode <port>");
            System.out.println("Example: java P2PNode 9000");
            return;
        }

        int port;
        try {
            port = Integer.parseInt(args[0]);
        } catch (NumberFormatException e) {
            System.err.println("Invalid port number: " + args[0]);
            return;
        }

        P2PNode node = new P2PNode(port);
        node.start();
    }
}