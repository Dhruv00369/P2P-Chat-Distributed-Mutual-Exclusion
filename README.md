# P2P Chat and Distributed Mutual Exclusion

A terminal-based IPv4 chat application in C. Each peer listens for incoming TCP connections, sends direct or broadcast chat messages, and uses Lamport logical clocks and a Ricart–Agrawala-style request/reply protocol to coordinate access to a file.

## Architecture

```mermaid
flowchart LR
    A["Alice · TCP 5001"] <-->|TCP| B["Bob · TCP 5002"]
    B <-->|TCP| C["Carol · TCP 5003"]
    C <-->|TCP| A
    A --> F["shared_resource.txt"]
    B --> F
    C --> F
```

Each process runs an interactive menu, a listener thread, and a worker thread for each accepted connection. Peers exchange `HELLO`, `CHAT`, `REQUEST`, and `REPLY` messages directly. The protocol gives priority to the lower Lamport timestamp, breaking ties with the lower listening port. A peer defers replies to lower-priority requests while its own request is active and sends those replies after leaving the critical section.

## Build on Linux or WSL

On Debian, Ubuntu, or Ubuntu under WSL, install the compiler and Make inside the Linux terminal.

```sh
sudo apt update
sudo apt install build-essential
```

From the directory containing this README and the C source, run:

```sh
make
./socket_programming
```

Run `make clean` to remove the executable. The C source uses POSIX sockets and threads.

## Three-peer demo

Open three terminals in the **same project directory** on one Linux machine or in the **same WSL distribution**. Run `./socket_programming` in each and enter these values at the startup prompts.

| Terminal | Username | Port |
| --- | --- | --- |
| 1 | Alice | 5001 |
| 2 | Bob | 5002 |
| 3 | Carol | 5003 |

1. Wait for all three peers to print `Ready!`. In Alice's terminal choose **1. Add peer**, enter `Bob`, press Enter for the default IP (`127.0.0.1`), then enter `5002`. Repeat from Alice for `Carol` on port `5003`.
2. Choose **2. Show peers** in all three terminals. Each should list the other two peers. Give the introduction messages a moment to arrive. If a peer is missing, add it manually from that terminal using the same loopback address and its listening port.
3. In Alice's terminal, choose **3. Send message**, enter `-1` for all peers, then enter a short message. Check Bob's and Carol's terminals for the message. To send directly, enter the recipient's displayed index instead.
4. Choose **4. Request shared file** in Alice's terminal. While Alice displays `Holding CS for 2 seconds`, choose **4** in Bob's terminal. With the peers connected and replying, Bob should wait for Alice's deferred reply before entering.
5. After both requests finish, choose **6. View shared file** in any terminal to see both entries. Choose **7. Exit** in each terminal when done.

## Docker

Build the image from the project directory and start one interactive peer.

```sh
docker build -t p2p-chat .
docker run --rm -it --network none p2p-chat
```

For the three-peer demo in one container, run `docker run --rm -it --network none --name p2p-demo p2p-chat` in the first terminal. In each of the other two terminals, run `docker exec -it p2p-demo /app/socket_programming`. Follow the same demo prompts. Run option **6** before exiting the first terminal because it owns the container's lifetime. The container's file is removed with the container.

## Implementation limits

- **Timeout bypass.** An unsuccessful `REQUEST` send is counted toward the required replies. A timed wait can also expire after 30 seconds and let the process enter with outstanding replies. With zero known peers, the process enters immediately. These shortcuts can allow overlapping critical sections, so mutual exclusion is best-effort.
- **Local shared file.** The app appends to `shared_resource.txt` relative to each process's working directory. The demo shares one file because all three processes use the same directory. Separate hosts or containers have separate files unless they share storage. Menu option **6** reads the file directly, outside the request/reply protocol.
- **Discovery assumptions.** Bootstrap the peer list with at least one manual addition. `HELLO` introductions propagate names and ports over existing connections. Receivers infer IPv4 addresses from the connection source, even for relayed introductions. The same-host demo uses one address and distinct listening ports, matching the automatic peer list's port-based identity. Routed networks, NAT, or duplicate port numbers across hosts can make discovery unreliable. Use a stable peer set of at most ten known peers per process and confirm membership before requesting access.
- **Unauthenticated TCP.** The listener binds to all IPv4 interfaces. The protocol accepts peer identity from message fields and sends data in plaintext, with no authentication or encryption. Keep this demo on an isolated or trusted network.
