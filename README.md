# Concurrent file server in C

A small HTTP file store with a fixed worker pool. The design problem is handling reads and uploads at the same time without serving a half-written file. The server runs locally and has its own socket integration tests.

```sh
make test
mkdir -p demo-data
./filed demo-data 8080 4
# In another terminal:
curl -T notes.txt http://127.0.0.1:8080/notes.txt
curl http://127.0.0.1:8080/notes.txt
```

The listener only binds to IPv4 loopback. A bounded queue separates accepting from serving. Filename-hashed read/write lock stripes bound synchronization memory; unrelated names can share a stripe. GET opens a stable file descriptor under the stripe, then releases the lock before sending bytes, so a slow reader does not hold up the next writer. Audit entries record the selected status at the file operation, not whether the client received the response. PUT receives data into a temporary file before acquiring the write stripe, then replaces the destination atomically inside the same directory. A short upload leaves the prior version intact. Requests support one simple filename, one request per socket, up to 4 KiB of headers and 1 MiB of PUT data, and no chunked transfer. The tests use fresh directories and real loopback TCP sockets.

This is a local demo, not an internet-facing or fully compliant HTTP server. Run it as an ordinary user in a dedicated directory not writable by other processes. Socket operations have two-second inactivity timeouts; there is no total request deadline. No TLS, authentication, graceful shutdown or crash durability are claimed.
