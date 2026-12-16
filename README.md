# Concurrent File Server

Can one client upload a new version of a file while another reads it without either seeing half a file? This is a small HTTP server in C that tries to get that right with TCP sockets and a fixed worker pool.

## Try it

You'll need a C11 compiler, make, Python 3 for tests, and curl for the example.

~~~sh
make test
mkdir -p demo-data
./filed demo-data 8080 4
~~~

In another terminal:

~~~sh
printf 'hello from filed\n' > notes.txt
curl -fsS -T notes.txt http://127.0.0.1:8080/notes.txt
curl -fsS http://127.0.0.1:8080/notes.txt
~~~

The GET prints **hello from filed**.

## How it works

- A bounded queue hands accepted sockets to the workers.
- A GET opens a stable file descriptor, then releases its lock before sending. A slow reader doesn't hold up the next writer.
- A PUT writes a temporary file and renames it over the destination only after the upload finishes. A short upload leaves the previous version intact.

The tests use real loopback sockets and cover binary round trips, concurrent clients, and short uploads. This is a localhost demo, not a server to expose to the internet: no TLS or auth, and the socket timeout is for inactivity, not a total request deadline. Run as an ordinary user in a dedicated directory. Basic requests only: one simple filename, no chunked transfer, up to 1 MiB per upload.
