import concurrent.futures
import http.client
import pathlib
import selectors
import socket
import subprocess
import tempfile
import unittest


class FileServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.dir.cleanup)
        cls.log = tempfile.TemporaryFile()
        cls.addClassCleanup(cls.log.close)
        cls.proc = subprocess.Popen(
            ["./filed", cls.dir.name, "0", "6"], stdout=subprocess.PIPE, stderr=cls.log
        )
        cls.addClassCleanup(cls.stop_server)
        with selectors.DefaultSelector() as selector:
            selector.register(cls.proc.stdout, selectors.EVENT_READ)
            if not selector.select(5):
                raise RuntimeError("server did not announce its port")
            cls.port = int(cls.proc.stdout.readline())

    @classmethod
    def stop_server(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            cls.proc.kill()
            cls.proc.wait(timeout=3)
        cls.proc.stdout.close()

    def request(self, method, path, body=None):
        client = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            client.request(method, path, body)
            with client.getresponse() as response:
                return response.status, response.read()
        finally:
            client.close()

    def test_binary_roundtrip(self):
        body = bytes(range(256)) * 50
        self.assertEqual(self.request("GET", "/binary"), (404, b""))
        self.assertEqual(self.request("PUT", "/binary", body), (201, b""))
        self.assertEqual(self.request("GET", "/binary"), (200, body))
        self.assertEqual(self.request("PUT", "/binary", b""), (200, b""))
        self.assertEqual(self.request("GET", "/binary"), (200, b""))
        self.assertEqual(self.request("DELETE", "/binary"), (405, b""))

    def test_incomplete_body_preserves_original(self):
        self.assertEqual(self.request("PUT", "/preserve", b"original"), (201, b""))
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as client:
            client.sendall(b"PUT /preserve HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8\r\n\r\nshort")
            client.shutdown(socket.SHUT_WR)
            with client.makefile("rb") as stream:
                self.assertTrue(stream.readline().startswith(b"HTTP/1.1 400 "))
        self.assertEqual(self.request("GET", "/preserve"), (200, b"original"))
        self.assertEqual(list(pathlib.Path(self.dir.name).glob(".upload-*")), [])

    def test_concurrent_read_and_write(self):
        versions = [bytes([i]) * 32768 for i in range(32)]
        self.assertEqual(self.request("PUT", "/contended", versions[0]), (201,b""))

        def exchange(i):
            self.assertEqual(self.request("PUT", "/contended", versions[i]), (200,b""))
            own = f"/unique-{i}"
            self.assertEqual(self.request("PUT", own, versions[i]), (201,b""))
            self.assertEqual(self.request("GET", own), (200, versions[i]))
            status, observed = self.request("GET", "/contended")
            self.assertEqual(status, 200)
            self.assertIn(observed, versions)

        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(exchange, range(32)))
        self.assertIn(self.request("GET", "/contended")[1], versions)
        self.assertEqual(list(pathlib.Path(self.dir.name).glob(".upload-*")), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
