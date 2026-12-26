import io
import unittest

from tcp_compare import memcmd


class FakeSocket:
    def __init__(self):
        self.sent = b''

    def sendall(self, data):
        self.sent += data

    def makefile(self, *_args, **_kwargs):
        return io.BytesIO(b'STORED\r\n')


class MemcachedProtocolTest(unittest.TestCase):
    def test_set_sends_declared_raw_value_bytes(self):
        sock = FakeSocket()
        memcmd(sock, 'SET', 'key', b'x' * 64)
        self.assertEqual(sock.sent, b'set key 0 0 64\r\n' + b'x' * 64 + b'\r\n')


if __name__ == '__main__':
    unittest.main()
