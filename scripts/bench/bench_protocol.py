"""Buffered, synchronous benchmark protocol clients (one outstanding reply)."""
import socket


class RespClient:
    def __init__(self, port):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=10)
        self.sock.settimeout(10)
        self.reader = self.sock.makefile('rb')

    def close(self):
        self.reader.close()
        self.sock.close()

    def command(self, *parts):
        payload = b'*' + str(len(parts)).encode() + b'\r\n'
        for part in parts:
            value = part if isinstance(part, bytes) else str(part).encode()
            payload += b'$' + str(len(value)).encode() + b'\r\n' + value + b'\r\n'
        self.sock.sendall(payload)
        return self.read()

    def read(self):
        line = self.reader.readline()
        if not line.endswith(b'\r\n'):
            raise RuntimeError(f'incomplete RESP line: {line!r}')
        kind, data = line[:1], line[1:-2]
        if kind == b'-':
            raise RuntimeError(f'Server error: {data.decode(errors="replace")}')
        if kind == b'+':
            return data
        if kind == b':':
            return int(data)
        if kind == b'$':
            size = int(data)
            if size == -1:
                return None
            value = self.reader.read(size + 2)
            if len(value) != size + 2 or not value.endswith(b'\r\n'):
                raise RuntimeError('incomplete RESP bulk')
            return value[:-2]
        if kind == b'*':
            return [self.read() for _ in range(int(data))]
        raise RuntimeError(f'unexpected RESP kind {kind!r}')


class MemClient:
    def __init__(self, port):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=10)
        self.sock.settimeout(10)
        self.reader = self.sock.makefile('rb')

    def close(self):
        self.reader.close()
        self.sock.close()

    def get(self, key):
        self.sock.sendall(b'get ' + key.encode() + b'\r\n')
        line = self.reader.readline()
        if line == b'END\r\n':
            return None
        if not line.startswith(b'VALUE '):
            raise RuntimeError(f'memcached GET: {line!r}')
        length = int(line.split()[3])
        value = self.reader.read(length + 2)
        if len(value) != length + 2 or self.reader.readline() != b'END\r\n':
            raise RuntimeError('incomplete memcached GET')
        return value[:-2]

    def set(self, key, value):
        self.sock.sendall(f'set {key} 0 0 {len(value)}\r\n'.encode() + value + b'\r\n')
        reply = self.reader.readline()
        if reply != b'STORED\r\n':
            raise RuntimeError(f'memcached SET: {reply!r}')

    def stats(self):
        self.sock.sendall(b'stats\r\n')
        result = {}
        while (line := self.reader.readline()) != b'END\r\n':
            if not line:
                raise RuntimeError('incomplete memcached stats')
            fields = line.split()
            if len(fields) == 3 and fields[0] == b'STAT':
                result[fields[1].decode()] = fields[2].decode()
        return result
