"""Isolated kernel UDP and generic AF_XDP peers for the crate's transport test."""
import contextlib
import io
import os
import selectors
import socket
import struct
import subprocess as sp
import sys

ADDR = ("192.0.2.1", "192.0.2.2")
GROUP = "233.252.0.1"
SPORT, DPORT = 49152, 49153
SOURCE_MAC = "02:00:00:00:00:01"


def run(*args, **kwargs):
    return sp.run(args, check=True, **kwargs)


def record(frame):
    return struct.pack("!H", len(frame)) + frame


def records(stream):
    while size := stream.read(2):
        length, = struct.unpack("!H", size)
        data = stream.read(length)
        if not length or len(data) != length:
            raise ValueError("invalid test record")
        yield data


def checksum(data):
    data += bytes(len(data) % 2)
    total = sum(w[0] for w in struct.iter_unpack("!H", data))
    while total >> 16:
        total = (total & 0xffff) + (total >> 16)
    return total ^ 0xffff


def ip(src, dst, proto, payload):
    header = struct.pack("!BBHHHBBH4s4s", 0x45, 0, len(payload)+20, 0, 0x4000, 64, proto,
                         0, socket.inet_aton(src), socket.inet_aton(dst))
    return header[:10] + struct.pack("!H", checksum(header)) + header[12:] + payload


def frame(payload):
    udp = struct.pack("!4H", SPORT, DPORT, 8+len(payload), 0) + payload
    group_mac = b"\x01\x00\x5e" + (int.from_bytes(socket.inet_aton(GROUP), "big") & 0x7fffff).to_bytes(3, "big")
    ethernet = group_mac + bytes.fromhex(SOURCE_MAC.replace(":", "")) + b"\x08\x00"
    return ethernet + ip(ADDR[0], GROUP, 17, udp)


def payload(frame):
    header, udp = frame[14:34], frame[34:]
    if (frame[12:14] != b"\x08\x00" or header[0] != 0x45 or header[9] != 17 or
            checksum(header) or struct.unpack("!H", header[2:4])[0] != len(frame)-14 or
            header[12:] != socket.inet_aton(ADDR[0]) + socket.inet_aton(GROUP)):
        raise ValueError("invalid test IPv4 header")
    sport, dport, size, check = struct.unpack("!4H", udp[:8])
    if ((sport, dport, size) != (SPORT, DPORT, len(udp)) or
            (check and checksum(header[12:] + b"\0\x11" + udp[4:6] + udp))):
        raise ValueError("invalid test UDP datagram")
    return udp[8:]


def kernel(direction, count):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(8)
        if direction == "rx":
            sock.bind((GROUP, DPORT))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP,
                            socket.inet_aton(GROUP) + socket.inet_aton(ADDR[1]))
            print("READY", flush=True)
            for _ in range(count):
                data, peer = sock.recvfrom(2048)
                if peer != (ADDR[0], SPORT):
                    raise ValueError(f"unexpected UDP sender endpoint {peer}")
                sys.stdout.buffer.write(record(data))
        else:
            sock.bind((ADDR[0], SPORT))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(ADDR[0]))
            for data in records(sys.stdin.buffer):
                sock.sendto(data, (GROUP, DPORT))


def network(tx, rx, cleanup):
    namespaces = [f"fec-{os.getpid()}-{s}" for s in ("tx", "rx")]

    def ns(i, *cmd):
        return ["ip", "netns", "exec", namespaces[i], *map(str, cmd)]

    for name in namespaces:
        run("ip", "netns", "add", name)
        cleanup.callback(run, "ip", "netns", "del", name)
    run("ip", "-n", namespaces[0], "link", "add", "fec0", "type", "veth", "peer", "name",
        "fec0", "netns", namespaces[1])
    run(*ns(0, "ip", "link", "set", "fec0", "address", SOURCE_MAC))
    for i in range(2):
        run(*ns(i, "ip", "addr", "add", ADDR[i]+"/24", "dev", "fec0"))
        run(*ns(i, "ip", "link", "set", "fec0", "up"))
    run(*ns(0, "ethtool", "-K", "fec0", "tx", "off"), stdout=sp.DEVNULL)
    rows = list(records(sys.stdin.buffer))

    def endpoint(i, method):
        direction = ("tx", "rx")[i]
        if method == "xsk":
            return ns(i, os.environ["FEC_XSK"], direction, len(rows), os.environ["FEC_BPF"])
        return ns(i, sys.executable, __file__, "udp", direction, len(rows))

    receiver = sp.Popen(endpoint(1, rx), stdout=sp.PIPE)
    try:
        with selectors.DefaultSelector() as wait:
            wait.register(receiver.stdout, selectors.EVENT_READ)
            if not wait.select(10) or receiver.stdout.readline() != b"READY\n":
                raise RuntimeError("receiver failed to start")
        outgoing = (frame(p) if tx == "xsk" else p for p in rows)
        run(*endpoint(0, tx), input=b"".join(map(record, outgoing)), timeout=15)
        data, _ = receiver.communicate(timeout=15)
        if receiver.returncode:
            raise RuntimeError(f"receiver exited {receiver.returncode}")
        for packet in records(io.BytesIO(data)):
            sys.stdout.buffer.write(record(payload(packet) if rx == "xsk" else packet))
    finally:
        if receiver.poll() is None:
            receiver.kill()
        receiver.wait()


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "udp":
        kernel(sys.argv[2], int(sys.argv[3]))
    else:
        with contextlib.ExitStack() as cleanup:
            network(*sys.argv[1:], cleanup)
