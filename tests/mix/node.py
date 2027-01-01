"""One logos-delivery node on liblogosdelivery's C API, the library delivery_module runs.

usage: node.py LIBLOGOSDELIVERY CONFIG_JSON

Prints {"peer_id", "mix_key"} once it runs, then answers each line on stdin with its metrics, as
JSON text, until stdin closes.
"""

import ctypes
import json
import os
import queue
import struct
import sys

CALLBACK = ctypes.CFUNCTYPE(None, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p)
STALE_WARNING = 3  # NIMFFI_RET_STALE_WARN: still working on it.


def cbor_text(text):
    raw = text.encode()
    return b"\x7a" + struct.pack(">I", len(raw)) + raw


def cbor_request(**fields):
    return bytes([0xA0 + len(fields)]) + b"".join(
        cbor_text(k) + cbor_text(v) for k, v in fields.items())


def text_of(reply):
    """The text a reply holds: one CBOR string."""
    kind, size = reply[0] >> 5, reply[0] & 31
    assert kind == 3, reply[:20]
    extra = {24: 1, 25: 2, 26: 4, 27: 8}.get(size, 0)
    if extra:
        size = int.from_bytes(reply[1:1 + extra], "big")
    return reply[1 + extra:1 + extra + size].decode()


class Node:
    def __init__(self, library, config):
        self.lib = ctypes.CDLL(library)
        self.lib.logosdelivery_create_node.restype = ctypes.c_void_p
        self.ctx = None
        self.ctx = ctypes.c_void_p(int(text_of(self.ask("create_node", configJson=config))))
        self.ask("start_node")

    def ask(self, call, **fields):
        answers = queue.Queue()

        @CALLBACK
        def on_reply(code, message, size, _):
            if code != STALE_WARNING:
                answers.put((code, ctypes.string_at(message, size) if message else b""))

        request = cbor_request(**fields)
        function = getattr(self.lib, f"logosdelivery_{call}")
        if self.ctx is None:
            function(request, ctypes.c_size_t(len(request)), on_reply, None)
        else:
            function(self.ctx, on_reply, None, request, ctypes.c_size_t(len(request)))
        code, answer = answers.get(timeout=60)
        if code != 0:
            raise SystemExit(f"{call} failed: {answer.decode(errors='replace')}")
        return answer

    def info(self, item):
        return text_of(self.ask("get_node_info", nodeInfoId=item))


if __name__ == "__main__":
    node = Node(sys.argv[1], sys.argv[2])
    print(json.dumps({"peer_id": node.info("PeerId"), "mix_key": node.info("MixPubKey")}), flush=True)
    for _ in sys.stdin:
        print(json.dumps(node.info("Metrics")), flush=True)
    os._exit(0)  # The library's threads have no reason to wind down.
