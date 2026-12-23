"""Ready-set identity: one leaf per item, folded into the page signature."""
from mizu.fs import canonical, digest

MOD = 1 << 256


def leaf(item, state=None):
    data = b"ready-item-v1\0" + item["id"].encode()
    if state and item["status"] == "blocked" and state["state"] == "terminal":
        data += canonical(state["evidence"])
    if "wait_resolution" in item:
        data += b"\0wait-resolution-v1\0" + canonical(item["wait_resolution"])
    return int(digest(data), 16)
