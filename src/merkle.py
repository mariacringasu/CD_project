"""Merkle tree with inclusion proofs.

Design notes (these matter for the integrity argument in the report):

* Leaves are hashed over the *device-signed* fields only (device_id, ts_device,
  seq, payload, sig) in a canonical JSON encoding. Gateway-side fields such as
  t_gw are deliberately excluded, so an auditor holding nothing but the original
  device message can recompute the leaf and check it against the anchored root.
* Domain separation: leaves are prefixed with 0x00 and internal nodes with 0x01.
  Without this, an internal node could be replayed as a leaf (second-preimage
  attack on Merkle trees).
* Odd nodes are promoted to the next level unchanged rather than duplicated.
  Duplicating the last node makes two different leaf sets produce the same root
  (CVE-2012-2459); promotion does not.
"""

import hashlib
import json

LEAF_PREFIX = b"\x00"
NODE_PREFIX = b"\x01"

SIGNED_FIELDS = ("device_id", "ts_device", "seq", "payload", "sig")


def canonical_record(msg: dict) -> bytes:
    """Canonical byte encoding of the device-signed part of a message."""
    return json.dumps(
        {k: msg[k] for k in SIGNED_FIELDS},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def leaf_hash(msg: dict) -> bytes:
    return hashlib.sha256(LEAF_PREFIX + canonical_record(msg)).digest()


def _node(left: bytes, right: bytes) -> bytes:
    return hashlib.sha256(NODE_PREFIX + left + right).digest()


def _levels(leaves):
    if not leaves:
        return [[]]
    levels = [list(leaves)]
    while len(levels[-1]) > 1:
        cur = levels[-1]
        nxt = []
        for i in range(0, len(cur) - 1, 2):
            nxt.append(_node(cur[i], cur[i + 1]))
        if len(cur) % 2 == 1:
            nxt.append(cur[-1])
        levels.append(nxt)
    return levels


def merkle_root(leaves):
    if not leaves:
        return None
    return _levels(leaves)[-1][0]


def build_tree(leaves):
    """Return (root, proofs). proofs[i] is the inclusion proof for leaves[i].

    A proof is a list of (sibling_hex, side) steps, where side is the side the
    sibling sits on: "L" means sibling||current, "R" means current||sibling.
    """
    if not leaves:
        return None, []

    levels = _levels(leaves)
    proofs = []

    for index in range(len(leaves)):
        path = []
        idx = index
        for level in levels[:-1]:
            if idx == len(level) - 1 and len(level) % 2 == 1:
                # Promoted node: no sibling at this level, index halves down.
                idx //= 2
                continue
            if idx % 2 == 0:
                path.append((level[idx + 1].hex(), "R"))
            else:
                path.append((level[idx - 1].hex(), "L"))
            idx //= 2
        proofs.append(path)

    return levels[-1][0], proofs


def verify_proof(leaf: bytes, proof, root: bytes) -> bool:
    cur = leaf
    for sibling_hex, side in proof:
        sibling = bytes.fromhex(sibling_hex)
        cur = _node(sibling, cur) if side == "L" else _node(cur, sibling)
    return cur == root


def encode_proof(proof) -> str:
    """Compact serialisation stored next to each record in InfluxDB."""
    return ";".join(f"{h}:{side}" for h, side in proof)


def decode_proof(encoded: str):
    if not encoded:
        return []
    out = []
    for step in encoded.split(";"):
        h, _, side = step.partition(":")
        out.append((h, side))
    return out
