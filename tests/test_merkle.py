#!/usr/bin/env python3
"""Property tests for the Merkle implementation.

    docker compose run --rm tools python /app/tests/test_merkle.py

Checks the properties the integrity argument depends on:

1. every leaf of every tree size 1..64 has a proof that reproduces the root;
2. proofs survive the hex encoding used to store them in InfluxDB;
3. any corruption of a leaf breaks its proof, and a proof is bound to its
   position;
4. the odd-node rule does not let two different leaf sets share a root
   (the CVE-2012-2459 duplication flaw);
5. the leaf covers device-signed fields only, so a record read back from the
   database is independently auditable.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "src"))

import merkle  # noqa: E402

failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)


def msg(i, payload=None):
    return {
        "device_id": f"dev-{i}",
        "ts_device": 1700000000.0 + i * 0.125,
        "seq": i,
        "payload": payload if payload is not None else f"payload-{i}",
        "sig": f"{i:064x}",
    }


def leaves(n):
    return [merkle.leaf_hash(msg(i)) for i in range(n)]


def test_proofs_round_trip():
    for n in range(1, 65):
        ls = leaves(n)
        root, proofs = merkle.build_tree(ls)
        check(root == merkle.merkle_root(ls), f"root mismatch: n={n}")
        check(len(proofs) == n, f"wrong proof count: n={n}")
        for i, proof in enumerate(proofs):
            check(merkle.verify_proof(ls[i], proof, root),
                  f"valid proof rejected: n={n} i={i}")
            decoded = merkle.decode_proof(merkle.encode_proof(proof))
            check(merkle.verify_proof(ls[i], decoded, root),
                  f"proof broken by encode/decode: n={n} i={i}")


def test_corruption_detected():
    for n in (1, 2, 3, 7, 16, 33, 64):
        ls = leaves(n)
        root, proofs = merkle.build_tree(ls)
        for i in range(n):
            tampered = merkle.leaf_hash(msg(i, payload="evil"))
            check(not merkle.verify_proof(tampered, proofs[i], root),
                  f"tampered leaf accepted: n={n} i={i}")
        if n >= 2:
            # A proof must not validate a different record at another index.
            check(not merkle.verify_proof(ls[1], proofs[0], root),
                  f"proof reused across positions: n={n}")


def test_no_root_collision_on_odd_trees():
    """An odd tree must not collide with the tree formed by duplicating its
    last leaf. Duplicating instead of promoting is CVE-2012-2459."""
    for n in (3, 5, 7, 9, 11, 21):
        ls = leaves(n)
        root_odd, _ = merkle.build_tree(ls)
        root_dup, _ = merkle.build_tree(ls + [ls[-1]])
        check(root_odd != root_dup,
              f"root collision with duplicated last leaf: n={n}")


def test_leaf_covers_signed_fields_only():
    """Gateway-added fields must not change the leaf, otherwise an auditor
    holding only the stored record could not re-derive it."""
    base = msg(1)
    enriched = dict(base, t_gw=123.456, broker="mosquitto", batch_id="7")
    check(merkle.leaf_hash(base) == merkle.leaf_hash(enriched),
          "gateway-added fields changed the leaf hash")
    for field in merkle.SIGNED_FIELDS:
        changed = dict(base)
        changed[field] = "different" if isinstance(base[field], str) else 999
        check(merkle.leaf_hash(base) != merkle.leaf_hash(changed),
              f"changing signed field {field!r} did not change the leaf")


def test_domain_separation():
    """A leaf hash must never equal an internal-node hash, or a proof could
    present an internal node as if it were a record."""
    ls = leaves(4)
    root, _ = merkle.build_tree(ls)
    check(root not in ls, "internal node collides with a leaf")


if __name__ == "__main__":
    tests = (test_proofs_round_trip, test_corruption_detected,
             test_no_root_collision_on_odd_trees,
             test_leaf_covers_signed_fields_only, test_domain_separation)
    for fn in tests:
        before = len(failures)
        fn()
        print(f"[{'ok' if len(failures) == before else 'FAIL':4}] {fn.__name__}")

    if failures:
        print(f"\n{len(failures)} failures:")
        for f in failures[:20]:
            print("  -", f)
        sys.exit(1)
    print("\nall merkle properties hold")
