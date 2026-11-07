"""Signed IoT publisher simulator.

One scheduler thread drives every device from a time-ordered heap instead of
one thread per device. At 200 devices (~390 msgs/s) a thread-per-device design
spends most of its time in the GIL and scheduler, which distorts the very
timestamps the experiment measures.

Scheduling is absolute (next_due += period) rather than sleep(period), so the
publish rate does not drift over a 120 s run.
"""

import heapq
import json
import os
import random
import signal
import string
import sys
import time

import paho.mqtt.client as mqtt

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import common as c

FILLER = "".join(random.Random(0).choices(string.ascii_letters + string.digits, k=4096))


def make_payload(size, seq):
    """O(1) payload of exactly `size` bytes that still varies per message."""
    head = f"{seq:010d}"
    return head + FILLER[: max(0, size - len(head))]


class Device:
    __slots__ = ("device_id", "cls", "spec", "seq", "burst_left", "rng")

    def __init__(self, device_id, cls, rng):
        self.device_id = device_id
        self.cls = cls
        self.spec = c.DEVICE_CLASSES[cls]
        self.seq = 0
        self.burst_left = 0
        self.rng = rng

    def next_interval(self):
        kind = self.spec["kind"]
        if kind == "periodic":
            return self.spec["period_s"]
        if kind == "poisson":
            return self.rng.expovariate(1.0 / self.spec["mean_interval_s"])
        # burst
        if self.burst_left > 0:
            return self.spec["burst_period_s"]
        self.burst_left = self.spec["burst_len"]
        return self.spec["idle_s"]


def main():
    rng = random.Random(c.SEED)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"sensors-{c.RUN_ID}")
    # Defaults (20 inflight) throttle QoS 1 well below the offered load and
    # would be measured as publisher-side latency rather than network latency.
    client.max_inflight_messages_set(5000)
    client.max_queued_messages_set(0)
    client.connect(c.MQTT_HOST, c.MQTT_PORT, keepalive=60)
    client.loop_start()

    classes = c.assign_classes(c.N_DEVICES)
    devices = [
        Device(f"sensor_{i + 1:04d}", cls, random.Random(c.SEED * 100003 + i))
        for i, cls in enumerate(classes)
    ]

    log = c.CsvLogger(
        os.path.join(c.run_dir(), "publisher.csv"),
        ["device_id", "dev_class", "seq", "t_pub", "payload_bytes", "wire_bytes"],
    )

    t0 = time.time()
    deadline = t0 + c.DURATION_S

    # Random phase offset spreads the initial burst of all devices firing at t0.
    heap = []
    for idx, dev in enumerate(devices):
        first = t0 + rng.uniform(0.0, dev.spec.get("period_s", 1.0))
        heapq.heappush(heap, (first, idx))

    print(
        f"[sensors] run={c.RUN_ID} devices={c.N_DEVICES} seed={c.SEED} "
        f"duration={c.DURATION_S}s offered={c.offered_load(c.N_DEVICES):.1f} msgs/s",
        flush=True,
    )

    stopping = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stopping.__setitem__("flag", True))

    published = 0
    while heap and not stopping["flag"]:
        due, idx = heapq.heappop(heap)
        now = time.time()
        if due >= deadline:
            continue
        if due > now:
            time.sleep(due - now)

        dev = devices[idx]
        dev.seq += 1  # every message gets its own sequence number, bursts included
        if dev.spec["kind"] == "burst" and dev.burst_left > 0:
            dev.burst_left -= 1

        payload = make_payload(dev.spec["payload_bytes"], dev.seq)
        ts_device = time.time()
        msg = {
            "device_id": dev.device_id,
            "ts_device": ts_device,
            "seq": dev.seq,
            "payload": payload,
            "sig": c.sign_message(dev.device_id, ts_device, dev.seq, payload),
        }
        wire = json.dumps(msg, separators=(",", ":"))
        client.publish(f"{c.TOPIC_PREFIX}/{dev.cls}/{dev.device_id}", wire, qos=c.MQTT_QOS)
        published += 1

        log.write(
            {
                "device_id": dev.device_id,
                "dev_class": dev.cls,
                "seq": dev.seq,
                "t_pub": ts_device,
                "payload_bytes": len(payload),
                "wire_bytes": len(wire),
            }
        )

        heapq.heappush(heap, (due + dev.next_interval(), idx))

    # Let QoS 1 PUBACKs drain before tearing the connection down.
    time.sleep(2.0)
    client.loop_stop()
    client.disconnect()
    log.close()
    elapsed = time.time() - t0
    print(
        f"[sensors] published={published} in {elapsed:.1f}s "
        f"({published / max(elapsed, 1e-9):.1f} msgs/s)",
        flush=True,
    )


if __name__ == "__main__":
    main()
