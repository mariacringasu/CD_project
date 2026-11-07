"""Shared configuration, device-class definitions, signing and CSV logging."""

import csv
import hashlib
import hmac
import os
import queue
import threading


def env_str(name, default):
    return os.environ.get(name, default)


def env_int(name, default):
    return int(os.environ.get(name, default))


def env_float(name, default):
    return float(os.environ.get(name, default))


def env_bool(name, default=False):
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


MQTT_HOST = env_str("MQTT_HOST", "localhost")
MQTT_PORT = env_int("MQTT_PORT", 1883)
MQTT_QOS = env_int("MQTT_QOS", 1)
TOPIC_PREFIX = env_str("TOPIC_PREFIX", "iot/telemetry")

RUN_ID = env_str("RUN_ID", "adhoc")
RESULTS_DIR = env_str("RESULTS_DIR", "/results")
SEED = env_int("SEED", 1)
DURATION_S = env_float("DURATION_S", 120.0)
N_DEVICES = env_int("N_DEVICES", 50)

# HMAC-SHA256 shared secret. Demo value only; overridden via the environment.
SECRET_KEY = env_str("IOT_SECRET_KEY", "cheie_secreta_proiect_iot_2026").encode()

# Messages older than this when they reach the gateway are rejected.
MAX_AGE_S = env_float("MAX_AGE_S", 5.0)


# --- Device classes -------------------------------------------------------
#
# Brief: traffic sensor 200 B at 2 Hz; air quality 300 B at 0.5 Hz; vibration
# 300 B in 20 Hz bursts (10 % of devices); alerts 500 B, rare.
#
# The population mix below is a declared deviation from "unspecified": it is
# chosen so the offered load lands inside the ~100-500 msgs/s band the brief
# asks for (~97 msgs/s at 50 devices, ~387 msgs/s at 200 devices).

DEVICE_CLASSES = {
    "traffic": {
        "share": 0.75,
        "payload_bytes": 200,
        "kind": "periodic",
        "period_s": 0.5,          # 2 Hz
    },
    "vibration": {
        "share": 0.10,
        "payload_bytes": 300,
        "kind": "burst",
        "burst_len": 20,           # 20 messages ...
        "burst_period_s": 0.05,    # ... at 20 Hz ...
        "idle_s": 4.0,             # ... then idle (4 msgs/s average)
    },
    "air_quality": {
        "share": 0.10,
        "payload_bytes": 300,
        "kind": "periodic",
        "period_s": 2.0,          # 0.5 Hz
    },
    "alerts": {
        "share": 0.05,
        "payload_bytes": 500,
        "kind": "poisson",
        "mean_interval_s": 20.0,  # rare
    },
}


def assign_classes(n_devices):
    """Deterministic largest-remainder allocation of devices to classes."""
    names = list(DEVICE_CLASSES)
    exact = {c: n_devices * DEVICE_CLASSES[c]["share"] for c in names}
    counts = {c: int(exact[c]) for c in names}
    leftover = n_devices - sum(counts.values())
    for c in sorted(names, key=lambda c: exact[c] - int(exact[c]), reverse=True):
        if leftover <= 0:
            break
        counts[c] += 1
        leftover -= 1

    assignment = []
    for c in names:
        assignment.extend([c] * counts[c])
    return assignment


def offered_load(n_devices):
    """Analytic offered load in msgs/s for a device population."""
    total = 0.0
    for cls in assign_classes(n_devices):
        spec = DEVICE_CLASSES[cls]
        if spec["kind"] == "periodic":
            total += 1.0 / spec["period_s"]
        elif spec["kind"] == "burst":
            cycle = spec["burst_len"] * spec["burst_period_s"] + spec["idle_s"]
            total += spec["burst_len"] / cycle
        elif spec["kind"] == "poisson":
            total += 1.0 / spec["mean_interval_s"]
    return total


# --- Signing --------------------------------------------------------------

def signing_string(device_id, ts_device, seq, payload):
    # repr-stable formatting of ts_device so signer and verifier agree exactly.
    return f"{device_id}|{ts_device!r}|{seq}|{payload}"


def sign_message(device_id, ts_device, seq, payload, key=SECRET_KEY):
    return hmac.new(
        key, signing_string(device_id, ts_device, seq, payload).encode(), hashlib.sha256
    ).hexdigest()


def verify_message(data, key=SECRET_KEY):
    try:
        expected = sign_message(
            data["device_id"], data["ts_device"], data["seq"], data["payload"], key
        )
        return hmac.compare_digest(expected, data["sig"])
    except (KeyError, TypeError):
        return False


# --- CSV logging ----------------------------------------------------------

class CsvLogger:
    """Thread-safe, buffered CSV writer backed by a background flush thread.

    Logging must never block or perturb the measured path, so rows go through
    an in-memory queue and are written by a separate thread.
    """

    def __init__(self, path, fieldnames):
        self.path = path
        self.fieldnames = fieldnames
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self._q = queue.Queue()
        self._stop = threading.Event()
        self._fh = open(path, "w", newline="")
        self._writer = csv.DictWriter(self._fh, fieldnames=fieldnames, extrasaction="ignore")
        self._writer.writeheader()
        self._fh.flush()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def write(self, row):
        self._q.put(row)

    def _run(self):
        while True:
            try:
                row = self._q.get(timeout=0.25)
            except queue.Empty:
                if self._stop.is_set():
                    break
                continue
            if row is None:
                break
            self._writer.writerow(row)

    def close(self):
        self._stop.set()
        self._q.put(None)
        self._thread.join(timeout=10)
        try:
            self._fh.flush()
            self._fh.close()
        except Exception:
            pass


def run_dir():
    d = os.path.join(RESULTS_DIR, RUN_ID)
    os.makedirs(d, exist_ok=True)
    return d
