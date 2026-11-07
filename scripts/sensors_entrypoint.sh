#!/bin/sh
# Applies the device-side netem profile, then runs the publisher simulator.
# The impairment is attached to the sensors container's egress only, so the
# broker -> InfluxDB and gateway -> chain paths stay unimpaired as the brief
# requires.
set -e

if [ "${NETEM_ENABLED:-1}" = "1" ]; then
  tc qdisc replace dev eth0 root netem \
     delay "${NETEM_DELAY_MS:-20}ms" "${NETEM_JITTER_MS:-5}ms" distribution normal \
     loss "${NETEM_LOSS_PCT:-1}%"
  echo "[netem] $(tc qdisc show dev eth0 | head -1)"
else
  echo "[netem] disabled"
fi

exec python /app/src/sensor_sim.py
