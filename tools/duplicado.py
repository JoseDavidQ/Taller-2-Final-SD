"""Prueba de idempotencia: se publica TRES veces el mismo mensaje (mismo msg_id) y el coordinador debe
procesarlo UNA sola vez y descartar los duplicados.

    docker compose exec coord1 python -m tools.duplicado
"""
import os
import sys
import time

import redis

from common.events import new_event
from common.log import make_logger
from common.messaging import Productor
from coord.clock import LamportClock
from coordinator.repo import Repo

log = make_logger("experimento-duplicados")


def main():
    repo = Repo(redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), password=os.environ.get("REDIS_PASSWORD") or None,
                            decode_responses=True))
    pub = Productor(os.environ["BROKER_URL"], "dup", log)
    ev = new_event("metrics.sample", 103, LamportClock(), {
        "agent_id": "exp-dup", "address": "exp:0", "free": {"cpu": 1, "mem_mb": 1, "bw_mbps": 1},
        "capacity": {"cpu": 1, "mem_mb": 1, "bw_mbps": 1}, "cpu_load": 0.0, "experimento": True})
    for i in range(3):
        pub.publicar("metrics.sample.exp-dup", ev, max_wait=10)
        log(f"publicado msg_id={ev['msg_id'][:8]} (envío {i + 1}/3)")
    fin = time.time() + 20
    veces = 0
    while time.time() < fin:
        veces = sum(1 for x in repo.orden("metrics") if x.split(":")[2] == ev["msg_id"])
        if veces >= 1:
            time.sleep(3)  # dar tiempo a que lleguen los duplicados
            veces = sum(1 for x in repo.orden("metrics") if x.split(":")[2] == ev["msg_id"])
            break
        time.sleep(0.5)
    log(f"el coordinador procesó el mensaje {veces} vez/veces (esperado: 1)")
    print("RESULTADO:", "CORRECTO, idempotente" if veces == 1 else "FALLO")
    sys.exit(0 if veces == 1 else 1)


if __name__ == "__main__":
    main()
