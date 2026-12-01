"""Experimento de orden causal (3.3): dos 'agentes' publican eventos DE FORMA CONCURRENTE en la cola
metrics y se comprueba que el coordinador los procesa en el orden (Lamport, nodo).

    docker compose exec coord1 python -m tools.lamport_experimento [N]
Corre dentro del contenedor del coordinador (necesita BROKER_URL y acceso a Redis).
"""
import os
import random
import sys
import threading
import time

import redis

from common.events import new_event, orden_causal
from common.log import make_logger
from common.messaging import Productor
from coord.clock import LamportClock
from coordinator.repo import Repo

log = make_logger("experimento-lamport")


def agente(nombre, node_id, n, broker, publicados, barrera, desfase):
    clock = LamportClock(desfase)
    pub = Productor(broker, nombre, lambda m: None)
    barrera.wait()
    for i in range(n):
        for _ in range(random.randint(0, 2)):  # eventos locales: el reloj avanza sin publicar
            clock.tick()
        ev = new_event("metrics.sample", node_id, clock,
                       {"agent_id": nombre, "address": "exp:0", "free": {"cpu": 1, "mem_mb": 1, "bw_mbps": 1},
                        "capacity": {"cpu": 1, "mem_mb": 1, "bw_mbps": 1}, "cpu_load": 0.0, "experimento": True})
        publicados.append(ev)
        pub.publicar(f"metrics.sample.{nombre}", ev, max_wait=20)
        time.sleep(random.uniform(0, 0.02))
    pub.cerrar()


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    broker = os.environ["BROKER_URL"]
    repo = Repo(redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), password=os.environ.get("REDIS_PASSWORD") or None,
                            decode_responses=True))
    publicados, barrera = [], threading.Barrier(2)
    hilos = [threading.Thread(target=agente, args=("exp-A", 101, n, broker, publicados, barrera, 0)),
             threading.Thread(target=agente, args=("exp-B", 102, n, broker, publicados, barrera, 0))]
    log(f"dos agentes (nodo 101 y 102) publican {n} eventos cada uno, a la vez")
    t0 = time.time()
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()
    ids = {e["msg_id"] for e in publicados}
    log(f"publicados {len(publicados)} eventos en {time.time() - t0:.2f}s; esperando al coordinador...")

    fin = time.time() + 40
    procesados = []
    while time.time() < fin:
        procesados = [x for x in repo.orden("metrics") if x.split(":")[2] in ids]
        if len(procesados) >= len(ids):
            break
        time.sleep(0.5)

    llegada = [f"{e['lamport']}:{e['node_id']}" for e in publicados]          # orden de publicación (aprox. de llegada)
    proc = [":".join(x.split(":")[:2]) for x in procesados[:len(ids)]]
    esperado = [f"{e['lamport']}:{e['node_id']}" for e in sorted(publicados, key=orden_causal)]
    print("\nORDEN DE PUBLICACIÓN (Lamport:nodo):\n  " + " ".join(llegada))
    print("\nORDEN DE PROCESAMIENTO DEL COORDINADOR (Lamport:nodo):\n  " + " ".join(proc))
    print("\nORDEN ESPERADO, por (Lamport, nodo):\n  " + " ".join(esperado))
    ok = len(proc) == len(ids) and proc == esperado
    print(f"\nRESULTADO: {'CORRECTO, el coordinador procesó en orden (Lamport, nodo)' if ok else 'FALLO: orden distinto'}")
    print(f"eventos publicados: {len(ids)}  procesados: {len(proc)}  publicación distinta del orden final: {llegada != esperado}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
