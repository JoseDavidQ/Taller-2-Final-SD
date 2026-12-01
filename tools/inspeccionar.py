"""Consulta la base de datos (Redis) para las evidencias.

    docker compose exec coord1 python -m tools.inspeccionar sagas      # tabla de estados de las Sagas
    docker compose exec coord1 python -m tools.inspeccionar saga <id>  # historial de una Saga
    docker compose exec coord1 python -m tools.inspeccionar metricas
    docker compose exec coord1 python -m tools.inspeccionar asignaciones
    docker compose exec coord1 python -m tools.inspeccionar orden
Lee REDIS_HOST y REDIS_PASSWORD del entorno (cualquier coordinador sirve: las réplicas tienen los datos).
"""
import json
import os
import sys
import time

import redis

from coordinator.repo import Repo


def conectar():
    r = redis.Redis(host=os.environ.get("REDIS_HOST", "localhost"), port=int(os.environ.get("REDIS_PORT", "6379")),
                    password=os.environ.get("REDIS_PASSWORD") or None, decode_responses=True, socket_timeout=3)
    return Repo(r)


def cmd_sagas(repo):
    print(f"{'saga':<10}{'estado':<13}{'origen':<9}{'paso 1':<14}{'paso 2':<14}{'paso 3':<14}detalle")
    for sid in repo.ids_sagas():
        s = repo.saga(sid)
        p = {x["n"]: x["estado"] for x in s["pasos"]}
        print(f"{sid[:8]:<10}{s['estado']:<13}{str(s.get('origen') or '-'):<9}{p.get(1, ''):<14}{p.get(2, ''):<14}"
              f"{p.get(3, ''):<14}{s.get('detalle', '')}")


def cmd_saga(repo, sid):
    cand = [x for x in repo.ids_sagas() if x.startswith(sid)]
    if not cand:
        print("no existe")
        return
    s = repo.saga(cand[0])
    print(json.dumps({k: s[k] for k in ("saga_id", "estado", "origen", "solicitante", "recursos", "detalle", "pasos")},
                     indent=2, ensure_ascii=False))
    print("--- historial de estados (log persistente en Redis) ---")
    for linea in repo.historial_saga(cand[0]):
        print(linea)


def cmd_metricas(repo):
    for ag, m in sorted(repo.todas_metricas().items()):
        if m.get("address", "").startswith("exp"):
            continue
        print(f"{ag}: libres={m['free']} lamport={m['lamport']} nodo={m['node_id']} fuente={m['source']} "
              f"{'CAIDO' if m.get('down') else 'ARRIBA'} hace {time.time() - m['ts']:.0f}s")


def cmd_asignaciones(repo):
    for k in sorted(repo.r.scan_iter("alloc:*")):
        print(k, repo.r.get(k))


def cmd_orden(repo):
    for linea in repo.orden("metrics")[-40:]:
        print(linea)


if __name__ == "__main__":
    repo = conectar()
    c = sys.argv[1] if len(sys.argv) > 1 else "sagas"
    if c == "sagas":
        cmd_sagas(repo)
    elif c == "saga":
        cmd_saga(repo, sys.argv[2])
    elif c == "metricas":
        cmd_metricas(repo)
    elif c == "asignaciones":
        cmd_asignaciones(repo)
    elif c == "orden":
        cmd_orden(repo)
    else:
        print(__doc__)
