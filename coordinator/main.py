"""Coordinador: elección (Taller 1) + API gRPC + consumidores del broker + Saga + vigilancia.

Variables de entorno: NODE_ID, CLUSTER_CONFIG, REDIS_HOST, REDIS_PORT, REDIS_PASSWORD, BROKER_URL,
GRPC_PORT, AGENT_TIMEOUT (s sin métricas para declarar caído a un agente), LOG_DIR,
ORDEN_SILENCIO / ORDEN_ESPERA_MAX (ventana de ordenación por Lamport, en s).
"""
import os
import signal
import threading
import time
from concurrent import futures

import grpc
import redis

from common.events import new_event
from common.gen import coordinator_pb2_grpc as pbg
from common.log import make_logger
from common.messaging import Consumidor, DedupeRedis, Productor
from coord.clock import LamportClock

from .agentes import ClientesAgente
from .eleccion import Eleccion
from .repo import Repo
from .saga import Orquestador
from .service import Coordinador


class Contexto:
    pass


def main(env=os.environ):
    node_id = int(env.get("NODE_ID", "1"))
    log = make_logger(f"coord{node_id}")
    stop = threading.Event()
    clock = LamportClock()

    eleccion = Eleccion(node_id, env.get("CLUSTER_CONFIG", "/app/config/cluster.compose.json"),
                        env.get("LOG_DIR", "/data/logs"))
    r = redis.Redis(host=env.get("REDIS_HOST", "localhost"), port=int(env.get("REDIS_PORT", "6379")),
                    password=env.get("REDIS_PASSWORD") or None, decode_responses=True,
                    socket_timeout=3, socket_connect_timeout=3)
    repo = Repo(r)
    broker = env.get("BROKER_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
    pub = Productor(broker, f"coord{node_id}-pub", log)
    agentes = ClientesAgente(repo, clock, log, timeout=float(env.get("AGENT_RPC_TIMEOUT", "3")))
    saga = Orquestador(repo, agentes, pub, clock, node_id, log)

    def publicar_evento(tipo, payload):
        ev = new_event(tipo, node_id, clock, payload)
        ok = pub.publicar(f"{tipo}.{payload.get('agent_id', node_id)}", ev, max_wait=5)
        if not ok:
            log(f"evento {tipo} sin confirmar por el broker")
        return ok

    ctx = Contexto()
    ctx.repo, ctx.saga, ctx.eleccion, ctx.clock, ctx.log = repo, saga, eleccion, clock, log
    ctx.publicar_evento = publicar_evento
    eleccion.iniciar()

    # ----------------------------------------------------- manejadores del broker
    def on_metricas(ev):
        p = ev["payload"]
        clock.update(ev["lamport"])
        if p.get("experimento"):  # eventos de los experimentos: solo cuentan para el registro de orden
            return
        nuevo = repo.guardar_metricas(p["agent_id"], {"agent_id": p["agent_id"], "address": p["address"],
                                                      "free": p["free"], "capacity": p["capacity"],
                                                      "cpu_load": p["cpu_load"]},
                                      ev["lamport"], ev["node_id"], "broker")
        clock.update(ev["lamport"])
        if not nuevo:
            log(f"métrica de {p['agent_id']} (lamport={ev['lamport']}) ya era más antigua: se conserva la más reciente")

    def on_solicitud(ev):
        clock.update(ev["lamport"])
        p = ev["payload"]
        res = saga.ejecutar({"request_id": p["request_id"], "solicitante": p["requester_id"],
                             "recursos": p["resources"], "origen_preferido": p.get("preferred_origin", ""),
                             "falla_en_paso": p.get("fail_at_step", 0)})
        log(f"solicitud asíncrona {p['request_id'][:8]} -> {res['estado']}")

    def on_failover(ev):
        clock.update(ev["lamport"])
        p = ev["payload"]
        if ev["type"] == "failover.node_down":
            repo.marcar_nodo(p["agent_id"], True)
            n = saga.abortar_de_nodo(p["agent_id"])
            log(f"FAILOVER: nodo {p['agent_id']} marcado caído; sagas compensadas: {n}")
        elif ev["type"] == "failover.node_up":
            repo.marcar_nodo(p["agent_id"], False)
            log(f"FAILOVER: nodo {p['agent_id']} marcado arriba")
        else:
            log(f"FAILOVER: nuevo líder {p.get('leader_id')} (término {p.get('term')})")

    dedupe = DedupeRedis(r)
    activo = eleccion.es_lider
    silencio = float(env.get("ORDEN_SILENCIO", "0.5"))
    espera = float(env.get("ORDEN_ESPERA_MAX", "3"))
    consumidores = [
        Consumidor(broker, "metrics", on_metricas, f"coord{node_id}-metrics", log, dedupe, activo, ordenar=True,
                   silencio=silencio, espera_max=espera, on_procesado=lambda c, ev: repo.registrar_orden(c, ev)),
        Consumidor(broker, "allocations", on_solicitud, f"coord{node_id}-alloc", log, dedupe, activo, prefetch=10),
        Consumidor(broker, "failover", on_failover, f"coord{node_id}-failover", log, dedupe, activo, prefetch=10),
    ]
    for c in consumidores:
        threading.Thread(target=c.correr, args=(stop,), daemon=True).start()

    # ----------------------------------------------------------- vigilante
    def vigilante():
        era_lider, termino = False, -1
        frescura = float(env.get("AGENT_TIMEOUT", "10"))
        while not stop.is_set():
            try:
                lider = eleccion.es_lider()
                if lider and (not era_lider or termino != eleccion.termino()):
                    termino = eleccion.termino()
                    log(f"SOY EL COORDINADOR (término {termino}): atiendo gRPC y consumo del broker")
                    publicar_evento("failover.leader_changed", {"leader_id": node_id, "term": termino})
                    n = saga.recuperar()
                    if n:
                        log(f"recuperación: {n} saga(s) a medias compensadas")
                era_lider = lider
                if lider:
                    ahora = time.time()
                    for ag, m in repo.todas_metricas().items():
                        if not m.get("down") and ahora - m["ts"] > frescura:
                            log(f"el agente {ag} lleva {ahora - m['ts']:.0f}s sin reportar: se declara CAÍDO")
                            publicar_evento("failover.node_down", {"agent_id": ag,
                                                                   "last_seen_s": round(ahora - m["ts"], 1)})
                            repo.marcar_nodo(ag, True)
            except Exception as e:
                log(f"vigilante: {type(e).__name__}: {e}")
            stop.wait(2)

    threading.Thread(target=vigilante, daemon=True).start()

    # --------------------------------------------------------------- gRPC
    servidor = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    pbg.add_CoordinatorServicer_to_server(Coordinador(ctx), servidor)
    puerto = int(env.get("GRPC_PORT", "50051"))
    servidor.add_insecure_port(f"0.0.0.0:{puerto}")
    servidor.start()
    log(f"coordinador {node_id} listo (gRPC :{puerto}); esperando elección...")
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    try:
        while not stop.is_set():
            time.sleep(0.5)
    except KeyboardInterrupt:
        stop.set()
    servidor.stop(2)
    eleccion.detener()


if __name__ == "__main__":
    main()
