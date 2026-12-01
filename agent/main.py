"""Agente: reporta métricas por gRPC (síncrono) y por el broker (asíncrono), atiende los pasos de la
Saga y recibe las notificaciones de asignación.

Variables de entorno: AGENT_ID, NODE_ID, AGENT_ADDRESS (host:puerto anunciado), AGENT_PORT,
COORDINATORS ("1=coord1:50051,..."), BROKER_URL, CAP_CPU, CAP_MEM_MB, CAP_BW_MBPS,
METRICS_INTERVAL, RPC_TIMEOUT, RPC_RETRIES.
"""
import os
import random
import signal
import threading
import time
from concurrent import futures

import grpc

from common.coord_client import ClienteCoordinador, parsear_coordinadores
from common.events import new_event
from common.gen import coordinator_pb2 as pb
from common.gen import coordinator_pb2_grpc as pbg
from common.log import make_logger
from common.messaging import Consumidor, DedupeMemoria, Productor, cola_notificacion
from coord.clock import LamportClock

from .resources import Recursos
from .service import AgentControl


class Agente:
    def __init__(self, env=os.environ):
        self.id = env.get("AGENT_ID", "agent1")
        self.node_id = int(env.get("NODE_ID", "1"))
        self.port = int(env.get("AGENT_PORT", "50061"))
        self.address = env.get("AGENT_ADDRESS", f"localhost:{self.port}")
        self.interval = float(env.get("METRICS_INTERVAL", "3"))
        self.broker = env.get("BROKER_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
        self.log = make_logger(self.id)
        self.clock = LamportClock()
        self.recursos = Recursos({"cpu": int(env.get("CAP_CPU", "4")), "mem_mb": int(env.get("CAP_MEM_MB", "4096")),
                                  "bw_mbps": int(env.get("CAP_BW_MBPS", "100"))})
        dirs = parsear_coordinadores(env.get("COORDINATORS", "1=localhost:50051"))
        self.coord = ClienteCoordinador(pbg.CoordinatorStub, dirs, self.log,
                                        timeout=float(env.get("RPC_TIMEOUT", "3")),
                                        intentos=int(env.get("RPC_RETRIES", "6")))
        self.pub = Productor(self.broker, f"{self.id}-pub", self.log)
        self.stop = threading.Event()
        self.noti_cola, self.noti_claves = cola_notificacion(self.id)

    # ------------------------------------------------------------ métricas
    def _carga(self, libres):
        base = 1 - libres["cpu"] / max(1, self.recursos.cap["cpu"])
        return round(min(1.0, max(0.0, base + random.uniform(-0.05, 0.05))), 3)

    def ciclo_metricas(self):
        while not self.stop.is_set():
            libres = self.recursos.libres()
            carga = self._carga(libres)
            cap = self.recursos.cap
            # 1) reporte síncrono por gRPC (contrato, timeout y reintentos con backoff)
            req = pb.MetricsReport(agent_id=self.id, node_id=self.node_id, agent_address=self.address,
                                   free=pb.Resources(**libres), capacity=pb.Resources(**cap), cpu_load=carga,
                                   lamport=self.clock.tick(), msg_id=f"{self.id}-{time.time_ns()}")
            try:
                ack = self.coord.llamar("ReportMetrics", req)
                self.clock.update(ack.lamport)
                self.log(f"métricas gRPC confirmadas por coordinador {ack.leader_id} (término {ack.term}), "
                         f"libres={libres}, asignaciones vigentes={len(ack.active_assignments)}")
            except grpc.RpcError as e:
                self.log(f"no se pudo reportar por gRPC tras los reintentos: {e.code().name}")
            # 2) evento asíncrono por el broker (confirmado por el broker; se reintenta si se cae)
            ev = new_event("metrics.sample", self.node_id, self.clock,
                           {"agent_id": self.id, "address": self.address, "free": libres, "capacity": cap,
                            "cpu_load": carga})
            if not self.pub.publicar(f"metrics.sample.{self.id}", ev, max_wait=5):
                self.log(f"evento de métricas NO confirmado (broker caído); se reintentará en el próximo ciclo "
                         f"(lamport={ev['lamport']})")
            self.stop.wait(self.interval)

    # ------------------------------------------------------ notificaciones
    def _notificacion(self, ev):
        self.clock.update(ev["lamport"])
        p = ev["payload"]
        self.log(f"NOTIFICACIÓN de asignación: saga={p['saga_id'][:8]} estado={p['state']} "
                 f"origen={p['origin_node']} ({p.get('detail', '')}) lamport={ev['lamport']}")

    def ciclo_notificaciones(self):
        c = Consumidor(self.broker, self.noti_cola, self._notificacion, f"{self.id}-noti", self.log,
                       DedupeMemoria(), extra_colas={self.noti_cola: self.noti_claves}, prefetch=20)
        c.correr(self.stop)

    # ---------------------------------------------------------------- run
    def correr(self):
        servidor = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
        pbg.add_AgentControlServicer_to_server(AgentControl(self.recursos, self.clock, self.log, self.id), servidor)
        servidor.add_insecure_port(f"0.0.0.0:{self.port}")
        servidor.start()
        self.log(f"agente listo: nodo={self.node_id} gRPC={self.address} capacidad={self.recursos.cap}")
        for fn in (self.ciclo_metricas, self.ciclo_notificaciones):
            threading.Thread(target=fn, daemon=True).start()
        signal.signal(signal.SIGTERM, lambda *_: self.stop.set())
        try:
            while not self.stop.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            self.stop.set()
        servidor.stop(2)


if __name__ == "__main__":
    Agente().correr()
