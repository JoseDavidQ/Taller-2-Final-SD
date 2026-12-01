"""Asignación transaccional con el patrón Saga (Garcia-Molina y Salem, 1987), por orquestación.

Pasos y compensaciones:
  1. Reservar el recurso en el nodo origen      <->  liberar la reserva
  2. Replicar la asignación en la base de datos <->  borrar el registro de la asignación
  3. Confirmar la asignación y notificar        <->  (revertir) liberar en el agente y borrar el registro

Estados de la Saga (se guardan en Redis tras CADA transición, saga:<id>):
  EN_CURSO -> COMPLETADA
  EN_CURSO -> COMPENSANDO -> COMPENSADA            (un paso falló y se deshizo lo hecho)
  EN_CURSO -> COMPENSANDO -> FALLIDA                (también falló una compensación: requiere atención)
  EN_CURSO -> RECHAZADA                             (ningún nodo tenía capacidad; no hubo pasos)
El request_id es el identificador de la Saga: repetir la misma solicitud devuelve el resultado ya
guardado (idempotencia).
"""
import threading
import time

from common.events import new_event
from common.retry import retry

from .repo import CLAVES, TERMINALES


class FalloInyectado(Exception):
    """Fallo provocado a propósito (gancho de pruebas) para demostrar la compensación."""


class Orquestador:
    def __init__(self, repo, agentes, publicador, clock, node_id, log, notificar_max_wait=5):
        self.repo, self.agentes, self.pub = repo, agentes, publicador
        self.clock, self.node_id, self.log = clock, node_id, log
        self.notificar_max_wait = notificar_max_wait
        self._locks, self._glock = {}, threading.Lock()

    def _lock(self, sid):
        with self._glock:
            return self._locks.setdefault(sid, threading.Lock())

    # ------------------------------------------------------------ utilidades
    def _registrar(self, saga, linea):
        self.repo.log_saga(saga["saga_id"], linea)
        self.log(f"SAGA {saga['saga_id'][:8]} | {linea}")

    def _guardar(self, saga):
        self.repo.guardar_saga(saga)

    def _paso(self, saga, n, estado, detalle=""):
        for p in saga["pasos"]:
            if p["n"] == n:
                p["estado"], p["detalle"] = estado, detalle
        self._guardar(saga)

    def resumen(self, saga):
        return [f"paso {p['n']} {p['nombre']}: {p['estado']}" + (f" ({p['detalle']})" if p.get("detalle") else "")
                for p in saga["pasos"]]

    # ---------------------------------------------------------------- pasos
    def _paso1(self, saga):
        ok, det = self.agentes.reservar(saga["origen"], saga["saga_id"], saga["recursos"])
        if not ok:
            raise RuntimeError(f"el nodo origen rechazó la reserva: {det}")

    def _comp1(self, saga):
        self.agentes.liberar(saga["origen"], saga["saga_id"])

    def _paso2(self, saga):
        self.repo.guardar_asignacion(saga["saga_id"], {
            "saga_id": saga["saga_id"], "origin": saga["origen"], "requester": saga["solicitante"],
            "resources": saga["recursos"], "state": "REPLICADA", "ts": time.time()})

    def _comp2(self, saga):
        self.repo.borrar_asignacion(saga["saga_id"])

    def _paso3(self, saga):
        ok, det = self.agentes.confirmar(saga["origen"], saga["saga_id"])
        if not ok:
            raise RuntimeError(f"el agente no pudo confirmar: {det}")
        alloc = self.repo.asignacion(saga["saga_id"]) or {}
        alloc.update(state="CONFIRMADA", ts=time.time())
        self.repo.guardar_asignacion(saga["saga_id"], alloc)
        if not self._notificar(saga, "COMPLETADA", "asignación confirmada", obligatorio=True):
            raise RuntimeError("no se pudo notificar al agente (broker sin confirmar)")

    def _comp3(self, saga):
        self.agentes.liberar(saga["origen"], saga["saga_id"])  # revierte el commit del agente

    # ---------------------------------------------------------- notificación
    def _notificar(self, saga, estado, detalle, obligatorio=False):
        ev = new_event("allocation.result", self.node_id, self.clock,
                       {"saga_id": saga["saga_id"], "state": estado, "origin_node": saga.get("origen") or "",
                        "detail": detalle})
        return self.pub.publicar(f"allocation.result.{saga['solicitante']}", ev,
                                 max_wait=self.notificar_max_wait if obligatorio else 2)

    # ------------------------------------------------------------- ejecución
    def ejecutar(self, req):
        """Ejecuta (o devuelve ya ejecutada) la Saga de la solicitud `req`. Devuelve el registro de la Saga."""
        sid = req["request_id"]
        with self._lock(sid):
            previa = self.repo.saga(sid)
            if previa:
                if previa["estado"] in TERMINALES:
                    self.log(f"SAGA {sid[:8]} solicitud repetida: se devuelve el resultado guardado ({previa['estado']})")
                    return previa
                return previa  # en curso por otra ruta (idempotente)
            origen = self.repo.elegir_origen(req["recursos"], req.get("origen_preferido", ""))
            saga = {"saga_id": sid, "estado": "EN_CURSO", "origen": origen, "solicitante": req["solicitante"],
                    "recursos": req["recursos"], "falla_en_paso": int(req.get("falla_en_paso", 0)),
                    "creada": time.time(), "detalle": "",
                    "pasos": [{"n": 1, "nombre": "reservar", "estado": "PENDIENTE"},
                              {"n": 2, "nombre": "replicar", "estado": "PENDIENTE"},
                              {"n": 3, "nombre": "confirmar y notificar", "estado": "PENDIENTE"}]}
            if origen is None:
                saga["estado"], saga["detalle"] = "RECHAZADA", "ningún nodo vivo tiene capacidad suficiente"
                self._guardar(saga)
                self._registrar(saga, "EN_CURSO -> RECHAZADA (sin capacidad)")
                self._notificar(saga, "RECHAZADA", saga["detalle"])
                return saga
            self._guardar(saga)
            self._registrar(saga, f"EN_CURSO origen={origen} solicitante={saga['solicitante']} "
                                  f"recursos={saga['recursos']}")
            pasos = [(1, self._paso1, self._comp1), (2, self._paso2, self._comp2), (3, self._paso3, self._comp3)]
            hechos = []
            for n, accion, comp in pasos:
                try:
                    if saga["falla_en_paso"] == n:
                        raise FalloInyectado(f"fallo inyectado en el paso {n}")
                    accion(saga)
                except Exception as e:
                    self._paso(saga, n, "FALLO", str(e))
                    saga["estado"], saga["detalle"] = "COMPENSANDO", f"paso {n} falló: {e}"
                    self._guardar(saga)
                    self._registrar(saga, f"paso {n} FALLÓ ({e}) -> EN_CURSO -> COMPENSANDO")
                    self._compensar(saga, hechos + [(n, comp)] if n == 3 else hechos)
                    return saga
                self._paso(saga, n, "OK")
                self._registrar(saga, f"paso {n} OK")
                hechos.append((n, comp))
            saga["estado"], saga["detalle"] = "COMPLETADA", "asignación completada"
            self._guardar(saga)
            self._registrar(saga, "EN_CURSO -> COMPLETADA")
            return saga

    def _compensar(self, saga, hechos):
        fallida = False
        for n, comp in reversed(hechos):
            try:
                retry(lambda c=comp: c(saga), intentos=3, base=0.3, maximo=2.0)
                self._paso(saga, n, "COMPENSADO")
                self._registrar(saga, f"compensación del paso {n} OK")
            except Exception as e:
                fallida = True
                self._paso(saga, n, "COMPENSACION_FALLIDA", str(e))
                self._registrar(saga, f"compensación del paso {n} FALLÓ: {e}")
        saga["estado"] = "FALLIDA" if fallida else "COMPENSADA"
        self._guardar(saga)
        self._registrar(saga, f"COMPENSANDO -> {saga['estado']}")
        self._notificar(saga, saga["estado"], saga["detalle"])

    # -------------------------------------------------------- recuperación
    def recuperar(self, antiguedad=5.0, origen=None):
        """Tras un cambio de líder o caída: compensa las Sagas que quedaron a medias."""
        n = 0
        for sid in self.repo.ids_sagas():
            s = self.repo.saga(sid)
            if origen and s and s.get("origen") != origen:
                continue
            if s and s["estado"] in ("EN_CURSO", "COMPENSANDO") and time.time() - s.get("updated", 0) > antiguedad:
                comps = {1: self._comp1, 2: self._comp2, 3: self._comp3}
                hechos = [(p["n"], comps[p["n"]]) for p in s["pasos"] if p["estado"] in ("OK", "FALLO")]
                s["estado"], s["detalle"] = "COMPENSANDO", "recuperación: la Saga quedó incompleta"
                self._registrar(s, "recuperación tras fallo del coordinador: se compensa")
                self._compensar(s, hechos)
                n += 1
        return n

    def abortar_de_nodo(self, agente):
        """El nodo origen cayó: las Sagas en curso sobre él se compensan."""
        return self.recuperar(antiguedad=0, origen=agente)
