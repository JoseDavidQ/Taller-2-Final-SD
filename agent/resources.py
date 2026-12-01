"""Contabilidad de recursos de un agente: capacidad, reservas (paso 1) y asignaciones (paso 3)."""
import threading

CLAVES = ("cpu", "mem_mb", "bw_mbps")


def res_dict(r):
    return {k: int(getattr(r, k)) for k in CLAVES}


class Recursos:
    def __init__(self, capacidad):
        self.cap = {k: int(capacidad[k]) for k in CLAVES}
        self.reservas = {}   # saga_id -> dict
        self.asignadas = {}  # saga_id -> dict
        self.lock = threading.Lock()

    def _usado(self):
        u = {k: 0 for k in CLAVES}
        for grupo in (self.reservas, self.asignadas):
            for r in grupo.values():
                for k in CLAVES:
                    u[k] += r[k]
        return u

    def libres(self):
        with self.lock:
            u = self._usado()
            return {k: self.cap[k] - u[k] for k in CLAVES}

    # --- pasos de la Saga (todos idempotentes por saga_id) ---
    def reservar(self, saga_id, pedido):
        with self.lock:
            if saga_id in self.reservas or saga_id in self.asignadas:
                return True, "ya reservada (idempotente)"
            u = self._usado()
            for k in CLAVES:
                if self.cap[k] - u[k] < pedido[k]:
                    return False, f"sin capacidad de {k}: libre {self.cap[k] - u[k]}, pedido {pedido[k]}"
            self.reservas[saga_id] = dict(pedido)
            return True, "reservada"

    def liberar(self, saga_id):
        with self.lock:
            existia = self.reservas.pop(saga_id, None) is not None or self.asignadas.pop(saga_id, None) is not None
            return True, "liberada" if existia else "no existía (idempotente)"

    def confirmar(self, saga_id):
        with self.lock:
            if saga_id in self.asignadas:
                return True, "ya confirmada (idempotente)"
            r = self.reservas.pop(saga_id, None)
            if r is None:
                return False, "no hay reserva para confirmar"
            self.asignadas[saga_id] = r
            return True, "confirmada"

    def instantanea(self):
        with self.lock:
            return {"capacidad": dict(self.cap), "reservas": {k: dict(v) for k, v in self.reservas.items()},
                    "asignadas": {k: dict(v) for k, v in self.asignadas.items()}}
