"""Sobre común de los eventos (ver schemas/event.schema.json)."""
import time
import uuid

from coord.clock import LamportClock  # reloj de Lamport del Taller 1

TIPOS = {"metrics.sample", "allocation.request", "allocation.result",
         "failover.node_down", "failover.node_up", "failover.leader_changed"}


def new_event(tipo, node_id, clock, payload, msg_id=None):
    """Crea un evento. El reloj de Lamport avanza (tick) al publicar."""
    if tipo not in TIPOS:
        raise ValueError(f"tipo de evento desconocido: {tipo}")
    return {
        "msg_id": msg_id or str(uuid.uuid4()),
        "type": tipo,
        "node_id": int(node_id),
        "lamport": clock.tick(),
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "payload": payload,
    }


def validate_event(ev):
    """Validación mínima del sobre. Devuelve la lista de problemas (vacía si está bien)."""
    errs = []
    for k in ("msg_id", "type", "node_id", "lamport", "ts", "payload"):
        if k not in ev:
            errs.append(f"falta {k}")
    if errs:
        return errs
    if ev["type"] not in TIPOS:
        errs.append("type desconocido")
    if not isinstance(ev["node_id"], int) or not isinstance(ev["lamport"], int) or ev["lamport"] < 1:
        errs.append("node_id/lamport inválidos")
    if not isinstance(ev["payload"], dict):
        errs.append("payload debe ser objeto")
    return errs


def orden_causal(ev):
    """Clave de orden del coordinador: (marca de Lamport, identificador de nodo)."""
    return (ev["lamport"], ev["node_id"], ev["msg_id"])
