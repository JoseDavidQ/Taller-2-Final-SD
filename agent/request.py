"""Pide una asignación de recursos al coordinador (cliente del agente).

    python -m agent.request --cpu 1 --mem 256 --bw 10 [--origin agent2] [--fail-step 2] [--id mi-saga-1]
Se ejecuta DENTRO del contenedor del agente:  docker compose exec agent1 python -m agent.request ...
"""
import argparse
import os
import uuid

import grpc

from common.coord_client import ClienteCoordinador, parsear_coordinadores
from common.gen import coordinator_pb2 as pb
from common.gen import coordinator_pb2_grpc as pbg
from common.log import make_logger
from coord.clock import LamportClock


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cpu", type=int, default=1)
    ap.add_argument("--mem", type=int, default=256)
    ap.add_argument("--bw", type=int, default=10)
    ap.add_argument("--origin", default="")
    ap.add_argument("--fail-step", type=int, default=0, help="gancho de pruebas: 2 = falla el paso 2")
    ap.add_argument("--id", default="")
    a = ap.parse_args()
    agent_id = os.environ.get("AGENT_ID", "agent1")
    log = make_logger(f"{agent_id}-cli")
    cli = ClienteCoordinador(pbg.CoordinatorStub, parsear_coordinadores(os.environ["COORDINATORS"]), log,
                             timeout=float(os.environ.get("RPC_TIMEOUT", "5")))
    clock = LamportClock()
    req = pb.AllocationRequest(request_id=a.id or str(uuid.uuid4()), requester_id=agent_id,
                               requester_node=int(os.environ.get("NODE_ID", "1")),
                               resources=pb.Resources(cpu=a.cpu, mem_mb=a.mem, bw_mbps=a.bw),
                               preferred_origin=a.origin, fail_at_step=a.fail_step, lamport=clock.tick())
    log(f"solicitud de asignación id={req.request_id[:8]} recursos=({a.cpu} cpu, {a.mem} MB, {a.bw} Mbps) "
        f"fallo_inyectado={a.fail_step}")
    try:
        r = cli.llamar("RequestAllocation", req)
    except grpc.RpcError as e:
        log(f"la solicitud falló: {e.code().name} {e.details()}")
        raise SystemExit(2)
    log(f"RESPUESTA saga={r.saga_id[:8]} estado={r.state} origen={r.origin_node or '-'} detalle={r.detail}")
    for paso in r.steps:
        log(f"   {paso}")
    raise SystemExit(0 if r.state == "COMPLETADA" else 1)


if __name__ == "__main__":
    main()
