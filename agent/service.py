"""Servidor gRPC AgentControl: pasos 1 y 3 de la Saga y la compensación del paso 1."""
from common.gen import coordinator_pb2 as pb
from common.gen import coordinator_pb2_grpc as pbg

from .resources import res_dict


class AgentControl(pbg.AgentControlServicer):
    def __init__(self, recursos, clock, log, agent_id):
        self.r, self.clock, self.log, self.id = recursos, clock, log, agent_id

    def Reserve(self, request, context):
        self.clock.update(request.lamport)
        ok, det = self.r.reservar(request.saga_id, res_dict(request.resources))
        self.log(f"[{self.id}] PASO 1 reservar saga={request.saga_id[:8]} -> {'OK' if ok else 'RECHAZADA'} ({det})")
        return pb.ReserveReply(ok=ok, detail=det, lamport=self.clock.tick())

    def Release(self, request, context):
        self.clock.update(request.lamport)
        ok, det = self.r.liberar(request.saga_id)
        self.log(f"[{self.id}] COMPENSACIÓN paso 1: liberar saga={request.saga_id[:8]} ({det})")
        return pb.Ack(ok=ok, detail=det, lamport=self.clock.tick())

    def Commit(self, request, context):
        self.clock.update(request.lamport)
        ok, det = self.r.confirmar(request.saga_id)
        self.log(f"[{self.id}] PASO 3 confirmar saga={request.saga_id[:8]} -> {'OK' if ok else 'ERROR'} ({det})")
        return pb.Ack(ok=ok, detail=det, lamport=self.clock.tick())
