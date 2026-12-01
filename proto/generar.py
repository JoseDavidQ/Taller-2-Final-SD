"""Genera los stubs de gRPC a partir de coordinator.proto en common/gen/.

    python proto/generar.py
Los Dockerfiles lo ejecutan al construir la imagen; en local hay que correrlo una vez.
"""
import os
import re
import sys

from grpc_tools import protoc

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SALIDA = os.path.join(RAIZ, "common", "gen")
os.makedirs(SALIDA, exist_ok=True)

rc = protoc.main(["protoc", f"-I{os.path.join(RAIZ, 'proto')}", f"--python_out={SALIDA}",
                  f"--grpc_python_out={SALIDA}", os.path.join(RAIZ, "proto", "coordinator.proto")])
if rc != 0:
    sys.exit(rc)

# el stub generado usa un import absoluto; lo volvemos relativo para que funcione como paquete
ruta = os.path.join(SALIDA, "coordinator_pb2_grpc.py")
txt = open(ruta, encoding="utf-8").read()
txt = re.sub(r"^import coordinator_pb2 as coordinator__pb2", "from . import coordinator_pb2 as coordinator__pb2",
             txt, flags=re.M)
open(ruta, "w", encoding="utf-8", newline="\n").write(txt)
open(os.path.join(SALIDA, "__init__.py"), "w").write("")
print("stubs generados en", SALIDA)
