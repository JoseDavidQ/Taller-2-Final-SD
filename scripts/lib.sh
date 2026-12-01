#!/usr/bin/env bash
# Funciones comunes de los scripts de experimentos. Dos modos de despliegue:
#   MODO=local (por defecto): docker-compose.yml, todo en una máquina (servicios agent1..3, coord1..3).
#   MODO=vm : docker-compose.nodo.yml repartido en 3 VM. Se ejecuta desde cualquier equipo con SSH por clave
#             a las VM (p. ej. el nodo 1):  MODO=vm NODOS="100.x.x.1 100.x.x.2 100.x.x.3" ./scripts/e3-flujo-completo.sh
#             (el broker corre en la ÚLTIMA VM de la lista).
MODO="${MODO:-local}"
read -r -a NODOS <<< "${NODOS:-}"
SSH_USER="${SSH_USER:-$USER}"
REPO_DIR="${REPO_DIR:-taller2-integracion-transacciones}"
VMC="docker compose -f docker-compose.nodo.yml"
NNODOS=${#NODOS[@]}
[ "$MODO" = "local" ] && NNODOS=3

_ssh() { local n=$1; shift; ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$SSH_USER@${NODOS[$((n-1))]}" "cd ~/$REPO_DIR && $*"; }

# ag N cmd...   ejecuta cmd dentro del contenedor del agente N
ag() { local n=$1; shift; if [ "$MODO" = vm ]; then _ssh "$n" "$VMC exec -T agent $*"; else docker compose exec -T "agent$n" "$@"; fi; }
# co N cmd...   ejecuta cmd dentro del contenedor del coordinador N
co() { local n=$1; shift; if [ "$MODO" = vm ]; then _ssh "$n" "$VMC exec -T coordinator $*"; else docker compose exec -T "coord$n" "$@"; fi; }
# broker stop|start
broker() { if [ "$MODO" = vm ]; then _ssh "$NNODOS" "$VMC $1 rabbitmq"; else docker compose "$1" rabbitmq; fi; }
# logs_desde <marca-UTC> : registros de agentes y coordinadores de TODOS los nodos
logs_desde() {
  local t=$1
  if [ "$MODO" = vm ]; then
    for n in $(seq 1 "$NNODOS"); do _ssh "$n" "$VMC logs --no-log-prefix --since $t agent coordinator" 2>/dev/null; done
  else
    docker compose logs --no-log-prefix --since "$t" agent1 agent2 agent3 coord1 coord2 coord3 2>/dev/null
  fi
}
# estado de los contenedores de todos los nodos
ps_todos() {
  if [ "$MODO" = vm ]; then
    for n in $(seq 1 "$NNODOS"); do echo "-- VM $n (${NODOS[$((n-1))]})"; _ssh "$n" "$VMC ps --format 'table {{.Service}}\t{{.Status}}'"; done
  else docker compose ps --format "table {{.Name}}\t{{.Status}}"; fi
}
