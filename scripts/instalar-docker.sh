#!/usr/bin/env bash
# Instala Docker Engine + Compose v2 en una VM Debian 13 / Ubuntu Server (usa el script oficial).
# Uso:  ./scripts/instalar-docker.sh      (después cierra sesión y vuelve a entrar para usar docker sin sudo)
set -euo pipefail
if command -v docker >/dev/null 2>&1; then
  echo "Docker ya está instalado: $(docker --version)"
else
  curl -fsSL https://get.docker.com -o /tmp/get-docker.sh
  sudo sh /tmp/get-docker.sh
fi
sudo usermod -aG docker "$USER"
sudo systemctl enable --now docker
docker compose version || sudo docker compose version
echo "Listo. Cierra la sesión SSH y vuelve a entrar para que el grupo 'docker' tenga efecto."
