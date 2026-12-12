#!/usr/bin/env bash
# 1_install_docker.sh
# One-shot
# installs Docker Engine on Ubuntu via the official repository.
# Usage: ./src/1_install_docker.sh
# Run OUTSIDE .venv, from any directory.

set -euo pipefail

echo "==> [1/5] Suppression des anciennes versions de Docker (si présentes)"
sudo apt remove -y $(dpkg --get-selections \
  docker.io docker-compose docker-compose-v2 docker-doc \
  docker-buildx podman-docker containerd runc 2>/dev/null | cut -f1) || true

echo "==> [2/5] Installation des prérequis (ca-certificates, curl)"
sudo apt update
sudo apt install -y ca-certificates curl

echo "==> [3/5] Ajout de la clé GPG officielle de Docker"
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
  -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc

echo "==> [4/5] Ajout du dépôt Docker à APT"
sudo tee /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF

echo "==> [5/5] Installation de Docker et des plugins"
sudo apt update
sudo apt install -y docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin

echo "==> Ajout de l'utilisateur '$USER' au groupe 'docker'"
sudo usermod -aG docker "$USER"

echo "==> Vérification de l'installation"
sudo docker run --rm hello-world

echo
echo "✅ Docker est installé."
echo "⚠️  IMPORTANT : ferme TOUS les terminaux VS Code et rouvre-en un nouveau"
echo "    pour que l'appartenance au groupe 'docker' soit prise en compte."
echo "    Ensuite, 'docker ps' doit fonctionner sans sudo."