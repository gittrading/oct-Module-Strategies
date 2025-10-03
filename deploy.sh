#!/bin/bash


# Verifica si Docker está instalado
if ! command -v docker &> /dev/null; then
  echo "🐋 Docker no está instalado. Instalándolo..."
  if [ -f /etc/os-release ]; then
    . /etc/os-release
    if [[ "$ID" == "ubuntu" || "$ID" == "debian" ]]; then
      sudo apt-get update
      sudo apt-get install -y docker.io || { echo "❌ Error al instalar Docker"; exit 1; }
    elif [[ "$ID" == "centos" || "$ID" == "fedora" ]]; then
      sudo yum install -y docker || { echo "❌ Error al instalar Docker"; exit 1; }
    else
      echo "❌ Distribución no soportada para instalación automática de Docker"
      exit 1
    fi
  else
    echo "❌ No se pudo determinar la distribución del sistema operativo"
    exit 1
  fi
  sudo systemctl start docker
  sudo systemctl enable docker
  echo "✅ Docker instalado y configurado correctamente"
else
  echo "✅ Docker ya está instalado"
fi

# Limpiar imágenes, contenedores y volúmenes no usados
echo "🧹 Limpiando contenedores y imágenes huérfanas..."
docker system prune -f

# Eliminar imágenes <none> y contenedores antiguos
echo "🧼 Eliminando imágenes <none>..."
docker image prune -f

# Detener y eliminar contenedores de servicios previos
echo "⏹️ Deteniendo contenedores antiguos..."
docker compose down || { echo "❌ Falló al detener contenedores"; exit 1; }

# Construir y arrancar los contenedores con docker compose
echo "🔨 Construyendo imagen Docker desde cero (sin caché)..."
docker compose up --build -d

# Mensaje de éxito
echo "✅ Despliegue completado. 👌 "

# Limpiar imágenes, contenedores y volúmenes no usados
echo "🧹 Limpiando contenedores y imágenes huérfanas..."
docker system prune -f

# Eliminar imágenes <none> y contenedores antiguos
echo "🧼 Eliminando imágenes <none>..."
docker image prune -f