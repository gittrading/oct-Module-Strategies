#!/bin/bash

### ----------------------------------------------------------------
### SCRIPT PARA SUBIR/ACTUALIZAR LA IMAGEN DEL DOCKER EN EL DOCCER HUB
### ----------------------------------------------------------------
# Este script automatiza el proceso de construcción, etiquetado, subida y limpieza de imágenes Docker al docker hub.
# 1. Verifica si Docker está instalado y lo instala si es necesario.
# 2. Comprueba si el usuario está logueado en Docker Hub.
# 3. Construye una imagen Docker local basada en el Dockerfile del directorio actual.
# 4. Sube la imagen al repositorio de Docker Hub.
# 5. Elimina la imagen local para liberar espacio.
# 6. Realiza una limpieza de contenedores, imágenes y volúmenes no utilizados.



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

# Verifica si estás logueado en Docker
if ! docker info | grep -q "Username: devmm4"; then
  echo "🔐 No estás logueado en Docker Hub. Iniciando sesión..."
  docker login -u devmm4 || { echo "❌ Error al iniciar sesión"; exit 1; }
else
  echo "✅ Ya estás logueado como devmm4"
fi

# # Obtener el nombre del branch actual
# branch=$(git branch --show-current)
# # Imprimir el nombre del branch actual
# echo " 🐱 GitHub Branch actual: $branch"

# Nombre de la imagen
IMAGE_NAME="devmm4/trading-module-syncdata:latest"
# IMAGE_NAME="devmm4/trading-module-coinfeed:$branch"

echo " 🐋 Docker IMAGE_NAME : $IMAGE_NAME"

# Construir la imagen local
echo "🔨 Construyendo la imagen Docker..."
docker build -t $IMAGE_NAME . || { echo "❌ Falló la construcción de la imagen"; exit 1; }

# Subir la imagen al Docker Hub
echo "📦 Subiendo la imagen a Docker Hub..."
docker push $IMAGE_NAME || { echo "❌ Falló al subir la imagen"; exit 1; }

# Eliminar la imagen local
echo "🗑️ Eliminando imagen local..."
docker rmi $IMAGE_NAME || echo "⚠️ No se pudo eliminar la imagen local"

# Limpiar contenedores, imágenes y volúmenes no utilizados
echo "🧹 Limpiando sistema Docker..."
docker system prune -f

# Limpiar imágenes <none>
echo "🧼 Limpiando imágenes <none>..."
docker image prune -f

echo "✅ Imagen actualizada y limpieza completada."