# Usamos la imagen oficial de Python como base
FROM python:3.10-slim

# Establecemos el directorio de trabajo dentro del contenedor
WORKDIR /app

# Copiamos los archivos del proyecto al contenedor
COPY . /app

# Instalamos dependencias del sistema necesarias, incluyendo Supervisor y herramientas útiles
RUN apt-get update && \
    apt-get install -y \
        supervisor \
        procps \
        gettext \
        curl \
        gnupg \
        build-essential \
        wget \
        libta-lib0 \
        libta-lib0-dev && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Instalamos las dependencias de Python
RUN pip install argparse redis psycopg2-binary asyncpg aiohttp typing_extensions requests kafka-python

# Copiamos el script de inicio
RUN chmod +x /app/start.sh


# Comando para iniciar supervisord a través del start.sh
CMD ["/app/start.sh"]
