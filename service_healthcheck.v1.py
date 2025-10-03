#!/usr/bin/env python3
"""
Monitor de servicios supervisados y limpieza de logs.

Este script:
1. Lee un archivo de configuración de Supervisor (`supervisord.conf`).
2. Extrae la lista de programas configurados.
3. Consulta periódicamente el estado de cada servicio con `supervisorctl`.
4. Envía el estado de los servicios a Kafka.
5. Supervisa el tamaño de los archivos de log de cada servicio.
6. Si un log excede un tamaño máximo, conserva solo las últimas líneas
   (últimos N KB) para evitar que el archivo crezca indefinidamente.

Autor: [Tu Nombre]
Versión: 1.0
"""

import subprocess
import time
import re
import os
import socket
from pathlib import Path

from kafka_notifier import KafkaNotifier

# Ruta del archivo de configuración de Supervisor
SUPERVISOR_CONF_PATH = "/app/supervisord.conf"

# Parámetros de control
CHECK_INTERVAL = 60         # Segundos entre chequeos
MAX_LOG_SIZE_MB = 50        # Tamaño máximo de log antes de limpieza
KEEP_LAST_KB = 512          # Cantidad de KB a conservar al limpiar

# Variables de entorno para Kafka y contexto
COUNTRY_ID = os.getenv("COUNTRY_ID")
ENVIRONMENT = os.getenv("ENVIRONMENT")
DOCKER_ID = os.getenv("DOCKER_ID")
DOCKER_ID_OS = socket.gethostname()
DOCKER_KAFKA_TOPIC = os.getenv("DOCKER_KAFKA_TOPIC")
DOCKER_KAKFA_SERVER = os.getenv("DOCKER_KAKFA_SERVER")
KAFKA_TOPIC = f"{ENVIRONMENT}-docker-{DOCKER_ID}-{DOCKER_KAFKA_TOPIC}"


def extract_programs_from_conf(conf_path):
    """
    Extrae la lista de programas definidos en un archivo de configuración de Supervisor.

    Args:
        conf_path (str): Ruta al archivo `supervisord.conf`.

    Returns:
        list[str]: Lista con los nombres de los programas.
    """
    conf_text = Path(conf_path).read_text()
    return re.findall(r"\[program:([^\]]+)\]", conf_text)


def get_log_paths_from_conf(conf_path):
    """
    Obtiene las rutas de los logs (stdout y stderr) de cada servicio definido en Supervisor.

    Args:
        conf_path (str): Ruta al archivo `supervisord.conf`.

    Returns:
        dict: Diccionario con la forma:
              {
                  "service_name": {
                      "stdout": "/ruta/al/stdout.log",
                      "stderr": "/ruta/al/stderr.log"
                  }
              }
    """
    conf_text = Path(conf_path).read_text()
    service_logs = {}
    current_service = None

    for line in conf_text.splitlines():
        line = line.strip()
        if line.startswith("[program:"):
            current_service = re.match(r"\[program:([^\]]+)\]", line).group(1)
            service_logs[current_service] = {"stdout": None, "stderr": None}
        elif current_service:
            if line.startswith("stdout_logfile"):
                service_logs[current_service]["stdout"] = line.split("=", 1)[1].strip()
            elif line.startswith("stderr_logfile"):
                service_logs[current_service]["stderr"] = line.split("=", 1)[1].strip()

    return service_logs


def check_services(services):
    """
    Verifica el estado de cada servicio y registra la última fecha de modificación de sus logs.

    Args:
        services (list[str]): Lista de nombres de servicios.

    Returns:
        list[dict]: Lista con información de cada servicio:
                    {
                        "service": nombre,
                        "status": "On"|"Off"|"Error",
                        "stdout_last_modified": fecha o None,
                        "stderr_last_modified": fecha o None
                    }
    """
    servicio_list = []
    log_paths = get_log_paths_from_conf(SUPERVISOR_CONF_PATH)

    for service in services:
        try:
            # Consultar estado del servicio
            result = subprocess.run(
                ["supervisorctl", "status", service],
                capture_output=True, text=True
            )
            output = result.stdout.strip()
            status = "On" if "RUNNING" in output else "Off"

            # Obtener rutas de logs
            stdout_path = log_paths.get(service, {}).get("stdout")
            stderr_path = log_paths.get(service, {}).get("stderr")

            # Fechas de última modificación
            stdout_mtime = time.ctime(os.path.getmtime(stdout_path)) if stdout_path and os.path.exists(stdout_path) else None
            stderr_mtime = time.ctime(os.path.getmtime(stderr_path)) if stderr_path and os.path.exists(stderr_path) else None

            servicio_list.append({
                "service": service,
                "status": status,
                "stdout_last_modified": stdout_mtime,
                "stderr_last_modified": stderr_mtime
            })
        except Exception:
            # Si hay error consultando el servicio, registrar estado como "Error"
            servicio_list.append({
                "service": service,
                "status": "Error",
                "stdout_last_modified": None,
                "stderr_last_modified": None
            })

    return servicio_list


def send_status_to_kafka(servicio_list, kafka_notifier):
    """
    Envía la información de estado de los servicios a un tópico de Kafka.

    Args:
        servicio_list (list[dict]): Lista con información de servicios.
        kafka_notifier (KafkaNotifier): Objeto para enviar mensajes a Kafka.
    """
    mensaje = {
        "notification_type": "service_status",
        "docker_id": DOCKER_ID_OS,
        "servicioList": servicio_list,
        "timestamp": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())
    }
    kafka_notifier.send_message(KAFKA_TOPIC, mensaje)


def clean_large_logs():
    """
    Revisa todos los logs de servicios y si superan `MAX_LOG_SIZE_MB`,
    conserva solo los últimos `KEEP_LAST_KB` KB para reducir su tamaño.
    """
    log_paths = get_log_paths_from_conf(SUPERVISOR_CONF_PATH)
    keep_bytes = KEEP_LAST_KB * 1024

    for service, paths in log_paths.items():
        for log_type, path in paths.items():
            if path and os.path.exists(path):
                size_mb = os.path.getsize(path) / (1024 * 1024)
                if size_mb > MAX_LOG_SIZE_MB:
                    print(f"[INFO] Limpiando log grande: {path} ({size_mb:.2f} MB)")

                    try:
                        with open(path, "rb") as f:
                            # Solo leer los últimos N KB si el archivo es mayor
                            if os.path.getsize(path) > keep_bytes:
                                f.seek(-keep_bytes, os.SEEK_END)
                            data = f.read()
                        
                        with open(path, "wb") as f:
                            f.write(data)

                        print(f"[INFO] Conservados los últimos {KEEP_LAST_KB} KB del log {path}")
                    except Exception as e:
                        print(f"[ERROR] No se pudo limpiar el log {path}: {e}")


if __name__ == "__main__":
    # Extraer lista de servicios configurados en Supervisor
    services = extract_programs_from_conf(SUPERVISOR_CONF_PATH)

    # Inicializar conexión con Kafka
    kafka_notifier = KafkaNotifier()

    # Bucle principal de monitoreo
    while True:
        # Revisar estado de servicios
        servicio_list = check_services(services)

        # Enviar estado a Kafka
        send_status_to_kafka(servicio_list, kafka_notifier)

        # Limpiar logs grandes
        clean_large_logs()

        # Esperar antes de siguiente ciclo
        time.sleep(CHECK_INTERVAL)
