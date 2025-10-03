#!/bin/bash

SUPERVISORD_CONF=/app/supervisord.conf
TEMPLATE_STATIC=/app/supervisord.conf.template_static

# Limpiar archivo final y generar encabezado
cat <<EOF > $SUPERVISORD_CONF
[supervisord]
nodaemon=true

[unix_http_server]
file=/tmp/supervisor.sock

[supervisorctl]
serverurl=unix:///tmp/supervisor.sock

[rpcinterface:supervisor]
supervisor.rpcinterface_factory = supervisor.rpcinterface:make_main_rpcinterface

EOF


program_name="coinfeed_${BROKER_NAME}_syncdata"

echo "[program:$program_name]" >> $SUPERVISORD_CONF
echo "command=python3 -u /app/${BROKER_SCRIPT}.py" >> $SUPERVISORD_CONF
echo "autostart=true" >> $SUPERVISORD_CONF
echo "autorestart=true" >> $SUPERVISORD_CONF
echo "user=root" >> $SUPERVISORD_CONF
echo "stderr_logfile=/var/log/$program_name.err.log" >> $SUPERVISORD_CONF
echo "stdout_logfile=/var/log/$program_name.out.log" >> $SUPERVISORD_CONF

# Desactivamos el log rotation automática de supervisord , para que no genere .log.1, log.2 , log.3 etc.
echo "stderr_logfile_maxbytes=0" >> $SUPERVISORD_CONF
echo "stderr_logfile_backups=0" >> $SUPERVISORD_CONF
echo "stdout_logfile_maxbytes=0" >> $SUPERVISORD_CONF
echo "stdout_logfile_backups=0" >> $SUPERVISORD_CONF

echo "" >> $SUPERVISORD_CONF

# Agregar los servicios comunes
envsubst < $TEMPLATE_STATIC >> $SUPERVISORD_CONF

# Ejecutar supervisord
exec /usr/bin/supervisord -c $SUPERVISORD_CONF
