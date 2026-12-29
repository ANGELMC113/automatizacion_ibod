#!/usr/bin/env bash
# Crea y cambia la cuenta compartida «ibod». Todo se guarda en deploy/secrets, que no se sube a git

set -euo pipefail
umask 077
cd "$(dirname "${BASH_SOURCE[0]}")/.."

SECRETOS=deploy/secrets

ayuda() {
    cat <<'AYUDA'
Uso: ./deploy/cuenta.sh ORDEN

  crear        Crea la cuenta «ibod»: secretos, contraseña y código 2FA
  contrasena   Cambia la contraseña
  2fa          Crea un código QR nuevo. El anterior deja de servir
  certificado  Crea el certificado de prueba para https://ibod.localhost (solo en local)
AYUDA
}

error() { echo "Error: $*" >&2; exit 1; }

compose() { docker compose -f compose.yaml "$@"; }

# Un secreto que ya existe no se cambia nunca: storage_key cifra la base de datos de Authelia
crear_secreto() {
    [ -s "$SECRETOS/$1" ] || openssl rand -hex 32 | tr -d '\n' > "$SECRETOS/$1"
}

pedir_contrasena() {
    CLAVE='' ; local repetida=''
    read -rsp 'Contraseña nueva (mínimo 12 caracteres): ' CLAVE || true; echo >&2
    [ "${#CLAVE}" -ge 12 ] || error 'la contraseña debe tener 12 caracteres o más.'
    read -rsp 'Repite la contraseña: ' repetida || true; echo >&2
    [ "$CLAVE" = "$repetida" ] || error 'las contraseñas no coinciden.'
}

# La contraseña se pasa por la entrada estándar para que no aparezca en la lista de procesos
guardar_contrasena() {
    local hash
    hash=$(printf '%s' "$CLAVE" | compose run --rm -T --no-deps dagster-webserver python -c '
import sys
from argon2 import PasswordHasher
print(PasswordHasher(time_cost=4, memory_cost=32768, parallelism=1).hash(sys.stdin.buffer.read()))') \
        || error 'no se ha podido cifrar la contraseña. ¿Has usado antes «docker compose build»?'
    [[ "$hash" == '$argon2id$'* ]] || error 'el cifrado de la contraseña no es válido.'
    cat > "$SECRETOS/usuarios.yml.nuevo" <<USUARIOS
users:
  ibod:
    disabled: false
    displayname: 'IBOD'
    password: '$hash'
    email: 'ibod@localhost'
USUARIOS
    mv "$SECRETOS/usuarios.yml.nuevo" "$SECRETOS/usuarios.yml"
}

# La salida normal de Authelia incluye la clave del 2FA, así que no se muestra
crear_2fa() {
    compose run --rm -T --no-deps -v "$PWD/$SECRETOS:/salida" authelia sh -c '
        set -e
        chown -R $PUID:$PGID /config
        como_ibod() { su-exec $PUID:$PGID authelia "$@"; }
        como_ibod storage migrate up --config /etc/authelia/configuration.yml > /dev/null 2>&1 || true
        su-exec $PUID:$PGID rm -f /salida/qr_2fa.png
        como_ibod storage user totp generate ibod --force --issuer "Automatización IBOD" \
            --config /etc/authelia/configuration.yml --path /salida/qr_2fa.png > /dev/null' \
        || error 'no se ha podido crear el código 2FA.'
    cat <<AVISO

Código QR guardado en dagster-ibod/$SECRETOS/qr_2fa.png
  1. Escanéalo con la app de códigos de todos los móviles que lo necesiten.
  2. Guarda una copia en un gestor de contraseñas.
  3. Borra el archivo: quien lo tenga puede generar los códigos.
AVISO
}

# Authelia lee la cuenta al arrancar. Reiniciarla cierra las sesiones abiertas
reiniciar_authelia() {
    if [ -n "$(compose ps -q --status running authelia)" ]; then
        compose restart authelia
    fi
}

exigir_cuenta() {
    [ -s "$SECRETOS/usuarios.yml" ] || error 'la cuenta no existe. Usa «crear».'
}

case "${1:-}" in
    crear)
        [ ! -e "$SECRETOS/usuarios.yml" ] \
            || error 'la cuenta ya existe. Usa «contrasena» para cambiar la contraseña o «2fa» para crear un código QR nuevo.'
        mkdir -p "$SECRETOS"
        pedir_contrasena
        crear_secreto session_secret
        crear_secreto storage_key
        guardar_contrasena
        crear_2fa
        reiniciar_authelia
        ;;
    contrasena)
        exigir_cuenta
        pedir_contrasena
        guardar_contrasena
        reiniciar_authelia
        echo 'Contraseña cambiada.'
        ;;
    2fa)
        exigir_cuenta
        crear_2fa
        reiniciar_authelia
        ;;
    certificado)
        mkdir -p "$SECRETOS"
        openssl req -x509 -newkey rsa:2048 -nodes -days 825 -subj '/CN=ibod.localhost' \
            -addext 'subjectAltName=DNS:ibod.localhost' \
            -keyout "$SECRETOS/local.key" -out "$SECRETOS/local.crt" 2> /dev/null
        echo "Certificado de prueba guardado en dagster-ibod/$SECRETOS"
        ;;
    *)
        ayuda
        ;;
esac
