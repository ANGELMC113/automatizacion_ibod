# Despliegue en el servidor

Documento hecho por Claude Opus 5.6.

Guía para instalar y mantener Dagster y Jupyter Lab en un servidor Linux con Docker. Está pensada para quien administre el servidor: hace falta saber usar la terminal, git y Nginx.

Para probarlo antes en un ordenador, seguir la [opción B del README](./README.md#opción-b-docker).

**Estado (diciembre de 2026):** el despliegue está preparado y probado en local, pero no se ha hecho en el servidor. Lo que falta está en [Pasos pendientes](#pasos-pendientes).

- [Pasos pendientes](#pasos-pendientes)
- [Cómo funciona](#cómo-funciona)
- [Requisitos](#requisitos)
- [Instalación](#instalación)
- [Comprobaciones tras instalar](#comprobaciones-tras-instalar)
- [Actualizar](#actualizar)
- [Volver a una versión anterior](#volver-a-una-versión-anterior)
- [Cambios hechos desde Jupyter Lab](#cambios-hechos-desde-jupyter-lab)
- [Datos y disco](#datos-y-disco)
- [Problemas frecuentes](#problemas-frecuentes)
- [Seguridad](#seguridad)


## Pasos pendientes

Todo se ha probado en un ordenador, con un segundo Nginx haciendo de servidor. No se ha probado con el subdominio, el certificado, el cortafuegos ni los recursos reales.

### 1. Reunir la información del servidor

El servidor previsto es el de IBOD en Hetzner, compartido con sus webs y CKAN.

- [ ] Subdominio que se usará.

- [ ] Quién gestiona el DNS del dominio. Se cree que está en Inmotion Hosting, sin confirmar.

- [ ] Si ya hay un Nginx y si está instalado en el sistema o en un contenedor. La guía supone que está en el sistema. Si está en un contenedor, `127.0.0.1:8080` no le sirve: habrá que conectarlo a la red de Docker del proyecto.

- [ ] Cómo se obtienen y renuevan los certificados de las otras webs, para hacer lo mismo.

- [ ] RAM, swap y disco libres (`free -h` y `df -h`). El límite acordado es de 2 GB de RAM y 5 GB de swap.

- [ ] Si el puerto 8080 está libre (`ss -ltn`).

- [ ] Qué usuario del servidor será dueño de los archivos y quién mantendrá el servicio.

### 2. Preparar el servidor

- [ ] Hacer una copia o *snapshot* del servidor, porque aloja otras webs.

- [ ] Crear el registro DNS del subdominio y obtener su certificado.

- [ ] Instalar Docker con Compose si no está.

- [ ] Subir la rama `deploy-docker` a GitHub y unirla a `main`, si aún no se ha hecho. La guía usa `main`.

### 3. Instalar

- [ ] Seguir la [instalación](#instalación).

- [ ] Copiar los datos de entrada y los históricos definitivos, como se explica en [Datos y disco](#datos-y-disco).

### 4. Comprobar

- [ ] Hacer las [comprobaciones tras instalar](#comprobaciones-tras-instalar). La más importante es que Jupyter Lab no llegue a servicios privados del servidor.

- [ ] Vigilar la memoria con `docker stats` durante una ejecución grande, como la de geometrías municipales del IGN (1,9 GB en las pruebas).

- [ ] Decidir si hace falta limitar el procesador y el disco. Ahora no tienen límite, y una ejecución larga o muchos archivos podrían afectar a las otras webs.

- [ ] Actualizar el SIAD de un año en Docker. Solo se ha medido sin Docker, donde usó 1,3 GB.

- [ ] Reiniciar el servidor y comprobar que los servicios arrancan solos.

- [ ] Etiquetar la versión instalada, como se explica en [Volver a una versión anterior](#volver-a-una-versión-anterior).

### 5. Entregar el servicio

- [ ] Guardar la contraseña y el código 2FA en el gestor de contraseñas del equipo.

- [ ] Explicar a los usuarios cómo entrar y que deben guardar una copia de los históricos fuera del servidor.


## Cómo funciona

```
Navegador → Nginx del servidor (HTTPS) → 127.0.0.1:8080 → Nginx de Docker
                                                           ├── /authelia/  inicio de sesión
                                                           ├── /dagster/   exige sesión
                                                           └── /jupyter/   exige sesión
```

[compose.yaml](./compose.yaml) define seis servicios:

| Servicio | Función | RAM máxima | Swap máxima |
| --- | --- | --- | --- |
| `nginx` | Entrada única | 32 MB | 0 |
| `authelia` | Contraseña y código 2FA | 112 MB | 0 |
| `dagster-webserver` | Interfaz de Dagster | 256 MB | 0 |
| `dagster-daemon` | Cola de ejecuciones | 192 MB | 0 |
| `dagster-code` | Carga y ejecuta los assets | 1.200 MB | 4 GB |
| `jupyter` | Archivos, código y notebooks | 256 MB | 1 GB |

Dónde se guarda cada cosa:

| Qué | Dónde | ¿Está en git? |
| --- | --- | --- |
| Código, parámetros y configuración | `src/`, `config/` y `deploy/` | Sí |
| Datos | `data/` | No |
| Contraseña cifrada y claves | `deploy/secrets/` | No |
| Dirección y puerto | `.env` | No |
| Historial de Dagster | Volumen `ibod_dagster_home` | No |
| Código 2FA | Volumen `ibod_authelia_data` | No |

La imagen contiene Python y las dependencias. `src/`, `config/` y `data/` se conectan desde el servidor al arrancar, así que los cambios en esas carpetas no necesitan reconstruirla.


## Requisitos

- Docker con Compose, y un usuario que pueda usarlo.

- 2 GB de RAM y 5 GB de swap disponibles para el proyecto. Se puede consultar con `free -h`.

- Un subdominio que apunte al servidor, con certificado HTTPS. Authelia no funciona sin HTTPS.

- Un Nginx en el servidor que reciba las visitas de ese subdominio.

- Un puerto interno libre. Por defecto, el 8080.

- Permiso para leer el repositorio de GitHub, y para escribir si se van a subir cambios desde el servidor. Lo más limitado es una [clave de despliegue](https://docs.github.com/en/authentication/connecting-to-github-with-ssh/managing-deploy-keys) solo para este repositorio.


## Instalación

Los comandos se ejecutan con el usuario que será dueño de los archivos, no con root.

1. Clonar el repositorio y entrar en la carpeta:

    ```bash
    git clone https://github.com/ANGELMC113/automatizacion_ibod.git
    cd automatizacion_ibod/dagster-ibod
    mkdir -p data
    ```

2. Crear un archivo `.env` con la dirección y el usuario:

    ```bash
    IBOD_DOMINIO=automatizacion.ejemplo.org
    IBOD_PUERTO=8080
    IBOD_UID=1000
    IBOD_GID=1000
    ```

    - `IBOD_DOMINIO` es el subdominio definitivo, sin `https://`.

    - `IBOD_UID` e `IBOD_GID` son los números que devuelven `id -u` e `id -g`. Si no coinciden, los servicios no podrán escribir en `data`.

3. Construir la imagen y crear la cuenta de acceso:

    ```bash
    docker compose build
    ./deploy/cuenta.sh crear
    ```

    - Escanear `deploy/secrets/qr_2fa.png` con una app de códigos, guardar una copia en un gestor de contraseñas y borrar el archivo.

    - El QR se puede descargar con `scp`. No hace falta `cuenta.sh certificado`, que es solo para pruebas en local.

4. Arrancar los servicios:

    ```bash
    docker compose up -d
    docker compose ps
    ```

    - En el servidor no se usa `compose.local.yaml`.

5. Añadir un sitio al Nginx del servidor. Cambiar el subdominio, el puerto si no es el 8080 y las rutas del certificado:

    ```nginx
    server {
        listen 80;
        server_name automatizacion.ejemplo.org;
        return 301 https://$host$request_uri;
    }

    server {
        listen 443 ssl;
        server_name automatizacion.ejemplo.org;

        ssl_certificate     /ruta/al/certificado.pem;
        ssl_certificate_key /ruta/a/la/clave.pem;

        client_max_body_size 100m;

        location / {
            proxy_pass http://127.0.0.1:8080;
            proxy_http_version 1.1;
            proxy_set_header Host $host;
            proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
            proxy_set_header Upgrade $http_upgrade;
            proxy_set_header Connection $http_connection;
            proxy_read_timeout 1h;
        }
    }
    ```

    - `X-Forwarded-For` es necesario: sin esa cabecera, Authelia vería a todos los visitantes como uno solo y un bloqueo afectaría a todos.

    - Comprobar la configuración con `sudo nginx -t` antes de recargar con `sudo systemctl reload nginx`.

6. Abrir `https://` y el subdominio, y entrar con el usuario `ibod`.


## Comprobaciones tras instalar

- [ ] `docker compose ps` muestra los seis servicios en marcha.

- [ ] En una ventana privada, `/dagster/` y `/jupyter/` piden iniciar sesión.

- [ ] En Dagster se ven los assets, y uno pequeño se materializa.

- [ ] En Jupyter Lab se puede subir un archivo a `data`.

- [ ] Las webs y el CKAN del servidor siguen funcionando.

- [ ] Jupyter no llega a servicios privados del servidor. Con la IP del servidor y el puerto de, por ejemplo, una base de datos, este comando debe dar error:

    ```bash
    docker compose exec jupyter python -c "import socket, sys; socket.create_connection((sys.argv[1], int(sys.argv[2])), 3); print('SE PUEDE ACCEDER')" IP PUERTO
    ```

    Si muestra `SE PUEDE ACCEDER`, hay que cerrar ese acceso en el cortafuegos.


## Actualizar

1. Comprobar en Dagster que no hay ejecuciones en curso. Se interrumpirían.

2. Comprobar con `git status` que no hay cambios sin guardar hechos desde Jupyter Lab. Si los hay, ver [Cambios hechos desde Jupyter Lab](#cambios-hechos-desde-jupyter-lab).

3. Descargar la nueva versión y recrear los servicios:

    ```bash
    git pull
    docker compose up -d --build --force-recreate
    ```

    - Se cierran las sesiones abiertas. La cuenta, el historial y los datos se conservan.

4. Materializar un asset pequeño para comprobar que funciona.


## Volver a una versión anterior

Conviene etiquetar cada versión que funcione, por ejemplo con `git tag v1.0.0` y `git push origin v1.0.0`. Para volver a ella:

```bash
git switch --detach v1.0.0
docker compose up -d --build --force-recreate
```

- Los datos no están en git, así que no cambian.

- Para regresar a la última versión, usar `git switch main` y repetir el segundo comando.

- Si entre las dos versiones cambió la de Dagster, el historial puede no ser compatible. Los datos se conservan aunque haya que empezar un historial nuevo.


## Cambios hechos desde Jupyter Lab

Jupyter Lab modifica directamente los archivos del servidor, pero no usa git. Los cambios solo llegan a GitHub si se suben por SSH, desde la carpeta del repositorio:

```bash
git status
git diff
git add RUTA_DEL_ARCHIVO
git commit -m "Descripción del cambio"
git push
```

- Para subirlos hay que estar en una rama. Tras volver a una versión anterior, usar antes `git switch main`.

- `git restore RUTA_DEL_ARCHIVO` descarta los cambios de un archivo. No se pueden recuperar.


## Datos y disco

- Los históricos se construyen sobre su versión anterior y no se pueden regenerar de cero. No hay copias automáticas: hay que descargarlos y guardarlos fuera del servidor.

- Para usar un histórico ya generado en otro ordenador, copiar su archivo `.tsv` a la misma carpeta dentro de `data/dxvxm/output/` antes de actualizarlo. El asset usará el más reciente según la fecha del nombre. Para archivos grandes, es mejor `scp` que Jupyter Lab.

- La primera descarga completa del SIAD llegó a 4 GB de memoria. Es mejor hacerla en un ordenador y copiar el histórico.

- Cada ejecución crea archivos nuevos y no borra los antiguos. El uso de disco no está limitado: conviene revisarlo con `df -h` y `du -sh data`.

- `docker compose down` conserva todo. `docker compose down -v` borra el historial y el código 2FA.


## Problemas frecuentes

Para ver los registros de un servicio, usar `docker compose logs --tail 100 NOMBRE`.

| Qué pasa | Qué hacer |
| --- | --- |
| Error 502, o error 500 en todas las páginas | Comprobar con `docker compose ps` qué servicio está parado y ver sus registros. Con el error 500, suele ser `authelia` |
| Dagster no muestra ningún asset | Suele ser un error en el código. La interfaz lo indica en «Deployment»; también está en los registros de `dagster-code` |
| Todas las ejecuciones fallan tras editar un archivo | Error de sintaxis. Revisar `git diff` |
| No se puede guardar en `data` | Comprobar que `IBOD_UID` e `IBOD_GID` son los del dueño de la carpeta, y reconstruir con `--build`. Si después Dagster no arranca, ver la nota de abajo |
| El código 2FA no es válido | Esperar al siguiente. Si sigue fallando, comprobar la hora del móvil y la del servidor (`timedatectl`) |
| Contraseña olvidada o código perdido | `./deploy/cuenta.sh contrasena` o `./deploy/cuenta.sh 2fa` |
| Demasiados intentos fallidos | Esperar 15 minutos |
| Una ejecución no avanza tras reiniciar el servidor | Cancelarla desde la interfaz. Si no, se da por fallida a las 3 horas |

Si se cambian `IBOD_UID` o `IBOD_GID` después de haber arrancado, el historial sigue siendo del usuario anterior y Dagster se reinicia sin parar. Para cambiarle el dueño, sustituir `1000:1000` por los números nuevos:

```bash
docker compose run --rm --no-deps --user root --cap-add CHOWN --cap-add DAC_READ_SEARCH dagster-daemon find /opt/dagster_home ! -name dagster.yaml -exec chown 1000:1000 {} +
docker compose up -d --force-recreate
```


## Seguridad

- Quien entra en Jupyter Lab puede ejecutar código. Del servidor solo puede modificar `src`, `config` y `data`: no ve las webs ni otros proyectos, y no puede controlar Docker.

- No ejecutar `uv run dg dev` ni otros comandos con el código de `src` directamente en el servidor. Se ejecutarían fuera de Docker, sin esos límites.

- Los contenedores tienen salida a internet, porque los assets descargan datos.

- Los programas y usuarios del propio servidor pueden llegar a Dagster y Jupyter por la red interna de Docker sin contraseña. Desde fuera no es posible.

- La cuenta es compartida: no se puede saber qué persona hizo cada cambio. Si alguien deja el equipo, hay que cambiar la contraseña y el código 2FA.

- Las claves de CKAN no llegan a los contenedores. Si en el futuro un asset publica en CKAN, habrá que añadirlas a `compose.yaml`, y serán accesibles desde Jupyter Lab.
