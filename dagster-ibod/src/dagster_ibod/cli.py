"""Comando «ibod», para usar el programa en local. Se ejecuta en la carpeta dagster-ibod:

    uv run ibod                                 Abre Dagster y Jupyter Lab
    uv run ibod exportar                        Guarda los datos y el historial en un .zip
    uv run ibod importar ARCHIVO.zip            Sustituye los datos y el historial por los del .zip
    uv run ibod limpiar ARCHIVO.zip             Crea otro .zip solo con las últimas versiones
"""

import argparse
import io
import os
import pickle
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import tomllib
import zipfile
import zlib

from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath


# Constantes ___________________________________________________________________________________________________

RAIZ = Path(__file__).resolve().parents[2]
DATA = RAIZ / "data"
HISTORIAL = RAIZ / ".dagster"
COPIAS = RAIZ / "copias"
IMPORTANDO = RAIZ / "_importando"
"""Carpeta temporal de importar. Si existe al empezar, es que una importación se cortó."""
MARCA_COPIA = "copia.txt"
"""Archivo de IMPORTANDO con el nombre de la copia de lo que había. Sirve para deshacer una importación cortada."""

PARAMETROS = RAIZ / "config" / "parametros_ejecucion.toml"
DEFS = Path(__file__).resolve().parent / "defs"

CONFIGURACION_DAGSTER = """\
telemetry:
  enabled: false
run_queue:
  max_concurrent_runs: 2
"""

SEGUNDOS_SENYAL = 45
"""Tiempo sin señal a partir del cual Dagster se considera cerrado. Da una cada 30 segundos."""

RUTA_MAXIMA_WINDOWS = 259

PATRON_RESULTADO = re.compile(r"^data/[^/]+/output/(?P<carpeta>[^/]+)/(?P=carpeta)-\d{8}_\d{6}\.tsv$")


class IbodError(Exception):
    """Error previsible. Se muestra solo el mensaje, sin el detalle técnico."""


# Parámetros de la actualización _______________________________________________________________________________

def _leer_parametros() -> dict:
    """Parámetros generales de config/parametros_ejecucion.toml."""
    try:
        with PARAMETROS.open("rb") as f:
            parametros = tomllib.load(f)["defaults"]
        return {clave: str(parametros[clave]) for clave in ("carpeta_input", "inicio", "fin")}
    except KeyError as error:
        raise IbodError(f"Falta el parámetro {error} en {PARAMETROS}") from error
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise IbodError(f"No se puede leer {PARAMETROS}: {error}") from error


def _carpetas_input(carpeta_input: str) -> list[Path]:
    """La carpeta de entrada elegida, en cada ámbito de trabajo (dxvxm...)."""
    return [DATA / defs.parent.name / "input" / carpeta_input for defs in sorted(DEFS.glob("*/defs.yaml"))]


def _mostrar_parametros(parametros: dict) -> None:
    """Muestra los parámetros elegidos, crea la carpeta de entrada si falta y avisa si está vacía."""
    print("Parámetros de la actualización (config/parametros_ejecucion.toml):")
    print(f"  Desde {parametros['inicio']} hasta {parametros['fin']}")

    for carpeta in _carpetas_input(parametros["carpeta_input"]):
        carpeta.mkdir(parents=True, exist_ok=True)
        n_archivos = sum(p.is_file() for p in carpeta.rglob("*"))
        print(f"  Carpeta de entrada: {carpeta} ({n_archivos} archivos)")
        if n_archivos == 0:
            print("  AVISO: está vacía. Copia ahí los datasets de descarga manual antes de actualizar.")


# Dagster abierto o cerrado ____________________________________________________________________________________

def _ultima_senyal() -> datetime | None:
    """Última señal de actividad que Dagster ha guardado en el historial."""
    base = HISTORIAL / "history" / "runs.db"
    if not base.exists():
        return None

    with closing(sqlite3.connect(base)) as conexion:
        try:
            valor = conexion.execute("SELECT MAX(timestamp) FROM daemon_heartbeats").fetchone()[0]
        except sqlite3.DatabaseError: # La tabla aún no existe, o el historial está dañado
            return None

    return datetime.fromisoformat(valor).replace(tzinfo=timezone.utc) if valor else None


def _exigir_dagster_cerrado() -> None:
    """Da un error si Dagster está abierto, también con «dg dev». El historial se copiaría a medias."""
    inicial = _ultima_senyal()
    if inicial is None:
        return

    segundos = (datetime.now(timezone.utc) - inicial).total_seconds()
    espera = SEGUNDOS_SENYAL - max(segundos, 0)
    if espera <= 0:
        return

    print(f"Comprobando que Dagster está cerrado. Puede tardar hasta {SEGUNDOS_SENYAL} segundos...")
    limite = time.monotonic() + espera
    while time.monotonic() < limite:
        time.sleep(1)
        if _ultima_senyal() != inicial:
            raise IbodError(
                "Dagster está abierto. Ciérralo con Ctrl+C en su terminal y vuelve a intentarlo. "
                "Si ya no tienes esa terminal, reinicia el ordenador."
            )


# Abrir ________________________________________________________________________________________________________

def _puerto_abierto(puerto: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", puerto)) == 0


def _cerrar(procesos: dict[str, subprocess.Popen]) -> None:
    """Cierra los programas y todo lo que hayan abierto ellos."""
    for proceso in procesos.values():
        if proceso.poll() is None:
            if os.name == "nt":
                subprocess.run(["taskkill", "/T", "/F", "/PID", str(proceso.pid)], capture_output=True)
            else:
                proceso.send_signal(signal.SIGINT)

    for proceso in procesos.values():
        try:
            proceso.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proceso.kill()


def abrir(puerto_dagster: int, puerto_jupyter: int) -> None:
    """Abre Dagster y Jupyter Lab, y los cierra los dos con Ctrl+C."""
    for nombre, puerto in (("dagster", puerto_dagster), ("jupyter", puerto_jupyter)):
        if _puerto_abierto(puerto):
            raise IbodError(
                f"El puerto {puerto} está ocupado. Puede que el programa ya esté abierto en otra terminal. "
                f"Si no lo está, elige otro puerto, por ejemplo: uv run ibod --puerto-{nombre} {puerto + 1}"
            )

    DATA.mkdir(exist_ok=True)
    HISTORIAL.mkdir(exist_ok=True)
    configuracion = HISTORIAL / "dagster.yaml"
    if not configuracion.exists():
        configuracion.write_text(CONFIGURACION_DAGSTER, encoding="utf-8")
    _mostrar_parametros(_leer_parametros())

    token = secrets.token_hex(16)
    entorno = {**os.environ, "DAGSTER_HOME": str(HISTORIAL), "JUPYTER_TOKEN": token}
    comandos = {
        "Dagster": ["dg", "dev", "--host", "127.0.0.1", "--port", str(puerto_dagster)],
        "Jupyter Lab": [
            "jupyter", "lab", "-y", "--no-browser", "--log-level=ERROR",
            "--ServerApp.ip=127.0.0.1", f"--ServerApp.port={puerto_jupyter}", "--ServerApp.port_retries=0",
            f"--ServerApp.root_dir={RAIZ.parent}", # Raíz del repositorio, para ver también notebooks/
        ],
    }

    print("\nAbriendo Dagster y Jupyter Lab...\n")
    procesos: dict[str, subprocess.Popen] = {}
    avisado = False
    try:
        for nombre, comando in comandos.items():
            programa = shutil.which(comando[0])
            if programa is None:
                raise IbodError(f"No se encuentra {nombre}. Ejecuta antes «uv sync».")
            procesos[nombre] = subprocess.Popen([programa, *comando[1:]], cwd=RAIZ, env=entorno)

        while True:
            for nombre, proceso in procesos.items():
                if proceso.poll() is not None:
                    raise IbodError(f"{nombre} se ha cerrado. El motivo suele estar en los mensajes de arriba.")
            if not avisado and _puerto_abierto(puerto_dagster) and _puerto_abierto(puerto_jupyter):
                print(
                    f"\n  Dagster:      http://localhost:{puerto_dagster}"
                    f"\n  Jupyter Lab:  http://localhost:{puerto_jupyter}/lab?token={token}"
                    "\n\n  Para cerrarlos, pulsa Ctrl+C en esta terminal.\n",
                    flush=True,
                )
                avisado = True
            time.sleep(0.5)
    except KeyboardInterrupt:
        signal.signal(signal.SIGINT, signal.SIG_IGN) # Que otro Ctrl+C no corte el cierre
        print("\nCerrando Dagster y Jupyter Lab...")
        # Ctrl+C también les llega a ellos: se les deja terminar antes de insistir
        limite = time.monotonic() + 15
        while time.monotonic() < limite and any(p.poll() is None for p in procesos.values()):
            time.sleep(0.2)
    finally:
        _cerrar(procesos)


# Exportar _____________________________________________________________________________________________________

def _fecha() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def _mb(n_bytes: int) -> str:
    return f"{n_bytes / 1e6:.0f} MB" if n_bytes >= 1e6 else f"{n_bytes / 1e3:.0f} KB"


def exportar() -> Path:
    """Guarda data/ y .dagster/ en un .zip. No cambia nada de esas carpetas."""
    if not DATA.exists():
        raise IbodError(f"No hay datos que exportar: no existe la carpeta {DATA}")
    _exigir_dagster_cerrado()

    archivos = [p for carpeta in (DATA, HISTORIAL) for p in sorted(carpeta.rglob("*")) if p.is_file()]
    destino = RAIZ / f"ibod_dagster_{_fecha()}.zip"
    temporal = destino.with_suffix(".zip.incompleto")

    print(f"Exportando {len(archivos)} archivos. Puede tardar unos minutos...")
    try:
        with zipfile.ZipFile(temporal, "w", zipfile.ZIP_DEFLATED, strict_timestamps=False) as z:
            for archivo in archivos:
                z.write(archivo, archivo.relative_to(RAIZ).as_posix())
        temporal.rename(destino)
    finally:
        temporal.unlink(missing_ok=True)

    tamanyo = destino.stat().st_size
    print(f"Creado {destino} ({_mb(tamanyo)})")
    if tamanyo > 1e9:
        print(f"Ocupa más de 1 GB. Para reducirlo: uv run ibod limpiar {destino.name}")
    return destino


# Importar _____________________________________________________________________________________________________

def _abrir_zip(ruta: Path) -> zipfile.ZipFile:
    """Abre un .zip y comprueba que lo ha creado «exportar» o «limpiar»."""
    if not ruta.is_file():
        raise IbodError(f"No existe el archivo {ruta}")
    try:
        z = zipfile.ZipFile(ruta)
    except zipfile.BadZipFile as error:
        raise IbodError(f"{ruta.name} está dañado o incompleto. Vuelve a descargarlo.") from error

    partes = [PurePosixPath(nombre).parts for nombre in z.namelist()]
    if (
        not any(p[:1] == ("data",) for p in partes)
        or any(p[:1] not in (("data",), (".dagster",)) for p in partes) # Incluye las rutas absolutas
        or any(".." in p or "\\" in nombre or ":" in nombre for p, nombre in zip(partes, z.namelist()))
    ):
        z.close()
        raise IbodError(f"{ruta.name} no se ha creado con «uv run ibod exportar». No se ha importado nada.")
    return z


def _mover(origen: Path, destino: Path) -> None:
    """Mueve una carpeta. En Windows puede estar bloqueada un momento, por ejemplo por el antivirus."""
    for intento in range(6):
        try:
            origen.rename(destino)
            return
        except PermissionError:
            if intento == 5:
                raise
            time.sleep(0.5)


def _deshacer_importacion() -> None:
    """Deja data/ y .dagster/ como estaban antes de una importación que no terminó."""
    marca = IMPORTANDO / MARCA_COPIA
    if marca.exists():
        copia = COPIAS / marca.read_text(encoding="utf-8")
        for carpeta in (DATA, HISTORIAL):
            if (copia / carpeta.name).exists():
                if carpeta.exists():
                    _mover(carpeta, IMPORTANDO / f"{carpeta.name}_descartada")
                _mover(copia / carpeta.name, carpeta)
        if copia.exists() and not any(copia.iterdir()):
            copia.rmdir()
    shutil.rmtree(IMPORTANDO, ignore_errors=True)


def _conservar_input(copia: Path, carpeta_input: str) -> None:
    """Mantiene los archivos que ya estaban en la carpeta de entrada elegida y no venían en el .zip."""
    n_conservados, distintos = 0, []

    for carpeta in _carpetas_input(carpeta_input):
        anterior = copia / carpeta.relative_to(RAIZ)
        for origen in sorted(p for p in anterior.rglob("*") if p.is_file()):
            destino = carpeta / origen.relative_to(anterior)
            if not destino.exists():
                destino.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(origen, destino)
                n_conservados += 1
            elif destino.read_bytes() != origen.read_bytes():
                distintos.append(origen)

    if n_conservados:
        print(f"Se han mantenido {n_conservados} archivos de entrada que ya tenías y no estaban en el .zip.")
    if distintos:
        print("AVISO: estos archivos de entrada no coinciden con los del .zip. Se usan los del .zip; los tuyos son:")
        for archivo in distintos:
            print(f"  {archivo}")


def importar(ruta_zip: Path) -> None:
    """Sustituye data/ y .dagster/ por los del .zip. Lo que había se guarda en copias/."""
    parametros = _leer_parametros()

    with _abrir_zip(ruta_zip) as z:
        ruta_mas_larga = max((str(IMPORTANDO / nombre) for nombre in z.namelist()), key=len)
        if os.name == "nt" and len(ruta_mas_larga) > RUTA_MAXIMA_WINDOWS:
            raise IbodError(
                f"Hay rutas demasiado largas para Windows ({len(ruta_mas_larga)} caracteres). "
                "Mueve el proyecto a una carpeta más corta, como C:\\ibod. No se ha importado nada."
            )
        necesario = sum(info.file_size for info in z.infolist())
        libre = shutil.disk_usage(RAIZ).free
        if libre < necesario:
            raise IbodError(f"No hay espacio en el disco: hacen falta {_mb(necesario)} y quedan {_mb(libre)}.")

        _exigir_dagster_cerrado()

        print(f"Importando {ruta_zip.name}. Puede tardar unos minutos...")
        try:
            z.extractall(IMPORTANDO) # Aparte: si falla, no se ha tocado nada
        except (OSError, zipfile.BadZipFile, zlib.error) as error:
            shutil.rmtree(IMPORTANDO, ignore_errors=True)
            raise IbodError(f"No se ha podido descomprimir y no se ha importado nada. Vuelve a descargarlo. ({error})") from error

    copia = COPIAS / _fecha()
    copia.mkdir(parents=True)
    (IMPORTANDO / MARCA_COPIA).write_text(copia.name, encoding="utf-8")
    try:
        for carpeta in (DATA, HISTORIAL):
            if carpeta.exists():
                _mover(carpeta, copia / carpeta.name)
            if (IMPORTANDO / carpeta.name).exists():
                _mover(IMPORTANDO / carpeta.name, carpeta)
        _conservar_input(copia, parametros["carpeta_input"])
    except OSError as error:
        _deshacer_importacion()
        raise IbodError(
            f"No se ha podido importar y se ha dejado todo como estaba: {error}. "
            "Cierra los programas que tengan abiertos archivos de data."
        ) from error
    shutil.rmtree(IMPORTANDO, ignore_errors=True)

    print("Importación terminada.")
    if any(copia.iterdir()):
        print(f"Lo que tenías antes está en {copia}. Puedes borrarlo cuando ya no lo necesites.")
    else:
        copia.rmdir()
    print()
    _mostrar_parametros(parametros)


# Limpiar ______________________________________________________________________________________________________

class _LectorTexto(pickle.Unpickler):
    """Lee los resultados que guarda Dagster. Solo admite texto: así no se ejecuta código del .zip."""

    def find_class(self, module, name):
        raise pickle.UnpicklingError(f"No se esperaba {module}.{name}")


def _resultados_vigentes(z: zipfile.ZipFile) -> set[str]:
    """Archivos a los que apunta el último resultado guardado de cada asset."""
    vigentes = set()
    for nombre in z.namelist():
        if re.fullmatch(r"\.dagster/storage/[^/]+", nombre):
            try:
                vigentes.add(f"data/{_LectorTexto(io.BytesIO(z.read(nombre))).load()}")
            except (pickle.UnpicklingError, EOFError, ValueError, LookupError): # No es una ruta
                pass
    return vigentes


def limpiar(ruta_zip: Path, n_versiones: int) -> Path:
    """Crea otro .zip con las últimas n versiones de cada dataset. El original no cambia."""
    destino = ruta_zip.with_name(f"{ruta_zip.stem}_limpio.zip")
    if destino.exists():
        raise IbodError(f"Ya existe {destino}. Bórralo o cámbiale el nombre.")
    temporal = destino.with_suffix(".zip.incompleto")

    with _abrir_zip(ruta_zip) as z:
        versiones: dict[str, list[str]] = {}
        for nombre in z.namelist():
            if PATRON_RESULTADO.match(nombre):
                versiones.setdefault(nombre.rsplit("/", 1)[0], []).append(nombre)

        # El nombre termina con la fecha y la hora, así que el orden alfabético es el cronológico
        antiguas = {n for nombres in versiones.values() for n in sorted(nombres, reverse=True)[n_versiones:]}
        antiguas -= _resultados_vigentes(z)

        print(f"Limpiando {ruta_zip.name}. Puede tardar unos minutos...")
        try:
            with zipfile.ZipFile(temporal, "w", zipfile.ZIP_DEFLATED) as nuevo:
                for info in z.infolist():
                    if info.filename not in antiguas and not info.is_dir():
                        with z.open(info) as origen, nuevo.open(info, "w") as copia:
                            shutil.copyfileobj(origen, copia, 1 << 20)
            temporal.rename(destino)
        except (zipfile.BadZipFile, zlib.error) as error:
            raise IbodError(f"{ruta_zip.name} está dañado: {error}") from error
        finally:
            temporal.unlink(missing_ok=True)

    print(f"Se han quitado {len(antiguas)} versiones antiguas.")
    print(f"  Original: {ruta_zip} ({_mb(ruta_zip.stat().st_size)})")
    print(f"  Limpio:   {destino} ({_mb(destino.stat().st_size)})")
    return destino


# Comando ______________________________________________________________________________________________________

def _uno_o_mas(valor: str) -> int:
    if not valor.isdecimal() or int(valor) < 1:
        raise argparse.ArgumentTypeError("tiene que ser un número entero, 1 o más")
    return int(valor)


def main() -> None:
    for salida in (sys.stdout, sys.stderr):
        salida.reconfigure(errors="replace") # Consolas de Windows que no admiten todos los caracteres

    parser = argparse.ArgumentParser(prog="ibod", description="Sin ninguna orden, abre Dagster y Jupyter Lab.")
    parser.add_argument("--puerto-dagster", type=_uno_o_mas, default=3000, metavar="N")
    parser.add_argument("--puerto-jupyter", type=_uno_o_mas, default=8888, metavar="N")
    ordenes = parser.add_subparsers(dest="orden", metavar="ORDEN")
    ordenes.add_parser("exportar", help="guarda los datos y el historial en un .zip")
    p_importar = ordenes.add_parser("importar", help="sustituye los datos y el historial por los de un .zip")
    p_importar.add_argument("zip", type=Path)
    p_limpiar = ordenes.add_parser("limpiar", help="crea otro .zip solo con las últimas versiones de cada dataset")
    p_limpiar.add_argument("zip", type=Path)
    p_limpiar.add_argument("--versiones", type=_uno_o_mas, default=2, metavar="N", help="cuántas dejar (2 si no se indica)")
    args = parser.parse_args()

    try:
        if IMPORTANDO.exists() and args.orden != "limpiar":
            print("La última importación se cortó. Se recupera lo que había antes.")
            _deshacer_importacion()

        if args.orden == "exportar":
            exportar()
        elif args.orden == "importar":
            importar(args.zip)
        elif args.orden == "limpiar":
            limpiar(args.zip, args.versiones)
        else:
            abrir(args.puerto_dagster, args.puerto_jupyter)
    except IbodError as error:
        sys.exit(f"Error: {error}")
    except KeyboardInterrupt:
        sys.exit("Cancelado.")


if __name__ == "__main__":
    main()
