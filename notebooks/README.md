# Notebooks

Antes de crear automatizaciones en Dagster, se recomienda utilizar Notebooks para analizar los datos y hacer la parte del pipeline más compleja (usualmente la descarga).

- Los Notebooks son independientes del Dagster.

- Se recomienda clonar el repositorio y hacer el análisis de datos en local.

- Posteriormente, gran parte del código se puede reaprovechar en Dagster.

## Instalación

Los notebooks solo se usan en local y tienen su propio entorno virtual, separado del de Dagster. Hace falta Python 3.12.

Antes hay que clonar o, en su defecto, descargar el repositorio, como indica el [README principal](../README.md#puesta-en-marcha).

En la carpeta `notebooks`:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Podemos usar el IDE que queramos o ejecutar `jupyter lab` y acceder a `localhost:8888`.

- Nota: es posible que el puerto sea distinto si `8888` está ocupado.

También se pueden abrir desde el Jupyter Lab de `uv run ibod` (ver [dagster-ibod](../dagster-ibod/README.md#instalación-y-ejecución)). Para ello, con el entorno anterior activado, usar una sola vez:

```bash
python -m ipykernel install --user --name ibod-notebooks --display-name "Notebooks IBOD"
```

Después, elegir el kernel «Notebooks IBOD» al abrir cada notebook.

El notebook `n0-cgpj-bbdd.ipynb`, en unas secciones de pruebas con modelos de IA, usa además `torch` y `transformers`. Ocupan varios GB, así que están comentados en [requirements.txt](./requirements.txt). Solo se recomienda instalar estas dependencias si se pretende hacer pruebas con modelos de machine learning.

## Organización

Se organizan en carpetas por áreas de trabajo, subcarpetas por fuente y archivos por datasets fuente.

- Se separan las diferentes áreas debido a que suelen estar aisladas (por ejemplo datos de violencia de género vs datos de tercera edad).

- Se separan las diferentes fuentes debido a que cada una suele tener su propia forma de operar (su propia descarga, sus propias desagregaciones...)

- Se separan los diferentes datasets fuente para que sea más fácil localizar cada dataset en los Notebooks (usualmente, un dataset = un notebook)

(En la primera versión, solamente está DxVxM, pero se organiza así desde el inicio para poder separar las diferentes áreas de trabajo en un futuro).

A pesar de las separaciones, se pueden guardar datos en CSV desde un Notebook y cargarlos en cualquier otro Notebook.

## Áreas de trabajo

Para cada área de trabajo se recomienda tener una documentación.

**Áreas de trabajo:**

- [DxVxM / DxVxD](./dxvxm/README.md)