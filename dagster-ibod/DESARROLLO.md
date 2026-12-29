# Información para desarrolladores

## Enlaces de interés

- Para saber más sobre Dagster:
    - [Dagster Documentation](https://docs.dagster.io/)
    - [Dagster University](https://courses.dagster.io/)
    - [Dagster Slack Community](https://dagster.io/slack)

- Para saber más sobre Jupyter:
    - [jupyter.org](https://jupyter.org/)
    - [Jupyter Notebook Documentation](https://jupyter-notebook.readthedocs.io/en/stable/)


## Ingeniería de datos

### Schema matching

TODO: explicar schema matching


## Consumo de recursos

Dagster puede llegar a ocupar bastante memoria RAM, así como uso de CPU y espacio en disco.

TODO: EXPLICAR CALCULOS HECHOS PARA EL ESPACIO EN DISCO (INTRODUCIR DATASETS MAS GRANDES), PONER IMAGENES CONSUMO CPU, EXPLICAR RAM LLEGA A 4 GB CON DATASETS MAS GRANDES

Es relevante saber que se puede limitar el consumo de RAM y CPU que usa Dagster, y hay varias formas de hacerlo.

### 1. Número máximo de runs concurrentes

Por defecto, si el usuario ejecuta una run antes de que acabe la anterior, Dagster no la pone en cola, sino que la ejecuta (Dagster ejecuta hasta 10 runs a la vez y pone en cola las siguientes).

Podemos limitar el número de runs concurrentes usando este parámetro:
```
run_queue:
  max_concurrent_runs: 1
```

Según cómo instalemos Dagster, esto se ajusta en un sitio u otro.

**Para la instalación local mediante comando `ibod`**

- Hay que ajustar el número de runs concurrentes máximas en `.dagster/dagster.yaml`.

- Este archivo se importa en el `.zip` compartido.
    - Si `.dagster` no existe, al usar `uv run ibod` se creará, y usará el valor establecido en [src/dagster_ibod/cli.py](./src/dagster_ibod/cli.py).

- En la versión inicial del proyecto, se establece en 2.

**Para la instalación local mediante `uv run dg dev`**

- Hay que ajustar el número de runs concurrentes máximas en `.dagster/dagster.yaml`, dentro de la carpeta que indica `DAGSTER_HOME`. Si el archivo no existe, se debe crear con el contenido anterior.

- Si no se indica ningún valor, usará las 10 runs concurrentes por defecto.

- El cambio se aplica al reiniciar Dagster.

**Para la instalación mediante Docker**

- Hay que ajustar el número de runs concurrentes máximas en [deploy/dagster.yaml](./deploy/dagster.yaml).

- En la versión inicial del proyecto, se establece en 1.


### 2. Paralelismo a nivel de assets

En una misma run, los assets se pueden ejecutar de forma paralela. Podemos serializar las materializaciones.

Para ello, podemos usar un `executor` del Dagster.

En la versión inicial del código, se define un ejecutor por defecto serial, en [src/dagster_ibod/config.py](./src/dagster_ibod/config.py):
```
DEFAULT_EXECUTOR = dg.in_process_executor # Ejecución serial, sin paralelismo de assets, para ahorrar recursos.
```

Luego, el ejecutor se utiliza en [src/dagster_ibod/definitions.py](./src/dagster_ibod/definitions.py).

```
executor=DEFAULT_EXECUTOR
```

Este ejecutor se usa siempre, tanto si se ejecuta Dagster con `uv run ibod`, `uv run dg dev` o Docker.

- Nota: a pesar de estar dentro del `dg.Definitions` correspondiente a los jobs, se aplica a cualquier materialización.

- Importante: si no se le pone un límite, lanza tantos assets como núcleos tenga el procesador. Esto puede consumir la RAM y crashear. El límite debe ser bajo.

En la versión inicial del proyecto, los assets se ejecutan de forma serializada, 1 a 1.
- Para instalaciones locales, valdría la pena probar si paralelizar (con un límite bajo) acelera la ejecución y vale la pena.
