# Notebooks

Antes de crear automatizaciones en Dagster, se recomienda utilizar Notebooks para analizar los datos y hacer la parte del pipeline más compleja (usualmente la descarga).

- Los Notebooks son independientes del Dagster.

- Se recomienda clonar el repositorio y hacer el análisis de datos en local.

- Posteriormente, gran parte del código se puede reaprovechar en Dagster.

## Organización

Se organizan en carpetas por áreas de trabajo, subcarpetas por fuente y archivos por datasets fuente.

- Se separan las diferentes áreas debido a que suelen estar aisladas (por ejemplo datos de violencia de género vs datos de tercera edad).

- Se separan las diferentes fuentes debido a que cada una suele tener su propia forma de operar (su propia descarga, sus propias desagregaciones...)

- Se separan los diferentes datasets fuente para que sea más fácil localizar cada dataset en los Notebooks (usualmente, un dataset = un notebook)

(En la primera versión, solamente está DxVxM, pero se organiza así des del inicio para poder separar las diferentes áreas de trabajo en un futuro).

A pesar de las separaciones, se pueden guardar datos en CSV desde un Notebook y cargarlos en cualquier otro Notebook.

## Áreas de trabajo

Para cada área de trabajao se recomienda tener una documentación.

**Áreas de trabajo:**

- [DxVxM / DxVxD](./dxvxm/README.md)