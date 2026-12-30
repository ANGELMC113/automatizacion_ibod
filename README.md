# Automatización IBOD

Proyecto de automatización de datasets para la Iniciativa Barcelona Open Data usando Jupyter Notebooks, Dagster y Jupyter Lab.

## Overview

Este proyecto facilita la descarga y transformación de datasets fuente en datasets listos para preparar visualizaciones.

En la versión inicial, los datasets pertenecen al ámbito de trabajo [Datos X Violencia X Mujeres](https://datosviolenciamujeres.es/los-datos/#impacto).

El proyecto tiene 2 partes fundamentales, más una extra posible a futuro:

1. **[Catálogo](./catalogo-flujos/README.md)** (sin finalizar; se deja a futuro)
    - Catálogo visual e interactivo de datos, dependencias y metadatos.
    - No se ha desarrollado más allá de un prototipo (solo frontend). Se deja como proyecto a futuro.

2. **[Jupyter Notebooks](./notebooks/README.md)**
    - Sirven para analizar datos y desarrollar pipelines.
    - Son independientes de la orquestación.
    - Preferiblemente, se deberían usar en local para ahorrar recursos del servidor.

3. **[Orquestación](./dagster-ibod/README.md)**
    - Dagster + Jupyter Lab
    - Permiten construir flujos, automatizaciones, ejecutar actualizaciones y ver el resultado fácilmente.

## Marco de trabajo

La primera versión se ha desarrollado a finales de 2026 por Ángel Morales ([angel.morales@estudiantat.upc.edu](mailto:angel.morales@estudiantat.upc.edu)), con colaboración de Laia Garrigó y Lourdes Muñoz. Se ha hecho en el marco de un trabajo de final de grado (TFG), con lo que la memoria final ha quedado publicada en UPCommons, documento en el que se detalla todo el proceso de desarrollo, desde los objetivos iniciales hasta el resultado final.

No es necesario leer la memoria del TFG para entender esta documentación ni trabajar el proyecto.


## Puesta en marcha

La parte de orquestación se puede instalar y usar de forma independiente a los Notebooks de análisis de datos.

En cualquier caso, se recomienda:

1. Clonar el repositorio de GitHub ([https://github.com/ANGELMC113/automatizacion_ibod.git](https://github.com/ANGELMC113/automatizacion_ibod.git)).

    - Para ello, hay que tener [Git instalado](https://git-scm.com/install/) en el ordenador. El proceso a seguir depende del sistema.

    - Para clonar el repositorio, desde una terminal de comandos:

        ```
        git clone https://github.com/ANGELMC113/automatizacion_ibod.git
        ```

2. Seguir el README correspondiente según el objetivo:

    - **Trabajar con Dagster** (actualizar datasets o crear automatizaciones): [instalación de la orquestación](./dagster-ibod/README.md#instalación-y-ejecución).

    - **Analizar datos con los notebooks en local**: [instalación de los notebooks](./notebooks/README.md#instalación).

Cada parte tiene su propio entorno virtual. No hace falta instalar las dos.


## Consejos para facilitarnos la vida

Buena parte de la instalación necesita usar la terminal.

- Para abrir la terminal en un determinado directorio (carpeta), en Windows 11 y muchos sistemas Linux, se puede:

    1. Abrir el explorador de archivos e ir a la carpeta de interés.

    2. Hacer **clic derecho** -> "Abrir en Terminal"

- Para cambiar de directorio en la consola, hay que usar `cd`.