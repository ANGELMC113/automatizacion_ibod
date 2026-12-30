# dagster-ibod

Esta parte del proyecto de [Automatización IBOD](../README.md) es la de **orquestación**.


## Guía de usuario

A continuación se da la información necesaria para utilizar el programa de forma básica (ejecutarlo) y expandirlo con nuevas automatizaciones.

Para entender conceptos más técnicos y ver decisiones de diseño, así como para expandir el desarrollo de la orquestación más allá de simplemente añadir datasets, se recomienda consultar [DESARROLLO.md](./DESARROLLO.md).


### Conceptos básicos

Para actualizar los datasets se utilizan dos programas: Dagster y, opcionalmente, Jupyter Lab.


#### Jupyter Lab

Jupyter Lab es un programa que proporciona un gestor de archivos, un editor de código y otras herramientas básicas útiles para interactuar con los datasets y el código.

Permite, entre otras funciones:

- Subir y descargar datasets a o del servidor.
    - Esto no es necesario para la ejecución de Dagster en local, pero es útil si se despliega en un servidor.

- Ver y editar archivos en varios formatos, incluyendo datasets en .csv o .tsv, scripts de Python (.py) y notebooks (.ipynb).

- Editar y ejecutar código Python (.py o .ipynb).

Un Notebook (.ipynb) es un tipo de archivo de código que se separa en celdas. Estas celdas se pueden ejecutar de forma independiente y en el orden que queramos. Son muy útiles para desarrollar código de forma iterativa, paso a paso, viendo exactamente qué sucede. Más tarde se destacarán usos en específico.


#### Dagster

Dagster es un orquestador. Sirve para dirigir las actualizaciones de datasets, ver las dependencias y ver los registros.

Permite, entre otras funciones:

- Ver los metadatos de todos los datasets definidos.

- Ver las dependencias entre los datasets.

- Buscar rápidamente datasets según sus características clave.

- Ejecutar la actualización de unos datasets en concreto o proyectos seleccionados.

- Ver si las actualizaciones se han ejecutado correctamente, o los errores encontrados en su defecto.


##### Assets

Un **asset** es un "objeto persistente en memoria, como una tabla, archivo...". Se define mediante código, describiendo cómo se genera o actualiza. **Materializar** un asset significa ejecutar ese código, guardando los resultados.

Es relevante comprender cómo se relacionan los assets entre ellos. En Dagster, al definir un asset, se declaran sus dependencias. Estas dependencias pueden incluir el paso de datos o no incluirlo (en nuestro caso, se utiliza el paso de datos para recibir la ruta al archivo generado de cada asset del que depende el actual, facilitando la carga de los datos necesarios). Definiendo estas dependencias, los assets se estructuran en un grafo dirigido acíclico (DAG, de las siglas en inglés de *directed acyclic graph*), en el que la dirección de A a B señala que B depende de A y se debe ejecutar posteriormente a A, y acíclico porque un ciclo indicaría una situación imposible de conseguir debido a que el estado inicial dependería del propio resultado de las ejecuciones de los assets del ciclo.

Los assets se han utilizado para modelar los datasets: *materializar un asset* significa cargar o descargar unos datos en concreto, procesarlos y generar un nuevo archivo. Estos datasets pueden ser tanto los que se encargan de descargar o procesar un dataset fuente, como los datasets históricos de ese dataset fuente, como los subconjuntos preparados directamente para subir a Flourish.


##### Etiquetas y metadatos

Al definir un asset o en medio de su ejecución, se pueden asignar etiquetas y metadatos. Las etiquetas son más restrictivas, ya que solamente pueden ser parejas de textos alfanuméricos limitados en longitud. Los metadatos también son parejas clave-valor, pero el valor puede ser de muchos tipos diferentes, por ejemplo pudiendo estar en markdown.

Las etiquetas facilitan la clasificación de los assets, mientras que los metadatos sirven para asociar información extra a un asset, y son visibles en la interfaz gráfica.

Si bien las etiquetas son parejas clave-valor, a veces puede ser de interés asignar una información ignorando la clave. Por ejemplo, si se pretende asignar cero, uno o diversos proyectos a un asset, utilizar etiquetas del estilo "proyecto": "espanya" no es viable porque se necesitarían diversas etiquetas con la misma clave. La solución es emplear labels, que es una forma de referirse a etiquetas en las que el valor es nulo y la única información importante está en la clave. Usaríamos "espanya": "", "catalunya": ""... pudiendo asociar al asset tantos proyectos como sea conveniente.

En este proyecto las etiquetas se han usado para asignarles a los assets la siguiente información:

- Si es histórico o no, mediante la label "historico".
- Los proyectos asociados, mediante las labels "generico", "espanya", "catalunya", "lleida", "santa_coloma", "tenerife", "icd" y "reus".
- El ámbito de trabajo: "ambito": "dxvxm".

Las etiquetas de proyecto y de dataset histórico se asignan para cada asset en su definición. La etiqueta de ámbito de trabajo se asigna a todos los assets a través de un archivo defs.yaml, que permite recopilar todos los assets definidos en un directorio y, entre otras funciones, asignarles una etiqueta.

Los metadatos se han utilizado para darle al usuario información relevante sobre el dataset materializado:

- "muestra": tabla en formato markdown con las primeras filas del dataset exportado. En la interfaz se ve correctamente como una tabla.
- "n_filas": número de filas del dataset exportado.
- "tamanyo_bytes": tamaño del archivo generado en bytes.
- "tags": las etiquetas del dataset. Es necesario añadirlas a los metadatos para poder verlas en la interfaz.
- "ruta": ruta del archivo generado para localizarlo fácilmente con Jupyter Lab.


##### Jobs

Los jobs de Dagster permiten, entre otras cosas, materializar fácilmente un subconjunto predeterminado de assets.

Se crea automáticamente, un job por cada etiqueta de proyecto, que permite materializar los subconjuntos de las visualizaciones de ese proyecto junto con sus dependencias. Dagster hace este proceso en el momento de cargar las definiciones.

Para actualizar múltiples proyectos simultáneamente sin repetir la materialización de sus dependencias comunes, se pueden materializar desde la pestaña de Lineage de la interfaz, filtrando los proyectos que pertenezcan a la unión de los jobs a actualizar. Por ejemplo: `job:"asset_job_proyecto_catalunya"  or job:"asset_job_proyecto_reus"`. 


##### Interfaz gráfica de Dagster

La interfaz de Dagster tiene varias pestañas, accesibles desde un menú lateral.

La pestaña más relevante para el proyecto es **Lineage**. En esta pestaña tenemos dos elementos:

- Por un lado, una lista de todos los assets con un indicador del resultado de su última actualización. Esta lista se puede colapsar.

- Por otro lado, un mapa de los assets conectados según sus dependencias, y con el color según el estado:

    - Verde: la última materialización se ha completado correctamente.

    - Rojo: la última materialización ha fallado.

    - Gris: no hay registro de materializaciones.

Tanto en la lista como en el grafo, podemos seleccionar uno o múltiples assets usando shift click.

Luego, al clicar "Materialize selected", se materializan todos los assets seleccionados.

También podemos usar "Materialize all" para materializar todos los assets que se ven en pantalla.

Una barra de búsqueda permite filtrar los assets que aparecen tanto en la lista como el mapa. Esta barra de búsqueda es muy completa y es fundamental para actualizar varios proyectos o buscar un subconjunto determinado de assets.

La barra de búsqueda permite filtrar según el nombre, las etiquetas, los jobs... Algunos ejemplos de uso:
- `key:"*f_3*"`: muestra los assets cuyo código o nombre contenga `f_3` (fuente 3).
- `key:"*v_1_2*"`: muestra los assets correspondientes a visualizaciones con código `v_1_2`.
- `tag:"historico"`: muestra los assets históricos.
- `tag:"catalunya"`: muestra los subsets de visualizaciones del proyecto de Cataluña. Nota: no muestra sus dependencias, porque las etiquetas de proyecto se reservan a las visualizaciones.
- `job:"asset_job_proyecto_catalunya"`: muestra los datasets necesarios para actualizar el proyecto de Cataluña. Esto sí incluye las dependencias (así como los assets con `tag:"catalunya"`).
- `job:"asset_job_proyecto_catalunya" or job:"asset_job_proyecto_espanya"`: datasets involucrados en los proyectos de Cataluña o España. Útil para actualizar varios proyectos sin repetir la actualización de dependencias comunes innecesariamente.

El botón para recargar las definiciones (reload definitions) permite cargar la mayoría de cambios que hagamos en el código sin reiniciar el Dagster.


### Formatos y versiones de los datasets

#### Formato de los datasets

Los archivos que se generen a través del Dagster tienen formato TSV (tab-separated values) y extensión de archivo `.tsv`, con codificación `utf-8-sig`, decimales separados mediante coma (`,`) y valores nulos representados por la no presencia de ningún valor (`""`). Este formato es altamente compatible, pudiéndose abrir con un editor de texto, una aplicación de spreadsheets como Google Sheets, Excel o LibreOffice Calc y siendo interpretado por Flourish.

Nota: Flourish solo interpreta correctamente los TSV si tienen la extensión `.tsv`.


#### Archivos y versiones

Siempre que se materializa un asset, si no hay errores, se genera un nuevo archivo. Este archivo es una nueva versión, que sustituye a la anterior. 

Si se encuentran errores, pueden pasar dos cosas:

- A. Que el error paralice el asset y sus descendientes, o

- B. que se use la última versión automáticamente, se guarde un warning, y se continue la ejecución de descendientes. Esto solo se hace en datasets que no tienen columna temporal, por lo que su actualización puede no ser necesaria (por ejemplo divisiones territoriales).

Para Dagster, estas versiones son opacas: Dagster no tiene acceso a las versiones anteriores, sino solamente a la última versión. En otras palabras: *Si se genera una nueva versión, Dagster olvida la anterior.*

En la implementación de IBOD, al materializarse cualquier asset, devuelve una ruta a un archivo. Usualmente la ruta se corresponde con el nuevo archivo generado, pero puede ser que ese archivo ya existiera (como sucede en el anterior caso B, en el que se recupera la última versión si hay un error generando una nueva).

¿Qué implica esta forma de gestionar las versiones?

Si todo va bien, las versiones anteriores se pueden eliminar, pero como la mayoría de datasets son pequeños, se recomienda no eliminarlos en general.

Sin embargo, hay que tener en cuenta diferentes casos en los que la actualización puede salir mal.

**1. Error en la ejecución**

Cuando un asset no se pueda materializar (y tenga temporalidad, caso A), en la interfaz se marcará en rojo, y si hubieran descendientes en cola para actualizarse, también se marcarían en rojo y no se actualizarían.

En este caso, para los datasets acabados en error, no se generaría un archivo nuevo, pero tampoco se elimina el resultado anterior.

Es decir, si ese dataset ya se ejecutó correctamente antes, Dagster no olvida la ruta al archivo. En otras palabras: si se vuelven a intentar ejecutar los descendientes, usarían la **última versión correcta**, pues Dagster solo la olvida si la sustituye por una nueva. Es relevante ver como este comportamiento no es igual cuando los descendientes se ejecutan *junto a* o *a la misma vez* que el ascendiente (el que da error), que cuando se ejecutan por separado. En un caso, se cancelan y acaban en error, en el otro caso usan una versión antigua.

**2. Error en los datos sin error en la ejecución**

Es posible que en algún momento un asset se actualice erróneamente, pero que no cause un fallo en la ejecución. Este tipo de error se reflejaría en el dataset en sí (por ejemplo si hay columnas incorrectas, filas duplicadas, formatos incorrectos...).

En este caso, Dagster generaría el nuevo asset, comprometiendo sus descendientes y, si es un histórico, las actualizaciones posteriores.

Para solucionar esto, hay que borrar el asset erróneo, corregir la causa del error y volver a materializar.


### Métodos de descarga

Los datasets fuente se descargan de diversas maneras:

- Mediante API: uso de una API desarrollada por los proveedores del dataset fuente.

- Mediante links de descarga: más sencillo que una API, pero con más riesgo de que deje de funcionar.

- Mediante scraping: flujos de links y payloads que interactúan con la web para simular la interacción del usuario y descargar un dataset filtrado.

- Descarga manual: el usuario debe seguir unas indicaciones para descargar el dataset, que la orquestación usa como input.


### ¿Cómo actualizo los datasets?

#### Pasos generales

En esta primera versión, las actualizaciones son asistidas, pero no automáticas en el pleno sentido de la palabra, ya que no se ejecutan automáticamente. El usuario debe comprobar periódicamente si las fuentes se han actualizado, decidir cuándo se realiza la actualización y ejecutarla en ese momento, usando Dagster. El uso de Jupyter Lab es opcional.

Los pasos manuales que el usuario debe realizar son:

- Configurar la actualización (establecer fechas para descargar y seleccionar una nueva carpeta `input`) en `parametros_ejecucion.toml`.

- Descargar algunos de los datasets y ponerlos en `input`.

- Seleccionar los proyectos a actualizar (por ejemplo Lleida y Reus).

- Materializar los datasets mediante **jobs**, comprobar el resultado y depurar posibles errores.

- Subir los nuevos datasets a Flourish y, si conviene, a Google Drive.

Además, hacen falta algunos pasos extra previos o posteriores según el método de ejecución:

- Si es en un servidor compartido, solo hará falta iniciar sesión. Los datos ya están en el servidor, y mediante Jupyter Lab se pueden descargar si conviene.

- Si es en local, es necesario importar y exportar tanto los datos como el historial del Dagster (no confundir con los datasets históricos). Los comandos `importar` y `exportar` requieren que Dagster esté apagado.   


#### Guía de actualización

A continuación se describe cómo actualizar los datasets, asumiendo que ya se sabe cómo ejectuar Dagster, y que se usa la instalación local y ejecución mediante comando `ibod`. La explicación de cómo ejecutar Dagster está [más abajo](#instalación-y-ejecución).


1. **Decidir qué proyectos (o visualizaciones) actualizar**

    - Es necesario para saber qué datasets hay que descargar.


2. **Configurar parámetros de la actualización en [config/parametros_ejecucion.toml](./config/parametros_ejecucion.toml)**

    Se deben hacer 2 pasos:

    1. Escoger un nuevo nombre para la carpeta de input de la actualización. Ejemplos: `2026`, `junio_2026`, `2026_reus`...

    2. Establecer las fechas límite de la actualización.

        - Se descargarán los datos que estén completamente dentro de la ventana definida entre ambas fechas (inicio y fin) incluidas.

            - Por ejemplo, si definimos como fechas `2024-01-01` y `2026-07-15`, descargaríamos:

                - 2024 y 2025 enteros. 2026 no, porque no está entero.

                - Todos los trimestres de 2024 y 2025, y los dos primeros de 2026. El resto no, porque no están enteros.

                - Todos los meses de 2024, 2025 y los primeros 6 meses de 2026. Julio no, porque no está entero.

        - En la primera versión del proyecto, todos los datasets con desagregación temporal tienen datos **anuales**.

            - Se recomienda usar siempre años enteros, entre el `01-01` (inicio) y el `12-31` (fin), equivalente a seleccionar una lista de años.

        - **Importante: no incluir años que las fuentes todavía no hayan publicado enteros.** Hay que ir con cuidado con el año en curso y con los más recientes, porque algunas fuentes publican con retraso.

            - Algunos datasets darían error, pero otros guardarían el año incompleto en el histórico como si estuviera entero. Al actualizarlo más adelante con los datos completos, en la mayoría de casos dará error y habrá que reemplazar ese año manualmente (ver [cómo regenerar un año](#regenerar-un-año-de-un-histórico)). Se recomienda no descargar años parciales si no es necesario.

            - Si la fecha de fin es futura, Dagster no carga los assets y muestra un error.


3. **Importar datos e historial de Google Drive (solo para ejecución en local)**

    1. Descargar la carpeta más reciente `.zip` del Drive con datos e historial de Dagster. Se llama `ibod_dagster_fecha.zip`, siendo la fecha un código.

    2. En una terminal desde la carpeta `dagster-ibod`, ejecutar `uv run ibod importar ARCHIVO.zip`, usando una ruta válida al archivo `.zip`.


4. **Descargar datasets de forma manual**

    - En el Google Drive, hay que dirigirse al Sheets de proyectos y datasets, y para todos los datasets necesarios, ver el método de descarga. Hay que descargar manualmente todos los datasets necesarios con método de descarga "manual".

        - Estos datasets se deben poner en la nueva carpeta dentro de `input`. El comando `uv run ibod importar ARCHIVO.zip` da una pista sobre dónde está esa carpeta (depende del nombre que le hayamos dado en el paso anterior).

        - Los nombres deben ser los que se indican en Google Drive.

        - Está pendiente hacer y mantener un índice que indique qué datasets se emplean en cada proyecto. Esto haría más fácil la descarga manual de datasets (*para tal proyecto, necesitas estos datasets*).


5. **Ejecutar Dagster**

    - Usar `uv run ibod` para abrir Dagster y Jupyter Lab.

    - Acceder al enlace imprimido en la consola, usualmente `localhost:3000`


6. **Materializar los proyectos seleccionados**

    1. En la interfaz de Dagster, dirigirse a **Lineage** (el grafo).

    2. En la barra de búsqueda del grafo, buscar la unión de los diferentes **jobs** correspondientes a los proyectos que queremos actualizar.

        - Para ello, hacer clic en la barra, escribir "job" y seleccionar uno de los proyectos. Hacer clic en "Or" y volver a escribir "job". Repetir esto para cada proyecto.

        - Ejemplo: actualizar Cataluña e ICD: `job:"asset_job_proyecto_catalunya"  or job:"asset_job_proyecto_icd" `

        - Importante: usar *jobs* y no *tags*. Las tags no incluyen dependencias.

        - Alternativa para materializar solo visualizaciones:

            - En la barra, escribir "+" junto con el código, por ejemplo "+v_1_2" y seleccionar el asset de interés. Clicar "Or", escribir "+", otro código, y así para cada visualización.

            - Ejemplo: `+key:"v_2_1__ordenes_canarias__esp"  or +key:"v_1_2__evolucion_denuncias__cat"  `

            - El "+" delante de cada elemento incluye sus dependencias.

    3. Comprobar que tenemos en pantalla y en la lista los assets de interés, y clicar en "Materialize All" para materializar los assets visibles (filtrados).

    4. Esperar a que acabe la ejecución y comprobar si hay errores.


7. **Exportar datos e historial (solo para ejecución en local)**

    1. Cerrar Dagster usando `CTRL C` en la consola.

    2. Usar `uv run ibod exportar`. Esto genererá un nuevo archivo `.zip`.

    3. Si queremos reducir el tamaño del `.zip`, opcionalmente, podemos usar `uv run ibod limpiar ARCHIVO.zip`. Esto crea otro `.zip` solo con las últimas versiones de cada dataset (por defecto, 2 últimas versiones).

    4. Subir el archivo `.zip` al Drive, para reemplazar al anterior (es buena práctica no borrar el anterior, sino conservar algunos por si acaso en una carpeta con copias de seguridad en el Drive).

        - Si hemos usado el `limpiar`, también hay que subir el `.zip` completo (sin limpiar) a una carpeta con las versiones completas (esta carpeta debería ser diferente a la de copias de seguridad, porque es algo más relevante).


8. **Subir datasets a Flourish**

    - Dirigirse a cada visualización de Flourish y comparar los datos con el dataset correspondiente generado por Dagster. Comprobar coherencia.

    - Subir datasets nuevos a Flourish mediante el botón de subir datasets. Reemplazar el dataset de la visualización y no hacer más cambios.

    - Opcionalmente, subir los datsets a Google Drive. No se recomienda, porque puede generar confusión y duplicados innecesarios. Solo sirve para poder previsualizar desde Google Drive.


### ¿Qué hago en caso de error?

En caso de error, el primer paso es ver los registros de Dagster. Debería ser fácil localizar un texto de color rojo que indica qué ha sucedido.

- La IA generativa puede ser de gran ayuda para entender y arreglar un error, siempre que se le adjunte el contexto y el código más relevante. Podemos pedirle a la IA que "pida partes específicas del código que considere relevantes", e ir adjuntando.

- Es posible que el error se derive de una característica del dataset no prevista (por ejemplo, que haya cambiado el nombre o el tipo de datos de una columna). Ajustar el código o el dataset de forma manual puede solucionar el error.

- Si no conseguimos entender de dónde sale el error o arreglarlo solo mirando los registros o el dataset de entrada, será conveniente depurar.

Para depurar, hay varias opciones:

- Usar el [Notebook de depuración](./src/notebooks/debugger.ipynb) desde Jupyter Lab.

    - Este Notebook simplemente incluye una función para importar el output de un asset. Luego, podemos construir el código del asset que falla en el Notebook, paso a paso.

- Usar los Notebooks. Podemos descargar el dataset de entrada del asset que falla, e intentar entender qué sucede paso a paso.

- Usar pdb (solo para ejecución mediante `dg dev`). Permite abrir una consola interactiva de Python en un punto concreto de la ejecución de un asset. Más información en la documentación de Dagster: [Debugging assets during execution
](https://dagster.io/docs/guides/log-debug/debugging/debugging-pdb).


#### Regenerar un año de un histórico

Al actualizar un histórico, cada año del intervalo se sustituye entero por el nuevo. Antes se comparan las filas de ambas versiones, sin tener en cuenta el orden. Una fila se considera perdida si ya no está en los datos nuevos o si ha cambiado alguno de sus valores.

- **Si no se pierde ninguna fila**, se actualiza. Puede haber filas añadidas.

- **Si se pierde como máximo el 10 % de las filas de un año**, se actualiza y se guarda un warning en los registros de la ejecución, con el número de filas y algunos ejemplos.

- **Si se pierde más del 10 %, o desaparecen un año o una columna con datos**, da error (`ValidacionHistoricoError`) y el histórico anterior no cambia.

El límite se define en `UMBRAL_FILAS_PERDIDAS`, en [config.py](./src/dagster_ibod/config.py).

**Conviene leer los warnings antes de publicar los datos**: una pérdida pequeña puede incluir todas las filas de una provincia, y varias pérdidas pequeñas seguidas se acumulan. Las versiones anteriores se conservan, por si hay que recuperarlas.

Si el histórico tiene un año incompleto, el resultado al actualizarlo depende del dataset:

- Si cada fila es un caso (SIAD y línea telefónica), normalmente solo se añaden las filas que faltan, sin error.

- Si las filas son totales (el resto de datasets), los valores cambian y lo más probable es que dé error.

En caso de error, primero hay que comprobar si los datos nuevos son correctos. Si lo son, se puede regenerar el año desde cero:

1. Ir a la carpeta del histórico en `data/dxvxm/output` y hacer una copia, en otra carpeta, del archivo `.tsv` más reciente.

2. Abrir el archivo original y borrar **todas** las filas de ese año. Si solo se borra una parte, puede volver a dar error.

3. Guardarlo con el mismo nombre y formato: TSV (separado por tabuladores) y codificación UTF-8.

4. Comprobar que ese año está entero dentro de las fechas de `parametros_ejecucion.toml`. Si no lo está, el histórico se quedará sin ese año, sin avisar.

5. Volver a materializar el histórico junto con sus dependencias (con "+" delante, como en la [guía de actualización](#guía-de-actualización)) y comprobar que el año vuelve a estar.

Se puede hacer con una hoja de cálculo (Excel, LibreOffice...) o con un notebook de Jupyter Lab. Con una hoja de cálculo, hay que importar todas las columnas como texto para que no cambie fechas ni decimales, y revisar la codificación al guardar. Con un notebook, el resto del archivo queda intacto:

```python
import pandas as pd

ruta = "ruta/al/historico.tsv"
df = pd.read_csv(ruta, sep="\t", encoding="utf-8-sig", dtype=str, keep_default_na=False)
df = df[df["Año"] != "2025"]    # En los datasets en catalán, la columna es "Any"
df.to_csv(ruta, sep="\t", encoding="utf-8-sig", index=False)
```


### ¿Cómo expando el programa para crear nuevas visualizaciones y datasets?

Para entender bien este apartado, se recomienda leer previamente la memoria final del TFG, disponible en [GitHub](https://github.com/ANGELMC113/automatizacion_ibod). Esto permitirá entender mejor la estructura del proyecto, decisiones tomadas y conceptos clave de Dagster.

Como consejo general, la IA generativa puede ser un buen asistente para estos procesos. Es recomendable enviarle este mismo README, algunos ejemplos del código, y pedirle ayuda, ya sea para que nos valide código nuevo o directamente para que nos ayude a generarlo.


#### ¿Cómo añado una visualización?

Para añadir una visualización, el proceso general es crear un nuevo asset o multi_asset.

Primero, debemos escoger en qué archivo .py ponerlo. Usualmente lo pondremos en el del dataset fuente más relevante. Si se usan diversos indicadores de diversas fuentes, será importante documentar cuál escogemos.

Deberemos tener la automatización hecha para todos los datasets que intervengan en esta visualización. Más abajo se explica cómo añadir un dataset fuente.

Para definir un nuevo asset se recomienda copiar uno similar. Si la visualización que queremos usa datos en diversos idiomas, necesitando por lo tanto dos subconjuntos diferentes de datos, deberemos usar un `multi_asset`. De lo contrario (solo 1 subconjunto, sin traducción), bastará con un `asset`.

En la función se declara como transformar los datos.

- Para leer las dependencias, por norma general, se debe usar `tsv_a_pandas_df` y pasarle la dependencia, que es una ruta (Path).

Si queremos una visualización recurrente o territorial, hay más instrucciones en la sección específica de visualizaciones recurrentes.

El nuevo asset o multi_asset debe cumplir una serie de requisitos.

**Si es un `asset`:**

- Como es una visualización, deberemos darle las etiquetas de proyecto. Puede ser una o varias.

    Ejemplo:

    ```
    @dg.asset(tags={
        "catalunya": "",
        "espanya": "",
    })
    ```

    Es relevante recordar que el archivo generado llevará el texto "generico" en lugar del proyecto cuando se asignen cero o varios proyectos.

- La cabecera de la función tendrá este aspecto:

    ```
    def codigo__nombre__idioma(context: dg.AssetExecutionContext, ...) ->  dg.Output:
    """Descripción corta."""
    ```

    El nombre de la función tiene 3 componentes separados por una doble barra baja:
        - Código: código corto de la visualización, usando la letra "v", barras bajas y números.
        - Nombre: nombre alfanumérico corto del asset.
        - Idioma: "esp" o "cat".

    En lugar de los puntos suspensivos pondremos el resto de dependencias, que son otros assets.

    Ejemplo real:

    ```
    def v_2_4__porcentaje_condenas__cat(
        context: dg.AssetExecutionContext,
        f_3_h_1__terminacion_procedimientos_historico__esp,
    ) -> dg.Output:
        """
        Porcentaje anual de condenas desde 2008 en Cataluña y España.
        """
    ```

- La función debe devolver el resultado de `exportar_pandas_df(context, df)`, siendo `df` el dataset de salida.

**Si es un `multi_asset`:**

- Se deben definir los `outs` de cada idioma, usualmente "esp" y "cat". Para cada `out`, debemos dar una `key`, que es el equivalente al nombre de la función en un `asset` (es decir, se conforma de codigo__nombre__idioma).

    Ejemplo:
    ```
    @dg.multi_asset(
        outs={
            "esp": dg.AssetOut(
                key="v_3_3__porcentaje_condenas_lleida_1__esp",
                tags={"lleida": ""},
            ),
            "cat": dg.AssetOut(
                key="v_3_3__porcentaje_condenas_lleida_1__cat",
                tags={"lleida": ""},
            ),
        },
    )
    ```

- La función tiene una cabecera similar, pero el nombre de la función no contiene el idioma, y devolvemos un objeto distinto.

    Ejemplo real:
    ```
    def v_3_3__porcentaje_condenas_lleida_1(
        context: dg.AssetExecutionContext,
        f_3_h_1__terminacion_procedimientos_historico__esp,
    ) -> Generator[dg.Output, None, None]:
        """
        Porcentaje anual de condenas desde 2008 en Lleida provincia, Cataluña y España.
        """
    ```

- Usamos esto en vez de return:

    ```
    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })
    ```

    Donde `df_esp` es la versión en castellano y `df_cat` en catalán. Usualmente, nos interesará hacer algo parecido a esto para traducir fácilmente las columnas:

    ```
    df_cat = df_esp.rename(columns=TRADUCTOR_ESP_CAT)
    ```


#### ¿Cómo añado un dataset fuente?

Se recomienda usar un nuevo archivo .py siguiendo la nomenclatura estándar de datasets y fuentes (`a1- ... .py`), (`f_1- ...`). Separar datasets y fuentes es recomendable para tener una mayor escalabilidad.

En este archivo, se deben definir los diferentes assets necesarios. Normalmente, conviene separar en diferentes assets los procesos de descarga, cruce con otros datasets y actualización del histórico, para que sea más fácil depurar en caso de error.

Se recomienda ver varios ejemplos para ver los patrones usuales.

Los assets son similares a los de las visualizaciones, pero usualmente:
- No se utiliza multi_asset, pues la traducción se deja para el final (para las visualizaciones).
- Los códigos suelen tener estas letras:
    - "f" si el dataset pertenece exclusivamente a una fuente.
    - "d" o "h" según si es el dataset histórico de esta fuente o no ("h" para histórico, "d" para el resto).

Usualmente, al definir un nuevo dataset, se añaden las columnas estándar al archivo [columns.py](./src/dagster_ibod/columns.py), junto con sus definiciones dentro del diccionario COLUMNS_SPECS. También suele ser conveniente añadir algunas constantes en [config.py](./src/dagster_ibod/config.py), como por ejemplo un path a un directorio nuevo para poner los datos de entrada, y separarlos del resto de ámbitos de trabajo.

Si es necesario, también se pueden añadir códigos o grupos territoriales nuevos al [/catalogo_territorial.py](./src/dagster_ibod/catalogo_territorial.py).

Las constantes definidas en [columns.py](./src/dagster_ibod/columns.py) y [/catalogo_territorial.py](./src/dagster_ibod/catalogo_territorial.py) estarán disponibles en todos los archivos .py en los que se incluya `from dagster_ibod.asset_imports import *`.

Para procesar nuevos datos, se recomienda emplear la función `limpieza_inicial`, que transforma algunos valores en NaN y aplica el `schema matching`. Más información en [DESARROLLO.md](./DESARROLLO.md).


#### ¿Cómo añado un nuevo ámbito de trabajo?

El ámbito de trabajo permite distinguir fácilmente los datasets, estructurando tanto el código en Python como los archivos de entrada y salida.

En la versión inicial, solo hay un ámbito de trabajo: "dxvxm". Todos los archivos .py están en el directorio de este ámbito: [dagster-ibod/src/dagster_ibod/defs/dxvxm/](./src/dagster_ibod/defs/dxvxm/).

Para crear un nuevo ámbito, se debe crear un nuevo directorio dentro de [dagster-ibod/src/dagster_ibod/defs/](./src/dagster_ibod/defs/). Aquí se deben crear los archivos .py en los que se definirán los nuevos datasets y visualizaciones. Es muy recomendable seguir la estructura de subcarpetas usada para dxvxm, en la que cada fuente tiene su propia subcarpeta y cada dataset fuente su propio archivo .py. Esto facilita la escalabilidad.

A parte de los .py, hace falta otro archivo: `defs.yaml`. Este archivo asigna la etiqueta "ambito" a todos los assets definidos en la carpeta donde se encuentra (y subcarpetas). Se recomienda copiar el [`defs.yaml` de dxvxm](./src/dagster_ibod/defs/dxvxm/defs.yaml) y cambiar "dxvxm" por el nuevo valor del ámbito (por ejemplo, "datos_x_mayores"). Este valor se asignará automáticamente a la etiqueta "ambito" y facilitará el encontrar los archivos. Si no se crea el nuevo `defs.yaml`, materializar los nuevos assets dará error.


#### Subsets recurrentes o territoriales

Una buena parte de las visualizaciones se puede clasificar según el formato de subset como recurrentes o territoriales, y el código necesario para crearlas se ha generalizado y centralizado en [vis_recurrentes.py](./src/dagster_ibod/vis_recurrentes.py) para que sean más fáciles de definir.

Estas visualizaciones se apoyan en los grupos territoriales. Un grupo territorial (GrupoTerritorio) es básicamente una selección de territorios en un nivel determinado.

- Hay 3 posibles niveles en esta versión inicial: "CCAA", "PROV" (provincia) y "PJUD" (partido judicial).

A cada grupo se le asigna un nombre, un nivel y una secuencia de códigos. Ejemplos:

- GRUPO_ESPANYA se llama "España" y recoge todos los territorios en el nivel de "CCAA", de acuerdo con el CATALOGO_CCAA (que es una lista de todas las autonomías y ciudades autónomas).

- GRUPO_CATALUNYA se llama "Cataluña" y recoge la CCAA de Cataluña en el nivel "CCAA".

- GRUPOS_CATALUNYA_PROVS es una lista de 4 grupos de territorios, cada uno de una provincia en el nivel "PROV".

Es relevante distinguir entre un GrupoTerritorio y una lista de GrupoTerritorio. 

Se recomienda definir estos grupos en el [catalogo_territorial.py](./src/dagster_ibod/catalogo_territorial.py) si se van a reutilizar en más de una visualización.


##### Subset recurrente 1: Series Anuales Territoriales

Este subset recurrente consiste en realizar un cálculo año a año sobre varios territorios. Consiste en el proceso siguiente:

1. Escoger una secuencia de territorios (pueden ser diferentes niveles de la jerarquía).

2. Escoger un cálculo que mapee, año a año, varios valores de columnas determinadas en uno solo,
    aplicable por tanto a varias columnas dando una sola columna como resultado
    (ejemplo: órdenes de protección por habitante, año a año)

3. Para cada territorio y año, agrupar primero y hacer el cálculo después.

4. El resultado es una tabla en la que:
    - Cada columna se corresponde con un territorio
    - Cada fila se corresponde con un año
    - Cada valor es ese cálculo para ese año en ese territorio

Ejemplo: v_1_1__evolucion_denuncias_lleida_cat_esp__cat

En este caso hay 3 territorios, y el cálculo es simplemente sumar las denuncias.

Any | Província de Lleida | Catalunya | Espanya
--- | --- | --- | ---
2009 | 1068 | 18218 | 135539
2010 | 925 | 18866 | 134105
2011 | 904 | 18475 | 134002
2012 | 981 | 17777 | 128477
2013 | 896 | 17149 | 124893
... | ... | ... | ...

Es relevante observar que muchas visualizaciones muy sencillas pertenecen a este subset, usando solo un territorio, y a veces el cálculo es simplemente sumar los valores en una columna.

Traducir este subset, en general, es fácil: solo hay que traducir los nombres de las columnas.

A nivel gráfico, usualmente consiste en un bar chart agrupado o grid de bar charts, en el que:
- El eje X corresponde al tiempo.
- El eje Y corresponde al valor.
- El territorio se corresponde con cada barra en un grupo
    o con uno de los charts que compone el grid.

Para conseguir un subset de este tipo, se debe usar `series_anuales_territoriales`.

Lista de visualizaciones con este formato en la versión inicial (enero de 2027):

- Con un solo territorio:
    - v_1_1__feminicidios_anuales_catalunya__cat
- Con múltiples territorios:
    - v_1_1__evolucion_feminicidios_tenerife__esp
    - v_6_3_2__huerfanos_x_ccaa_x_anyo__esp
    - v_6_3__huerfanos_line_chart__cat
    - v_1_2__feminicidios_lleida (esp y cat)
    - v_6_8__victimas_menores_linechart__esp y v_6_12__victimas_menores_linechart__cat
    - v_1_2__evolucion_denuncias (esp y cat)
    - v_1_1__evolucion_denuncias_lleida_cat_esp (esp y cat)
    - v_1_3__evolucion_denuncias_islas_canarias__esp
    - v_1_3__atenpro_esp_linechart__esp
    - v_1_7__atenpro_canarias__esp
    - v_7__atenpro_icd (esp y cat)
    - v_2_4__porcentaje_condenas_ccaa__esp
    - v_2_4__porcentaje_condenas__cat
    - v_3_3__porcentaje_condenas_lleida_1 (cat y esp)
    - v_3_2__porcentaje_condenas_lleida_2 (cat y esp)
    - v_2_2__porcentaje_condenas_canarias__esp
    - v_6_1__menores_victimas_vdg_ccaa (cat y esp)
    - v_6_4_2__tasa_huerf_x_feminicidio_ccaa_anyo__esp
    - v_6_5_2__v_6_6_2__tasa_huerfanos_denuncia_por_anyo_ccaa__esp
- Usando un wrapper para preprocesar los datos (no se han contado wrappers si no alteran la tabla):
    - v_2_3__ordenes_adoptadas_ccaa__esp
    - v_2_3__ordres_concedides_cat_esp__cat
    - v_2_1__ordenes_canarias__esp
    - v_3_1__ordenes_concedidas_lleida_1 (cat y esp)
    - v_3_2__ordenes_concedidas_lleida_2 (cat y esp)
    - v_3__ordenes_concedidas_reus (cat y esp)
    

Nota: en algunas se han hecho pasos extra, como añadir posteriormente una columna con la media de los diversos territorios.


##### Subset recurrente 2: Pivotaje Anual Territorial

Este subset recurrente consiste en pivotar una columna categórica y coger el valor de una columna numérica para cada territorio y año a año. Consiste en el proceso siguiente:

1. Escoger una secuencia de territorios (pueden ser diferentes niveles de la jerarquía).

2. Escoger un cálculo que mapee, año a año, una pareja de columnas categórica + numérica,
    que haga el pivot devolviendo tantas columnas como categorías.

3. Para cada territorio y año, agrupar primero, hacer el pivot después.

4. El resultado es una tabla en la que:
    - Hay una columna para los años, una para los territorios y el resto son una por categoría.
    - Cada fila se corresponde con un año y territorio.
    - Cada valor es el valor numérico inicial para esa categoría, año y territorio.

Una diferencia relevante respecto al subset recurrente 1 (Series Anuales Territoriales) es que los diferentes territorios ya no se ponen uno al lado del otro, sino uno debajo del otro, ya que se genera una tabla por territorio en lugar de una columna por territorio.

Ejemplo: v_2_3_1__resolucions_ordres_catalunya_baix_besos__cat

Año | Territorio | Adoptades | Denegades | Inadmeses
--- | --- | --- | --- | ---
2018 | Catalunya | 2680 | 2417 | 155
2019 | Catalunya | 2893 | 2569 | 88
2020 | Catalunya | 2357 | 2404 | 37
2021 | Catalunya | 2465 | 2615 | 5
2018 | Baix Besòs | 177 | 184 | 118
2019 | Baix Besòs | 151 | 120 | 62
2020 | Baix Besòs | 93 | 127 | 34
2021 | Baix Besòs | 100 | 95 | 0
2018 | Santa Coloma de Gramanet | 44 | 36 | 0
2019 | Santa Coloma de Gramanet | 67 | 59 | 5
2020 | Santa Coloma de Gramanet | 45 | 51 | 4
2021 | Santa Coloma de Gramanet | 44 | 33 | 0

Traducir este subset supone traducir tanto los nombres de las columnas como los valores en la columna "Territorio".

Para conseguir un subset de este tipo, se debe usar `pivotaje_anual_territorial`.

Lista de visualizaciones con este formato en la versión inicial (enero de 2027):
- Con un solo territorio:
    - v_4__medidas_cautelares_reus (esp y cat)
- Con múltiples territorios:
    - v_2_3_1__resolucions_ordres_catalunya_baix_besos (esp y cat)
    - v_2_3_2__asuntos_penales_santa_coloma (esp y cat)
    - v_2__asuntos_penales_reus (esp y cat)


##### Subset recurrente 3: Tasa Categórica

Este subset recurrente consiste en realizar un cálculo categoría a categoría, sobre unos valores sumados a lo largo del tiempo. Las categorías pueden ser territorios. Consiste en el proceso siguiente:

1. Escoger una columna categórica. Usualmente, será una columna territorial (por ejemplo CCAA).

2. Escoger un cálculo que mapee, categoría a categoría, varios valores de columnas determinadas en uno solo,
    aplicable por tanto a varias columnas dando una sola columna como resultado
    (ejemplo: denuncias por habitante, territorio a territorio)

3. Para cada categoría, agrupar primero y hacer el cálculo después. Antes de agrupar se filtran los años al intervalo deseado.

4. El resultado es una tabla en la que:
    - Cada fila se corresponde con una categoría (o territorio)
    - Hay varias columnas con indicadores (uno puede ser la geometría del territorio)
    - Cada valor es ese indicador para esa categoría (o territorio)

Ejemplo: v_6_4_1__tasa_huerf_x_feminicidio_ccaa

En este caso se calculan los huérfanos por feminicidio, ambos sumados a lo largo del tiempo.

| geometry | Comunitat autònoma | Dones assesinades 2013-2025 | Orfes per violència masclista 2013-2025 | Orfes X dones assesinades |
| --- | --- | --- | --- | --- |
| <geometría> | Andalucía | 145 | 107 | 0,74 |
| <geometría> | Aragón | 18 | 13 | 0,72 |
| <geometría> | Canarias | 39 | 28 | 0,72 |
| <geometría> | Cantabria | 6 | 7 | 1,17 |
| <geometría> | Castilla y León | 34 | 31 | 0,91 |
| <geometría> | Castilla-La Mancha | 32 | 36 | 1,12 |
| <geometría> | Cataluña | 110 | 96 | 0,87 |
| ... | ... | ... | ... | ... |

Traducir este subset supone traducir tanto los nombres de las columnas como los valores en la columna correspondiente al territorio (CCAA, PROV, PJUD...).

Para conseguir un subset de este tipo, se debe usar `tasa_territorial`.

Hay un truco relevante que conviene conocer: en ocasiones no nos interesa sumar todos los valores para calcular una tasa. Por ejemplo, si interviene la población, nos interesa coger la población del último año, y no la acumulada. Para ello, antes de llamar a `tasa_territorial`, se pueden sustituir los valores de la población de los años anteriores por ceros (o directamente, si hacemos un merge con la población, filtrar previamente para tener solamente datos para el último año).

Lista de visualizaciones con este formato en la versión inicial (enero de 2027):

- Uso directo de `tasa_territorial`:
    - v_6_5_1__tasa_huerfanos_denuncia_vs_total__esp y v_6_6_1__tasa_huerfanos_denuncia_vs_total__cat
    - v_6_4_1__tasa_huerf_x_feminicidio_ccaa
    - v_6_5__tasa_huerf_x_feminicidio_prov__cat
- Uso mediante el wrapper `construir_acumulado_tasa_territorial` de [utils_pdvg.py](./src/dagster_ibod/defs/dxvxm/f_1-portal_delegacion_vg/utils_pdvg.py):
    - v_1_4_1__victimas_vg_por_millon_mujeres__esp
    - v_1_5_1__victimes_vg_per_100k_dones__cat
    - v_1_2__tasa_feminicidios_millon_mujeres_prov__esp
    - v_6_6_1__huerfanas_por_millon_mujeres_ccaa__esp y v_6_8_1__huerfanas_por_millon_mujeres_ccaa__cat
    - v_6_7_1__huerfanas_por_millon_menores_ccaa__esp y v_6_10_1__huerfanas_por_millon_menores_ccaa__cat
    - v_6_11__orfes_per_milio_menors_provincies__cat
    - v_1_4_2__denuncias_total_y_por_millon_mujeres_ccaa__esp
    - v_1_4_3__usuarias_atenpro_millon_mujeres_prov__esp


## Instalación y ejecución

Por ahora, el programa se ejecuta en local: cada persona lo instala en su ordenador, y los datos y el historial se comparten con un archivo `.zip`. El despliegue en un servidor queda para más adelante y está documentado en [DESPLIEGUE.md](./DESPLIEGUE.md).

Hay tres formas de ejecutarlo. Solo hace falta seguir una:

- **[Opción A. Comando `ibod`](#opción-a-comando-ibod-recomendada)** (recomendada): abre Dagster y Jupyter Lab, y permite compartir los datos.

- **[Opción B. Modo de desarrollo](#opción-b-modo-de-desarrollo-dg-dev)**: lo mismo, paso a paso.

- **[Opción C. Docker](#opción-c-docker)**: los mismos servicios que tendrá el servidor, con acceso mediante contraseña y código 2FA.


### Limitaciones de la ejecución en local

- **Se trabaja por turnos.** Dos historiales no se pueden juntar. Si dos personas ejecutan a la vez, el trabajo de una de las dos se pierde.

- El ordenador debe seguir encendido mientras se ejecuta una actualización.

- El proyecto no debe estar en una carpeta **sincronizada** (Google Drive, OneDrive, Dropbox...). El historial se podría dañar.
    - Nota: no es lo mismo una carpeta sincronizada que una carpeta normal compartida en la nube.

- La descarga completa del registro del SIAD necesita unos 4 GB de memoria libre.

- **Sistemas compatibles:** Linux, Windows de 64 bits (no ARM) y macOS 14 o posterior. En los Mac con procesador Intel debería funcionar, pero sin garantía.

    - Por ahora se ha probado en Linux (Ubuntu 24.04.5 LTS) y Windows 11. Falta probarlo en macOS.

- **En Windows**, el proyecto debe estar preferiblemente en una carpeta con una ruta corta, como `C:\ibod`. Los nombres de los datasets son largos y Windows limita la longitud de las rutas (aunque debería haber margen suficiente).


### Opción A. Comando `ibod` (recomendada)


#### 1. Instalar

1. Instalar [uv](https://docs.astral.sh/uv/getting-started/installation/). Gestiona las dependencias y la versión de Python (3.12).

    - Si teníamos una terminal abierta, lo más fácil es reiniciarla para que detecte el comando `uv` recién instalado.

2. Clonar el repositorio, como indica el [README principal](../README.md#puesta-en-marcha).

3. Abrir una terminal en la carpeta `dagster-ibod` y usar `uv sync`. La primera vez tarda unos minutos.


#### 2. Ejecutar

1. En la carpeta `dagster-ibod`, usar `uv run ibod`.

2. Abrir en un navegador las dos direcciones que aparecen en la terminal: una es la de Dagster y la otra, la de Jupyter Lab.

3. Para cerrarlos, pulsar Ctrl+C en la terminal.

| Comando | Qué hace |
| --- | --- |
| `uv run ibod` | Abre Dagster y Jupyter Lab |
| `uv run ibod exportar` | Guarda los datos y el historial en un `.zip` con la fecha |
| `uv run ibod importar ARCHIVO.zip` | Sustituye los datos y el historial por los del `.zip` |
| `uv run ibod limpiar ARCHIVO.zip` | Crea otro `.zip` solo con las últimas versiones de cada dataset |

- Si un puerto está ocupado, se puede elegir otro: `uv run ibod --puerto-dagster 3001 --puerto-jupyter 8889`.

- Para exportar e importar, Dagster debe estar cerrado. Tras cerrarlo, la comprobación puede tardar hasta 45 segundos.

- Si se mueve la instalación en el ordenador, se debe usar `uv sync` nuevamente. De lo contrario, fallará el comando `uv run ibod`.


#### 3. Compartir los datos y el historial

El `.zip` contiene las carpetas `data` (datasets de entrada y resultados) y `.dagster` (historial). No incluye los parámetros ni el código.

1. Descargar de Google Drive el `.zip` con la fecha más reciente y avisar al equipo de que se va a trabajar con él.

2. Ajustar los parámetros de la actualización en [parametros_ejecucion.toml](./config/parametros_ejecucion.toml): las fechas y la carpeta de entrada (`carpeta_input`).

3. Usar `uv run ibod importar ARCHIVO.zip`, con la ruta al `.zip` descargado.

    - Crea la carpeta de entrada elegida, si no existe, y muestra dónde está.

    - Los datos y el historial que hubiera antes se guardan en `copias`. Se pueden borrar cuando ya no hagan falta.

    - Si la carpeta de entrada elegida ya tenía archivos, se mantienen. Si alguno también está en el `.zip` con otro contenido, se usa el del `.zip` y se avisa.

4. Copiar los datasets de descarga manual a la carpeta de entrada.

5. Usar `uv run ibod` y ejecutar la actualización.

6. Cerrar con Ctrl+C y usar `uv run ibod exportar`. El `.zip` se crea en la carpeta `dagster-ibod`.

7. Subir el `.zip` a Google Drive y avisar al equipo de que ya está disponible.

Importante:

- Importar solo archivos `.zip` creados por el equipo.

- Google Drive no muestra los datos que hay dentro de un `.zip`. Si se quiere consultar allí algún dataset, hay que subirlo también aparte.


#### 4. Limpiar versiones antiguas

Cada ejecución crea versiones nuevas y no borra las anteriores, así que el `.zip` va creciendo. Cuando ocupe demasiado:

1. Guardar el `.zip` completo en Google Drive como copia de seguridad, en una carpeta aparte.

2. Usar `uv run ibod limpiar ARCHIVO.zip`. Crea `ARCHIVO_limpio.zip` y no modifica el original.

    - Deja las 2 últimas versiones de cada dataset: la actual y la anterior, por si hay que compararlas o volver atrás. Para dejar otra cantidad, añadir `--versiones N`.

    - Mantiene siempre los datasets de entrada, el historial y el último resultado de cada asset.

3. Importar el `.zip` limpio y seguir trabajando con él.


### Opción B. Modo de desarrollo (`dg dev`)

Hace lo mismo que la opción A, pero hay que definir `DAGSTER_HOME` a mano y abrir Jupyter Lab por separado.

**Requisito:** [uv](https://docs.astral.sh/uv/getting-started/installation/). Gestiona las dependencias y la versión de Python (3.12).


#### 1. Definir DAGSTER_HOME

Es la carpeta donde Dagster guarda el historial. Sin esta variable, los datos no persisten entre ejecuciones.

1. Copiar el path absoluto a la carpeta `dagster-ibod/.dagster` del proyecto. Este path depende de dónde hayamos puesto el proyecto.

    - Si la carpeta no existe, se debe crear.

2. En Linux, en el archivo `~/.bashrc` añadir `export DAGSTER_HOME=path` donde `path` es el path copiado en el paso anterior.

    - Si este archivo no existe, se debe crear.

    - En macOS, el archivo es `~/.zshrc`. En Windows, usar `setx DAGSTER_HOME "path"` en la terminal.

3. Reiniciar la terminal.


#### 2. Instalar las dependencias

1. Abrir una terminal en la carpeta `dagster-ibod`.

2. Usar `uv sync`. Crea el entorno virtual en `dagster-ibod/.venv` e instala las versiones exactas fijadas en `uv.lock`. Incluye Jupyter Lab.

Las dependencias se declaran en [pyproject.toml](./pyproject.toml). Para añadir una, usar `uv add nombre` y subir a git los cambios de `pyproject.toml` y `uv.lock`.


#### 3. Ejecutar

Los comandos se ejecutan en la carpeta `dagster-ibod`. Con `uv run` no hace falta activar el entorno virtual.

**Dagster:**

1. Usar `uv run dg dev`.

2. Comprobar que Dagster dice este mensaje: `All component YAML validated successfully.`

3. Abrir `localhost:3000` en un navegador para ver la interfaz.

**Jupyter Lab:**

1. Usar `uv run jupyter lab`.

2. Abrir `localhost:8888` en un navegador para ver la interfaz.

Nota: es posible que los puertos sean distintos si esos están ocupados.


### Opción C. Docker

Sirve para probar en un ordenador el despliegue preparado para el servidor.

**Requisito:** Docker con Compose. No hacen falta uv ni `DAGSTER_HOME`.

1. Crear la carpeta `data` dentro de `dagster-ibod` si no existe.

2. Solo la primera vez, crear la cuenta de acceso. En la carpeta `dagster-ibod`:

    ```bash
    docker compose build
    ./deploy/cuenta.sh certificado
    ./deploy/cuenta.sh crear
    ```

    - Pide una contraseña de 12 caracteres o más.

    - Después, escanear `deploy/secrets/qr_2fa.png` con una app de códigos (por ejemplo, Google Authenticator o Aegis), guardar una copia en un gestor de contraseñas y borrar el archivo.

3. Usar `docker compose -f compose.yaml -f compose.local.yaml up -d --build`. La primera vez tarda unos minutos.

    - El puerto 443 debe estar libre. Si el 8080 está ocupado, añadir `IBOD_PUERTO=8081` (u otro) delante del comando.

4. Abrir `https://ibod.localhost` en un navegador, aceptar el aviso del certificado de prueba y entrar con el usuario `ibod`.

Para pararlo, usar `docker compose -f compose.yaml -f compose.local.yaml down`. El historial y la cuenta se conservan, salvo si se añade `-v`, que borra el historial y el código 2FA. En ese caso, crear otro con `./deploy/cuenta.sh 2fa`.

- El historial es distinto del que se usa sin Docker, así que `uv run ibod exportar` no lo incluye. Los datos de `data` son los mismos.
    - Es decir, cambiar la forma de ejecución puede cambiar qué datasets aparecen materializados en la interfaz.

- Los cambios en `src` y `config` se aplican en la siguiente ejecución. Si se añade un asset, hay que pulsar «Reload definitions». Si cambian las dependencias, hay que repetir el paso 3.

- Si una ejecución se queda a medias porque se ha reiniciado Docker, Dagster la da por fallida al cabo de 3 horas. Se puede cancelar antes desde la interfaz.

- En Jupyter Lab, los archivos se suben a las carpetas `data`, `config` o `src`. En la raíz no se puede escribir.

- Borrar un archivo desde Jupyter Lab es definitivo: no hay papelera.

- Los notebooks sin actividad durante 1 hora se cierran para liberar memoria. Hay que volver a ejecutar sus celdas, pero el archivo no se pierde.

**Cuenta de acceso:**

- Es una sola cuenta compartida. Para cambiar la contraseña, usar `./deploy/cuenta.sh contrasena`. Para crear un código QR nuevo, `./deploy/cuenta.sh 2fa`: el anterior deja de servir. Los dos cierran las sesiones abiertas.

- Cada código sirve una sola vez. Si dos personas entran a la vez, la segunda debe esperar al código siguiente (30 segundos).

- Tras 5 contraseñas incorrectas, esa dirección IP queda bloqueada 15 minutos.

- La sesión dura 12 horas, o 2 sin actividad. También se cierra si se reinicia Authelia.

- La carpeta `deploy/secrets` contiene la cuenta y no se sube a git.


### Trabajo a futuro

**Conectar con Google Drive.** Se podrían crear versiones de `exportar` e `importar` que guarden y lean directamente en Google Drive. Antes habría que tener en cuenta que:

- Hay que registrar una aplicación en Google Cloud, y cada persona debe darle permiso con su cuenta.

- Mientras la aplicación está en modo de prueba, el permiso [caduca a los 7 días](https://developers.google.com/identity/protocols/oauth2).

- Hay que comprobar el coste y los límites de uso en ese momento.

- Se seguiría trabajando por turnos.

**Vaciar el historial de Dagster sin perder las últimas materializaciones.** `limpiar` no reduce el historial, que crece con cada ejecución: tras 644 ejecuciones ocupaba 945 MB. En una copia se han hecho dos pruebas:

- Borrar las ejecuciones antiguas con `delete_run`, una función de Dagster: se conservan las últimas materializaciones, pero apenas se libera espacio.

- Borrar de `.dagster/history/runs` los archivos de las ejecuciones que no son la última de ningún asset: el historial baja a 295 MB y se conservan las últimas materializaciones, pero se pierde el detalle de esas ejecuciones. No es un método oficial y falta validarlo.
