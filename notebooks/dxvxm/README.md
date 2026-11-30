# Análisis de datos para DxVxM / DxVxD

A fecha de 2026-11-11, en el Excel de la documentación se listan las siguientes fuentes:

1. [Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género](https://estadisticasviolenciagenero.igualdad.gob.es/)

2. [Portal estadístico de Criminalidad](https://estadisticasdecriminalidad.ses.mir.es/publico/portalestadistico/)

3. [Estadística Judicial (Consejo General del Poder Judicial)](https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/)

4. [INEbase](https://www.ine.es/dyngs/INEbase/listaoperaciones.htm)

5. [Dades Obertes Catalunya](https://analisi.transparenciacatalunya.cat/)

6. [Idescat](https://www.idescat.cat/)

7. [Article de premsa a govern.cat](https://govern.cat/salapremsa/notes-premsa/420708/en-el-primer-any-de-funcionament-de-la-usav-s-han-ates-843-casos-de-violencies)

8. La Ciba (Ajuntament de Santa Coloma de Gramenet)

9. [La Justicia en Datos](https://datos.justicia.es/)

10. [Central de Información Económico-Financiera](https://www.hacienda.gob.es/es-ES/CDI/Paginas/centraldeinformacion.aspx)

11. [Instituto Geográfico Nacional](https://api-features.ign.es/)

Nota: estas fuentes no tienen por qué ser las originales, pero son de donde IBOD extrae los datos.

## 2 enfoques principales para los datasets

Hay 2 enfoques principales en cuanto a cómo se descargan y almacenan los datasets.

### Enfoque A: renovar el dataset entero

Básicamente consiste en descargar el dataset entero.

La principal desventaja está en los datasets de gran volumen o los datasets cuyos datos antiguos se borran.

### Enfoque B: acumular los nuevos datos

Básicamente descargamos solo los nuevos datos y los acumulamos.

Es la única forma de guardar datasets cuyos datos antiguos ya no están en la fuente.

La principal desventaja es que hay que ir con cuidado en el momento de actualizar, o podemos acabar añadiendo los mismos datos de forma repetida.

Es imprescindible, a nivel de trazabilidad, que se marque con un *timestamp* cada fila en este tipo de datasets. Así se puede revertir una actualización errónea. Esto se debe hacer tanto si se genera una nueva copia del dataset con los datos antiguos + los nuevos como si se actualiza el archivo que ya se tenía (este comportamiento sería el más típico si se usan bases de datos SQL).

## Algunas conclusiones para cada fuente

### Fuente 1. [Portal Estadístico del Gobierno contra la Violencia de Género]((https://estadisticasviolenciagenero.igualdad.gob.es/))

Este portal funciona con [Saiku](https://saiku.bi/), una capa de gestión por encima de lo que aparenta ser un *data warehouse*.

No ofrece archivos, sino que se debe seleccionar:

- Un ámbito de análisis, que desbloquea unos indicadores y variables para agregar y mostrar los datos.

- Variables de análisis para las columnas.

- Variables de análisis para las filas.

De forma manual, te obliga a descargar, por tanto, un subset (una tabla) basado en los ejes seleccionados, que se puede guardar como CSV o Excel.

Con técnicas de scraping, se puede intentar generar el link de descarga de un subconjunto determinado. Se ha intentado hacer esto y, si bien se ha conseguido el enlace usando las herramientas de desarrollador, este caduca. Se debe descubrir cómo generar ese enlace y conseguirlo sin usar un navegador web.

#### Datasets

Se utilizan de forma activa 5 datasets de esta fuente, más uno que se usó para una visualización permanente.

Datasts usados activamente:

- Feminicidios y huérfanos menores en la pareja o expareja

- Menores víctimas mortales de violencia de género

- Denuncias por violencia en la pareja o expareja

- Órdenes de protección

- Usuarias de ATENPRO

Dataset extra: Servicio 016 (este no se ha analizado en profundidad, solo se han anotado metadatos)

En conjunto, aportan 6 (7 con el dataset extra) indicadores (número de ...).

#### Desagregación territorial

- Todos los datasets permiten descargar los datos por CCAA y provincia. Además, los de órdenes de protección y denuncias también por partidos judiciales.

- IBOD utiliza 2 de estos datasets desagregados solo por CCAA, 1 solo por porvincia, 1 por partido judicial + provincia + CCAA y 1 por provincia + CCAA (y el extra usa el total estatal).

#### Desagregación temporal

- Todos los datasets permiten desagregar por años. Algunos también por meses o trimestres.

- IBOD utiliza desagregación anual para todos los datasets de esta fuente (excepto el extra, que es mensual).

#### Calidad de los datos

- No hay un estándar en cuanto a la nomenclatura de las columnas. Se deben estandarizar.

- Tampoco hay un estándar en cuanto al formato de las columnas típicas. Se debe estandarizar.

#### Formato de descarga

- En las columnas se pone el indicador y en las filas se ponen las desagregaciones. Esto facila el unir los datos entre ellos siguiendo un esquema estándar.

- El caso extra se excluye, porque solo es una tabla. Igualmente, se puede unir en un futuro al resto.

#### Opciones de ingeniería de datos

En un futuro, se pueden unir estos datasets en un solo dataset que contenga todos los indicadores.

- Si se hace en CSV, hay 2 opciones: cada columna es un indicador filtrado con sus desagregaciones, o las filas de desagregaciones tendrán muchos NaNs.

- Si se hiciera con SQL, sería trivial hacer joins entre las diferentes tablas, habiendo estandarizado las columnas comunes.
___
### Fuente 2: [Portal estadístico de Criminalidad](https://estadisticasdecriminalidad.ses.mir.es/publico/portalestadistico/)

Este portal ofrece datasets bastante completos.

Los datasets, usando un navegador web, se pueden descargar enteros o filtrados.

Además, hay enlaces que permiten descargar el CSV completo. No hay garantías de que el enlace sea permanente, aunque tampoco parece que caduque.

- ChatGPT saca fácilmente el enlace al CSV cuando se le proporciona el enlace normal del navegador a un dataset en concreto.

Aunque por ahora solo se utilizan dos datasets, contiene otros interesantes que se podrían explorar.

Los datos se puden desagregar por CCAA y año, entre otros.

#### Desagregación territorial

Ambos datasets se utilizan con la desagregación en CCAA, y además el de hechos esclarecidos en provincias.

- La descarga es por CCAA para las victimizaciones y por provincia para los hechos. Se podrían descargar ambos por provincia, pero el de victimizaciones ya es muy grande como para descargar más datos si no es necesario.

#### Notas metodológicas

Ambos datasets tienen notas metodológicas. Si se consulta una selección de datos, abajo del todo, aparecen las notas (no parece que los asteriscos marquen ningún item en específico en la tabla).

- Victimizaciones por tipología penal:

(*) Se computan datos provenientes de la Policía Nacional, Guardia Civil, policías autonómicas, a excepción de la Ertzaintza, y policías locales que proporcionan datos al Sistema Estadístico de Criminalidad. No se incluyen datos de los Mossos d'Esquadra de homicidios dolosos / asesinatos consumados a partir de 2020 se encuentran incluidos. No se incluyen datos de los Mossos d'Esquadra de robos con fuerza o con violencia/intimidación en domicilios y establecimientos, ni de robos con violencia/intimidación en vía pública hasta el 2019 a partir de 2020 se encuentran incluidos. No se incluyen datos de los Mossos d'Esquadra hasta 2014 a partir de 2015 los Mossos d'Esquadra aportan datos de esta tipología delictiva.

(**) En agresiones sexuales con/sin penetración se computan agresiones sexuales con/sin penetración y abusos sexuales con/sin penetración.

- Hechos esclarecidos contra la libertad sexual:

(*) Se computan datos provenientes de la Policía Nacional, Guardia Civil, Policía Foral de Navarra y policías locales que proporcionan datos al Sistema Estadístico de Criminalidad en toda la serie histórica.
Los datos de la Ertzaintza se incluyen a partir del año 2019, y los datos de los Mossos d'Esquadra, se incluyen a partir de 2020.
Con respecto a la tipología delictiva de estafas informáticas, no se incluyen datos de los Mossos d'Esquadra ni Ertzaintza hasta 2014 a partir de 2015 están incluidos los datos de todos los cuerpos
policiales.

(**) En agresiones sexuales con/sin penetración se computan agresiones sexuales con/sin penetración y abusos sexuales con/sin penetración.

ChatGPT es el que me ha dado el aviso de la existencia de estas notas:

```
Hay una nota metodológica en la tabla que conviene no pasar por alto.

Los datos de Cataluña tienen particularidades relacionadas con la incorporación de los Mossos d'Esquadra al Sistema Estadístico de Criminalidad:

No se incluyen datos de Mossos d'Esquadra hasta 2014.

A partir de 2015 se incorporan datos para determinadas tipologías.

Para algunas categorías, como homicidios consumados y determinados robos, hay cambios de cobertura en 2020.

Esto puede afectar a las comparaciones temporales de Cataluña y generar rupturas estadísticas que no necesariamente reflejan cambios reales en la criminalidad.
```
___
### Fuente 3: [Consejo General del Poder Judicial](https://www.poderjudicial.es/cgpj/es/Temas/Estadistica-Judicial/)

Anteriormente se usaba como fuente la página de [Estadística Judicial](https://www.poderjudicial.es/cgpj/es/Temas/Estadistica-Judicial/#). Esta tiene serios inconvenientes:

- Los datos se proporcionan en diversos archivos PDF y Excel, que se deben descargar uno a uno. Cada año el formato del link y del nombre del archivo cambia.

- Hasta ahora, se buscaban unos valores en concreto en estos archivos. Se ha comprobado que para los Excels el valor siempre está en el mismo sitio (teniendo el Excel, se saca automáticamente el valor de interés).

Se propone utilizar en su lugar la [BBDD ESTADISTICA JUDICIAL (PC-AXIS)](https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/). Ofrece claras ventajas:

- Hay unas tablas que se van actualizando cada año. A pesar de no tener API, se pueden conseguir los datos mediante scraping.

- Hay una gran variedad de indicadores que comparten la desagregación territorial.

La principal desentaja de usar la BBDD es que la actualización es anual.

#### Datasets e indicadores

Se utilizan de forma activa 2 datasets de esta fuente, más uno cuyos datos no se actualizan desde 2023 (y que probablemente se empiece a sacar de otra fuente).

Datasts usados activamente:

- Forma de terminación de los procedimientos

- Delitos contra la libertad e indemnidad sexual

Dataset extra: Órganos Judiciales unipersonales constituidos

#### Desagregación territorial

- Ambos datasets permiten descargar los datos por CCAA, provincia, partido judicial y órgano judicial. La mayoría del resto de tablas de esta fuente permiten estas desagregaciones, y los elementos están estandarizados.

- En IBOD se propone no utilizar la desagregación por órganos judiciales.

#### Desagregación temporal

- En la BBDD la actualización y la desagregación son anuales. En los Excels, trimestrales.

- IBOD utiliza desagregación anual para estos datasets.

#### Calidad de los datos

- Prácticamente todas las tablas tienen 4 variables, dos de ellas siendo el año y la desagregación territorial, iguales en estos diferentes datasets.

#### Formato de descarga

- Delimitado por tabulador sin encabezado para mayor compatibilidad.

#### Opciones de ingeniería de datos

En un futuro, se pueden unir estos datasets en un solo dataset que contenga todos los indicadores.

- Si se hace en CSV, hay 2 opciones: cada columna es un indicador filtrado con sus desagregaciones, o las filas de desagregaciones tendrán muchos NaNs.

- Si se hiciera con SQL, sería trivial hacer joins entre las diferentes tablas, habiendo estandarizado las columnas comunes.
___
### Fuente 4: [INEbase](https://www.ine.es/dyngs/INEbase/listaoperaciones.htm)

Es la plataforma digital del Instituto Nacional de Estadística (INE), y una de las plataformas de datos abiertos más relevante del estado.

- La plataforma es muy sofisticada y ChatGPT usualmente es capaz de generar código que descargue datos de aquí a través de la API.

- Un dataset de esta fuente se documentaba hasta ahora como procedente de la Plataforma de datos abiertos del Gobierno de España: [datos.gob.es](https://datos.gob.es/es/). Es preferible directamente nombrar al INE, pues son los propietarios de los datos y los que los proporcionan.

Ofrece una [API JSON](https://www.ine.es/dyngs/DAB/index.htm?cid=1099) bien documentada, con funciones para explorar el catálogo de datos y las tablas.

Se emplean dos datasets del INEBase

- Victimizaciones de sexo femenino de 16 años o más de edad que han sufrido violencia sexual fuera del ámbito de la pareja.

    - Este se consigue descargando diversas series anuales y juntándolas.

- Población residente por fecha, sexo y edad.

    - Para este dataset se descarga por un lado el total para todas las edades y por otro lado los años entre 0 y 17, que luego se suman en los menores de edad.

    - El volumen de este dataset ha llevado a guardarlo como un registro: cada año se descargarán solamente los datos nuevos, y se juntarán con los datos guardados por IBOD.

    - Se ha analizado también el dataset de relación de municipios y provincias, para ver diferencias con el IGN. Se concluye que:

        - Se usarán los nombres del IGN porque no contienen comas.

        - Los códigos de provincia y CCAA se pueden unir fácilmente, pero se deben ignorar algunos casos particulares (como agregaciones o territorios fuera de provincias o CCAA).

        - Los municipios son más problemáticos y la unión se deberá hacer con cautela cuando sea necesaria.

#### Calidad de los datos

- Los datos están bien documentados.

- Las columnas están completamente estandarizadas y se reutilizan en los múltiples datasets.

- No se han encontrado NaNs.

___
### Fuente 5: [Dades Obertes Catalunya]((https://analisi.transparenciacatalunya.cat/))

es muy sofisticado. Permite exportar un dataset entero a partir de un enlace permanente y tiene API pública.

Este portal está construido con [Socrata](https://dev.socrata.com/).

- Utilizando el paquete de Python requests, se pueden codificar queries SQL en un enlace, para hacer una consulta compleja de forma sencilla.

- La interfaz web también permite ejecutar consultar y ver la tabla conforme se va filtrando.

La extensión territorial de algunos datasets de esta fuente es España, pero la mayoría es de Cataluña.

#### Datasets

Se utilizan de forma activa 5 datasets de esta fuente, más 2 que se están estudiando como posibilidades.

Datasts usados activamente:

- Atencions dels Serveis i oficines d'informació i atenció a les dones i Oficines de l’Institut Català de les Dones

- Línia d'atenció contra la violència masclista 900 900 120

- Fets denúncies i tractaments de condemna per violència masclista 

- Violència masclista en l'àmbit social i comunitari 

- Pressupostos aprovats de la Generalitat de Catalunya

Datasets que quizás se añadan:

- Àrees bàsiques policials

- Partits judicials d’Espanya

#### Calidad de datos

A veces se compromete: IBOD tiene registros de datos que ya no se encuentran en la fuente. Varios de estos datasets se tendrán que guardar como registros (registros del SIAD, de llamadas y presupuestos).

___
### Fuente 6: [Idescat](https://www.idescat.cat/)

Solo se utiliza para el dataset de población de Cataluña.

- ¿Se podría utilizar el del INE en su lugar?

    - Probablemente, aunque:

        - El del Idescat permite desagregar por ámbitos territoriales, comarcas y municipios (esos datos no se han intentado descargar de otra forma).

        - Habría que ver si las cifras encajan.

        - Habría que ver si es muy diferente la frecuencia de actualización de la fuente.

Se ha analizado y comparado con el del INEBase (para la desagregación por provincias) y se ha visto un error menor al 0,5% para el año 2025.

Se emplea igualmente el dataset del Idescat porque así ya estará la base hecha por si más adelante se descarga desagregando por ámbitos, comarcas o municipios.

___
### Fuente 7: [Article de premsa a govern.cat](https://govern.cat/salapremsa/notes-premsa/420708/en-el-primer-any-de-funcionament-de-la-usav-s-han-ates-843-casos-de-violencies)

Esta fuente es un artículo que contiene algunos datos en tablas. No se actualiza.

- No se analiza ni automatiza.


___
### Fuente 8: La Ciba (Ajuntament de Santa Coloma de Gramenet)

Estos datos se envían a IBOD, por lo que no tienen por qué ser públicos.

En según qué ocasiones, es necesario anonimizar los datasets.

- Pendiente de análisis
___
### Fuente 9: [La Justicia en Datos](https://datos.justicia.es/)

Actualmente en desuso.

Había un dataset documentado de esta fuente, pero no se encuentra. Es el dataset de partidos judiciales.

- Se propone usar uno de Dades Obertes Catalunya en su lugar.

___
### Fuente 10: [Central de Información Económico-Financiera](https://www.hacienda.gob.es/es-ES/CDI/Paginas/centraldeinformacion.aspx)

Se utilizan solamente los datos de presupuestos por ente (particularmente, para los entes relacionados con igualdad de género y con deportes.)

Si bien existe el [portal ARES](https://buscadorcdi.gob.es/AresPortal/), que parece sofisticado, no se ha conseguido encontrar los presupuestos por ente en este portal.

En cuanto a la descarga manual, se documentaban dos formas de descargarlo:

- 1. Para todas las comunidades desde el portal de Hacienda

    - En este caso, la calidad de los datos es muy mala. Pocas CCAA tienen datos cada año.
    
    - Además, las instrucciones no se han completado, porque no se sabe cómo conseguir los presupuestos de deporte (¿qué parejas CCAA - ente hay que usar?).

- 2. Buscando el dato de cada CCAA por separado.

    - Este método aprece el único viable por que lo respecta a la calidad de los datos.

Se ha decidio que la descarga no se va a trabajar, porque habría que emplear mucho tiempo en comparación a los datasets uniformes.

- Para este caso, se empleará una plantilla que el usuario rellenará con los nuevos datos de cada CCAA, y se sumarán al registro y transformarán.

___
### Fuente 11: [Instituto Geográfico Nacional](https://api-features.ign.es/)

Se propone como fuente de verdad para las geometrías de las CCAA, provincias y municpios de España (en 1 dataset).

Permite descargar los datos a través de API.

___
### Fuente 12: [Intituto de las Mujeres](https://www.inmujeres.gob.es/elInstituto/queHacemos/memoria/home.htm)

Solamente se extrae un valor cada año del archivo PDF "Memoria de actividades". No se automatiza ni analiza, pero se documenta en el Excel.

- No se va a automatizar porque no aportaría nada (es solo descargar el PDF, buscar un valor y añadirlo al dataset y a su visualización).

La única visualización en la que se emplea: [3.1. de España](https://app.flourish.studio/visualisation/1222335/edit).