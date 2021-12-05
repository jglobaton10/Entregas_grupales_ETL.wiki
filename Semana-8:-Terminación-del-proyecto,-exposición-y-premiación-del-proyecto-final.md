# Entregable 1 Diagrama definitivo del Modelo Multidimensional
A continuación se presenta el modelo multidimensional final propuesto para el análisis. 

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/ModeloFinal.PNG)

- Las fuentes de datos manejadas en este proyecto son los archivos entregados por el cliente con información de vuelos y aeropuertos, la información del PIB de Colombia de los años 2010 a 2019, y la información de aeropuertos del mundo de las bases de datos de la Aerocivil
- Se propone el manejo de historia en las dimensiones de DimAeropuertosy DimInformación PIB.
- Se incluye la información de aeropuertos del mundo proveniente de las bases de datos de la Aerocivil.
- Para la dimensión DimAeropuertos se incluyen los atributos de "Ubicación" el cual toma los valores de "Nacional" o "Internacional", y el de Pais correspondiente a cada aeropuerto. Para los aeropuertos incluidos a través de la base de datos de la Aerocivil, los atributos incluidos son Sigla, Nombre, Municipio, Pais y Ubicación, los demás tendrán valor NULL
- Las demás dimensiones, así como las tabla de hechos permanecen constantes frente a las entregas anterioires
 

# Entregable 2

## Código ETL 

El ajuste realizado al ETL permite integrar la nueva fuente de información relacionada con los aeropuertos del mundo proveniente de las bases de datos de la Aerocivil. A dichos datos se les asigna el año de información 2013, esto con el fin de, mediante el manejo de historia, reemplazar los aeropuertos nacionales incluidos en la información suministrada por el cliente. Para loa aeropuertos del mundo no se crean dimensiones nuevas, sino que se hace uso de la estructura de la dimensión DimAeropuertos.A continuación se encuentra el link al notebook de Jupyter con el proceso final del ETL realizado, haciendo uso de las máquinas virtuales dadas por la Universidad, conectando pyspark con la base de datos de sql server

### [Link al Notebook con el ETL Final](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/ETLModeloFinal.ipynb)



## Análisis 1: Variación entre infraestructura de aeropuertos y número de vuelos (Tablero de control)
### [Link al tablero de control](https://app.powerbi.com/view?r=eyJrIjoiZDNkMTY0YTMtZDYzOS00ODZjLWFhOWYtMWQ1ZDE0ZjRlNGI5IiwidCI6IjQ0ODhlODRkLWI3NjMtNDUzOC1hY2EyLWU1ZTEwNGNlNTI0NiIsImMiOjN9&pageName=ReportSection)

Actores beneficiados con  los análisis: Aerolíneas 

Análisis que es posible realizar con este tablero:
- Viariación entre infraestructura  e indicadores de número de vuelos, # pasajeros, % de sillas vacías y % sillas no utilizadas
- Análisis por departamento de indicadores de número de vuelos,  # pasajeros, % de sillas vacías y % sillas no utilizadas

Acciones o decisiones que pueden tomar esos actores con los análisis
- Decisiones respecto a al tipo de equipo que la aerolínea envía a un determinado a aeropuerto, su carga a bordo ofertada y su número de pasajeros.  
- Utilización de estrategías de sobrecosto sobre número de pasajeros y carga ofertada.   


![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/tablero_L_1.PNG)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/tablero_L_2.PNG)

## Análisis # 2. Coberturas por aerolínea desde cada país
[Link al tablero Web](https://app.powerbi.com/view?r=eyJrIjoiNzZmMzk2MDYtYzBmMy00NjUxLTliNTctOWVlN2JhN2M5YTAzIiwidCI6ImZhYmQwNDdjLWZmNDgtNDkyYS04YmJiLThmOThiOWZiOWNjYSIsImMiOjR9)
[Link al tablero de control 2](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Tablero%20nuevo%20an%C3%A1lisis.pbix)

Actores beneficiados con los análisis: Principalmente las aerolíneas a nivel mundial

Análisis que es posible realizar con este tablero:
* Participación de mercado general de la aerolínea en los vuelos que salen del país en cantidad de pasajeros transportados
* Participación de mercado de la aerolínea hacia un país específico en cantidad de pasajeros transportados
* Cantidad total de pasajeros transportados vs cantidad de sillas ofertadas
* Cantidad de carga total ofertada vs cantidad de carga a bordo

Acciones o decisiones que pueden tomar esos actores con los análisis
* Eliminar rutas que no están siendo rentables debido a la cantidad de pasajeros que se están transportando
* Enviar más vuelos a países con mayor demanda de pasajeros
* Abrir nuevas rutas a países en donde actualmente no hay cobertura por parte de la aerolínea

![Participación de mercado general desde un país hacia los diferentes destinos](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Imagen%20Tablero%20Nuevo%20An%C3%A1lisis%201.png)

![Participación de mercado hacia un destino en específico](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Imagen%20Tablero%20Nuevo%20An%C3%A1lisis%202.png)

## Análisis # 3

El análisis OLAP teniendo en cuenta la fuente externa se puede descargar en el siguiente [enlace](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CUBO_DATOSEXTERNOS_PIB.xlsx)

El cubo de realizó en Visual Studio donde se puede observar la tabla de hechos y las dimensiones

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/cuboolap.PNG)

Actores beneficiados con  los análisis: Entes gubernamentales como la secretaria de planeación y desarrollo de los departamentos ,el ministerio de transporte e Infraestructura Visible ya que están interesados en relacionar la infraestructura aeroportuaria con otros factores de la economía y desarrollo económico de país

Análisis que se pueden realizar con el análisis OLAP:

* Observar la variación del PIB de un determinado departamento en los años 2015,2016,2017 y 2018
* Observar la variación del número de pasajeros y variación de carga a bordo por el total de aeropuertos del departamento a través del tiempo
* Observar la variación del número de vuelos por departamento
* Observar la variación de las anteriores características de acuerdo con las variaciones en la infraestructura aeroportuaria de los departamentos: Longitud y ancho de la pista

Acciones o decisiones que pueden tomar esos actores con los análisis:

* Analizar el impacto que tiene los cambios en la infraestructura aeroportuaria del departamento en el PIB del mismo
* Realizar una inversión o por el contrario disminuir la longitud y ancho de pista de acuerdo al comportamiento del PIB anual y las respectivas medidas de variación anteriormente presentadas

Análisis OLAP anterior

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboanteriorPIB.PNG)

Análisis OLAP actualizado

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboactualPIB.PNG)

# Entregable 3. 

## Parte 1: Diagrama de arquitectura de componentes

El diagrama de arquitectura de los componentes del proyecto presentado a continuación es una modificación de la arquitectura comercial de Oracle

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Infraestructura.PNG)

El anterior diagrama muestra la conversión de fuentes dadas directamente por Infraestructura Visible y fuentes externas como la información del Producto Interno Bruto proporcionada por el DANE, con el propósito de obtener información útil para los usuarios finales.
Los componentes de la arquitectura son:

1.  Entrada de los datos: En este proyecto se tienen en cuenta las fuentes internas proporcionadas por Infraestructura Visible (Vuelos, Aeropuertos y Centros Poblados) y la fuente externa que está relacionada con la información proporcionada por el DANE sobre el PIB.

2. ETL: Las  fuentes internas y externas anteriormente mencionadas deben ser extraídas y luego transformados, de acuerdo con las necesidades de la organización para finalmente ser cargados en un lugar para su posterior uso.

3. Almacenamiento de los datos: La información extraída y transformada, finalmente se carga en bodega de datos (Data Warehouse) o el Data Marts 
4. Analítica: Se usa la información contenida en la bodega de datos para realizar análisis de tipo descriptivo y proporcionar información de interés a Infraestructura Visible

5. Visualización: En este quinto componente el propósito es entregar al usuario final herramientas encargadas de suministrar información de interés que apoyen a la toma de decisiones. Como resultado se entrega tableros de control y un cubo OLAP.

Todos los componentes anteriores fueron realizados durante el proyecto donde la entrega final tanto del ETL como de los tableros de control y cubo OLAP se presenta en la entrega de esta semana.

## Parte 2. Metodología propuesta
La metodología propuesta se puede apreciar en la figura a continuación. Esta se diseñó a partir de la metodología del grupo
Kimball e incorpora elementos de la metodología CRIPS-DM y del desarrollo ágil.

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/Capture.PNG)

- Entendimiento del negocio: Se recolecta información del negocio en especial de lo que hace, las dependencias que lo
conforman y los sistemas que lo integran.
   - Entregables: Análisis de requerimientos y entrevistas con expertos de negocio.
 
- Entendimiento de los datos: Se estudian a profundidad los sistemas que conforman la organización, el flujo de los datos,
los métodos de recolección y la data que se tiene almacenada. Además, se busca comprender los datos con los que se
cuenta en el momento, su calidad y especificaciones.
  - Entregables: Perfilamiento de los datos.

- Planeación: Reuniones con los miembros del equipo para determinar las acciones que se van a  tomar en relación con el desarrollo de los entregables semanales del proyecto. Hay entre las fases de diseño y esta fase. 
  - Entregables: Lista de asignaciones con fecha y persona a cargo. 

- Diseño de modelos: Se genera el diseño de la base de datos que se va a cargar en sql server o mysql. 
  - Entregable: Diagrama entidad relación de la base de datos.
- Diseño del proceso ETL: Se genera el diagrama que describe en que orden se va aejecutar el proceso ETL.
  - Entregables: Diagrama de ETL. 

- Implementación: Se genera el script de generación de tablas de la base de datos y se ejecuta en sql server o mysql de acurdo a la decisión del equipo. Se crea el  proceso ETL en pyspark basado en el diagrama de ETL.
 - Entregables:
   - Archivo .sql que permita generar la base de datos y popularla. 
   - Notebook con el proceso de ETL que permita popular la base de datos.  

- Diseño de Dashboards y Diseño de análisis OLAP: Se generan mockups de análisis que se van a implementar con los elementos gráficos y funcionalidades que se van a incorporar en estos mismos. 
  - Mockups de tableros y análisis OLAP.
- Implementación (Dashboards y OLAP): Se implementan los tableros de control en PowerBI y los análisis OLAP en excel.  
  - Entregables:
    - Archivo excel con el análisis emplementado. 
    - Archivo .pbix con el tablero de control.
- Despliegue: En caso de tener una licencia de powerbi pro, se sube el tablero a un espacio de trabajo en la nube y luego se despliega en la web.  
  - Entregables: Link en dónde se puede consultar el tablero. 

# Entregable 4. Video

Video de máximo 5 minutos para una junta directiva mostrando el uso de los análisis realizados, los actores beneficiados con los análisis y las acciones o decisiones que pueden tomar esos actores con los análisis.Publicación en el padlet respectivo.
https://www.youtube.com/watch?v=hKQepsMQAoA

# Entregable 5. Evaluación de otro grupo

Evaluación del video de otro grupo y su publicación en el padlet respectivo. La evaluación debe incluir comentarios y calificación asociados a los siguientes criterios.

(80%) Claridad de los análisis realizados, los actores beneficiados con los análisis y las acciones o decisiones que pueden tomar esos actores con los análisis.

Se realiza la evaluación del análisis al grupo 4

## Primer análisis: Comportamiento de vuelos internacionales en Colombia
* Actores beneficiados: El análisis que se puede ver en el video es de interés para el actor identificado, en este caso las aerolíneas. Sería útil para el video que en la introducción se mencionara de manera explícita el actor beneficiado, pues actualmente está implícito en el discurso.
* Claridad de los análisis realizados: El gráfico de árbol permite evidenciar fácilmente los tamaños relativos de cada país, sin embargo, visualmente no es claro sobre qué medida se está realizando la comparación de los países en este objeto. Del mismo se recomienda especificar con relación al promedio, la medida de tiempo sobre el cual se está definiendo este indicador. En relación con los análisis de pasajeros y carga entrante, sería de gran utilidad explicar la forma en la cual éstos aportan al análisis. 
* Decisiones a tomar: El análisis es coherente con las propuestas de decisiones que espera que los actores tomen. 

## Segundo análisis: Cobertura y comportamiento de aeropuertos en Colombia
* Actores beneficiados: Se puede identificar con claridad el actor beneficiado y la razón por la cual le puede interesar este análisis.
* Claridad de los análisis: El gráfico de cascada es un elemento clave que permite identificar la variación de condiciones de infraestructura a través del tiempo. Cabe destacar que para lograr este propósito, el orden de los años debe mostrarse de manera cronológica buscando así que las variaciones presentadas se analicen con la evolución en el tiempo. Se sugiere revisar el orden de los años en el análisis. Nuevamente en relación a los KPI's es importante incluir la medida de tiempo a la cual se refiere. Finalmente, el mapa y la segmentación por colores permite visualmente hacer un análisis rápido diferenciando la cantidad de aeropuertos los distintos departamentos. Se sugiere revisar los datos en la construcción del objetivo pues es probable que el dato de 140 aeropuertos en Casanare esté alineado al número de registro en la base y no a la cantidad de aeropuerto real en el departamento.
* Decisiones a tomar: Se evidencia una descripción detallada de la información que contiene el tablero, sin embargo es importante precisar las decisiones que se pueden tomar con este análisis pues no se hacen evidentes en la explicación y en la visualización.


## Tercer análisis: Cobertura de aeorpeurtos y comercio exterior en Colombia

* Actores beneficiados: Mencionan los actores interesados en este análisis y la utilidad tiene para ellos.
* Claridad de los análisis: La idea del análisis es interesante y diferente, sin embargo los gráficos empleados no dejan ver con claridad el análisis propuesto. Se maneja gran cantidad de información en el mismo gráfico y por ejemplo el tipo de aeropuerto es una variable incluida en los filtros, lo cual podría optimizarse y desvincularlo del gráfico para hacerlo más sencillo. En relación a los indicadores el objetivo que persiguen de dar información sobre la cantidad promedio de exportaciones y el PIB promedio aportan de manera importante al análisis, sin embargo, valdría la pena aclarar cómo se definieron los objetivos y analizar si los cumplimientos de 3.200% guardan coherencia con la realidad. No es clara la finalidad de mostrar el número de vuelos con el análisis propuesto. 
* Decisiones a tomar: es clara la decisión que se puede tomar con el análisis.

(20%) Lenguaje utilizado, calidad de las imágenes y del sonido

* La distribución general y la paleta de colores son visualmente agradables. Los KPI'se ubican cercanos a la esquina superior izquierda, lo cual sigue el estándar de recomendaciones para el diseño de dashboards. Se puede evidenciar storytelling.
* El lenguaje utilizado fue claro y sencillo. Acompañó la explicación para lograr entender los objetivos del análisis y explicación de cada elemento. El dominio y manejo de cada análisis fue adecuado para la presentación del video.
* Se sugiere revisar la calidad del sonido pues se dificulta mucho sobre todo en la primera parte del video comprender con claridad al locutor. 
* La calidad de las imágenes es óptima.

Calificación asignada: Excelente trabajo

## Retroalimentación en Padlet
La retroalimentación queda en el Padlet: Propestas de proyecto grupo D, tal como se muestra en la imagen a continuación.
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Semana%208/Retroalimentaci%C3%B3n%204.PNG)