## Adaptación del  tablero de control previo

El tablero de control generado se puede consultar en el siguiente [Link ](https://app.powerbi.com/view?r=eyJrIjoiOGQxNTllY2QtNThlNS00NDA2LTk1YzktMDc2ZTEyNGY2MzM0IiwidCI6IjQ0ODhlODRkLWI3NjMtNDUzOC1hY2EyLWU1ZTEwNGNlNTI0NiIsImMiOjN9&pageName=ReportSection)

El principal cambio en esta entrega corresponde a las fuentes de datos utilizadas. En este caso se utiliza la nueva base de datos generada a partir del uso del etl  con historia tal como se muestra en las imágenes a continuación. Además, en términos de funcionalidades el nuevo tablero cuenta con un botón de reset (esquina superior izquierda) que permite llevar al tablero a su versión original.  

### Dimensiones 

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/bloque%202%20semana%206/dimensiones.png)

### Dimensión con historia 
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/bloque%202%20semana%206/aeropuerto%20hist.png)

### Fact table vuelos 
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/bloque%202%20semana%206/vuelos.png)


### Tableros de control de entregas previas 


![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/bloque%202%20semana%206/Anterior.png)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/bloque%202%20semana%206/Dashboard%20Adaptado.png)

## Adaptación del análisis OLAP previo

El análisis OLAP actualizado se puede descargar en el siguiente [Link](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/OLAP_VERSION_DOS.xlsx)

Inicialmente el análisis OLAP se encontraba de la siguiente manera:

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboOlapAnterior.PNG)

Los cambios realizados fueron los siguientes:

1. Fuente de datos: Se usa la nueva de base proporcionada a la cual se le realiza la limpieza de datos (ya mencionado anteriormente), un proceso de ETL y a partir de este, se sube a Microsoft SQL Server Management el script donde se encuentra la creación y la inserción de información tanto de las dimensiones como de la tabla de hechos. Posteriormente en Microsoft Visual Studio se crea el cubo OLAP como se observa en la siguiente imagen:

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/ModeloVisual.png)

En la parte izquierda de la imagen se observa la tabla de hechos y las dimensiones utilizadas para el análisis

2. En el análisis OLAP actualizado se crean tres hojas, para responder las siguientes preguntas:

* La cantidad de pasajeros salientes y entrantes a través del tiempo por departamentos de Colombia:

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboOlapNuevoPasajeros.PNG)

Como se observa en la imagen ya se cuenta con gráficos y filtros donde el usuario puede elegir la empresa, departamento, año y mes de interés, dando como resultado el nombre del aeropuerto de origen y/o destino, el número de sillas disponibles, el número de pasajeros y el porcentaje de sillas ocupadas. 

* La cantidad de carga aérea saliente y entrante a través del tiempo por departamentos de Colombia

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboOlapNuevoCarga.PNG)

De igual manera se puede filtrar por la empresa, departamento, año y mes de interés, dando como resultado el nombre del aeropuerto de origen y/o destino, el total de carga, la carga a bordo y el porcentaje de carga a bordo.

* Comparar el comportamiento de los vuelos en un rango de fechas y para un aeropuerto seleccionado

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CuboOlapNuevoVuelos.PNG)

En este análisis se puede filtrar por el nombre del aeropuerto y el mes, dando como resultado el número de vuelos por año para el aeropuerto elegido

## Nuevo análisis en  Tablero de Control

El Tablero de control se puede encontrar en el siguiente enlace:
[Tablero de control](https://app.powerbi.com/view?r=eyJrIjoiNzYzNDQ0MDQtOWQ2Zi00MTllLTk4ODctNWJjNjczZWU3YjRkIiwidCI6ImZhYmQwNDdjLWZmNDgtNDkyYS04YmJiLThmOThiOWZiOWNjYSIsImMiOjR9)

En este análisis está dirigido a las aerolíneas y busca evidenciar cómo influyeron los cambios en infraestructura y las decisiones tomadas por la aerolínea a través de ese mismo periodo de tiempo a nivel de aviones en los indicadores de aprovechamiento de sillas, carga y ocupación de vuelos.

[Vista general del análisi](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Infraestructura%20visible%20-%20Tablero%20de%20Control%20Nuevo%20An%C3%A1lisis%201.png)

[Vista con filtro aerolinea](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Infraestructura%20visible%20-%20Tablero%20de%20Control%20Nuevo%20An%C3%A1lisis%202.png)


