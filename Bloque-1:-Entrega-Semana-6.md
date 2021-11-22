# ETL con historia

## Perfilamiento base de datos Aeropuertos
1. Los valores nulos en las columnas IATA, propietario, pbmo, resolución y explotador fueron reemplazados con el valor no-especificado. 
2.  Se elimina los registrados duplicados para el aeropuerto con sigla CUC.

## Perfilamiento base de datos Vuelos
1. Se eliminan 173 registros correspondientes a vuelos con mismo origen y destino
2. Existen 44.211 registros en donde la cantidad de sillas es 0 y la cantidad de pasajeros es mayor a 0. Estos registros fueros reemplazados de tal manera que la cantidad de sillas sea igual a la cantidad de pasajeros
3. Del mismo modo con la carga ofrecida tenemos 30.989 registros con oferta 0 y carga a bordo mayor a 0.Estos registros fueros reemplazados de tal manera que la carga ofertada sea igual a la carga a bordo
4. La columna relacionada con el tipo  de tráfico solo se encuentran con registros de tipo nacional
5. No se encuentran valores duplicados

## Diagrama del modelo multidimensional propuesto

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ModeloFinal/Diagrama.png)

El diagrama propuesto se basa en una única tabla de hechos con la información agregada a nivel año mes de los vuelos registrados por empresa, tipo de vuelo, tipo de tráfico, tipo de equipo, e información de aeropuerto de origen y destino.

Luego de la revisión de los modelos multidimensionales propuestos en etapas anteriores, y con base en la retroalimentación recibida, se seleccionó un modelo con una única tabla de hechos, y se transformó la información de los aeropuertos en una única dimensión, con todas las características contenidas en el archivo de aeropuertos, adicionando el manejo de historia 

## Scripts de la creación de tablas

creacion_tablas='\
CREATE TABLE IF NOT EXISTS DimFecha\
(\
    IDFecha INT NOT NULL,\
    Año CHARACTER(4),\
    Mes CHARACTER(2),\
    PRIMARY KEY(IDFecha)\
);\
\
CREATE TABLE IF NOT EXISTS DimTipo_Equipo\
(\
    IDEquipo INT NOT NULL,\
    NombreEquipo CHARACTER(4),\
    PRIMARY KEY(IDEquipo)\
);\
\
CREATE TABLE IF NOT EXISTS DimTipoVuelo\
(\
    IDTipoVuelo INT NOT NULL,\
    CodigoVuelo CHARACTER(1),\
    TipoVuelo CHARACTER(10),\
    PRIMARY KEY(IDTipoVuelo)\
);\
\
CREATE TABLE IF NOT EXISTS DimTipo_Trafico\
(\
    IDTipoTrafico INT NOT NULL,\
    Codigo_Trafico CHARACTER(1),\
    Descripcion CHARACTER(10),\
    PRIMARY KEY(IDTipoTrafico)\
);\
\
CREATE TABLE IF NOT EXISTS DimEmpresaTransportadora\
(\
    IDEmpresa INT NOT NULL,\
    NombreEmpresa CHARACTER(50),\
    PRIMARY KEY(IDEmpresa)\
);\
\
CREATE TABLE IF NOT EXISTS FactVuelos\
(\
    ID INT NOT NULL,\
    IDFecha INT,\
    IDEquipo INT,\
    IDAeropuertoOrigen INT,\
    IDAeropuertoDestino INT,\
    IDTipoVuelo INT,\
    IDTipoTrafico INT,\
    IDEmpresa INT,\
    Vuelos INT,\
    Pasajeros INT,\
    CargaBordo INT,\
    TotalSillas INT,\
    TotalCarga INT,\
    PRIMARY KEY(ID)\
);\
\
CREATE TABLE IF NOT EXISTS DimAeropuertoHistoria\
(\
    IDAeropuerto INT NOT NULL,\
    Sigla CHARACTER(3),\
    IATA CHARACTER(3),\
    NombreAeropuerto CHARACTER(50),\
    Categoria CHARACTER(50),\
    Latitud DOUBLE,\
    Longitud DOUBLE,\
    Municipio  CHARACTER(50),\
    Departamento CHARACTER(50),\
    Propietario CHARACTER(50),\
    Explotador CHARACTER(50),\
    LongitudPista INT,\
    AnchoPista INT,\
    PBMO CHARACTER(50),\
    Elevacion INT,\
    Resolucion CHARACTER(50),\
    Clase CHARACTER(50),\
    Tipo CHARACTER(50),\
    GCD_Municipio CHARACTER(50),\
    GCD_Departamento CHARACTER(50),\
    FechaInicioVigencia DATE,\
    FechaFinVigencia DATE,\
    VersionDelRegistro CHARACTER(1),\
    Anio INT,\
    PRIMARY KEY(IDAeropuerto)\
);'

## Proceso ETL

Para el manejo de la historia en la información del ancho de pista, longitud de pista y tipo de aeropuerto se hace uso del manejo tipo 2, ya que se requiere tener la información histórica de los cambios, por lo que el tipo 1 no es recomendable, y al analizar  se entiende que los cambios en infraestrucutra de los aeropuertos no es un proceso que se lleve a cabo de manera tan recurrente, máximo una vez al año, y por la cantidad de aeropuertos de la base de datos del país, la tasa de crecimiento de esta dimensión no es tan grande, por lo que la cantidad de filas de esta dimensión no será elevada.

### Descripción del proceso ETL

Se crea la base de datos en el ambiente de Coursera labs y se valida su creación
 
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL1.png)

En la base de datos nueva se crean las tablas que se usarán en el modelo multidimensional
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL2.png)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL3.png)

Se valida al creación de las tablas, se importa la información de los archivos luego de hacer las transformaciones definidas

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL4.png)

creación de la dimensión FechaMes
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL5.png)

creación de la dimensión TipoVuelo
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL6.png)

creación de la información TipoTrafico
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL7.png)

creación de la información EmpresaTransportadora
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL8.png)

creación de la información TipoEquipo
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL9.png)

Para el manejo de historia de la información de aeropuertos, se divide la información en 3 data frames, uno por cada año de historia, para simular la carga incremental de información. Para la creación de la dimensión haciendo uso de la metodología tipo 2 se crea la función "actualizar_historia_aeropuertos", que recibe como único parámetro el archivo con la nueva información a cargar. Esta función carga la tabla actual de la base de datos: si la tabla esta vacía, carga el archivo parametro como carga inicial y asigna como '1900-01-01' como fecha inicio vigencia, '2300-01-01' como fecha fin vigencia y 'S' como vigencia de registro para todos los registros de la tabla. 
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL10.png)

Si la tabla no esta vacía se hace una validación del nuevo archivo frente a la tabla actual de la base de datos, y se divide en los siguientes casos: 
- si el left join entre la tabla de la bd y el nuevo archivo por la sigla del aeropuerto es vacío, quiere decir que no hay información nueva para ese aeropuerto. Estos registros se mantienen vigentes y no se modifican
- si el left join entre la tabla de la bd y el nuevo archivo por la sigla del aeropuerto NO es vacío, quiere decir que hay nueva información para dicho aeropuerto. 

Se guarda en una variable el ID máximo de los registros actuales de la base de datos

De los registros a modificar se separan en dos, si el registro tiene tipo "N" quiere decir que no son vigentes y no se van a modificar. Si el registro tiene tipo "S" se cambia a tipo "N", se ajusta  la fecha fin vigencia al año del nuevo registro -1, con año y dia Diciembre 31. Con esto ya se han modificado los registros existentes de la base de datos

Para los registros a insertar, se debe analizar si es la primera vez que este aeropuerto recibe información, o si una actualización de un aeropuerto existente. Si es primera vez, se crea el registro con version tipo "S", fecha inicio de vigencia '1900-01-01' y fecha fin vigencia '2300-01-01'. Si es actualización del aeropuerto se ajusta la version tipo"S", fecha inicio de vigencia el año del nuevo registro con mes y dia Enero 1. 

Para todos los registros se les asigna el ID incremental basados en el máximo guardado anteriormente. Se hace una validación de los tipos de datos y se concatenan todos los dataframe utilizados

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL11.png)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL12.png)

Se simula la carga de la información, y se van validando la cantidad de datos del dataframe concatenado y de la información final de la base de datos. al final se compara con la cantidad de datos del archivo aeropuertos
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL13.png)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL14.png)

Ya con todas las tablas de dimensiones creadas, se hace la creación de la tabla de hechos
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL15.png)
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL16.png)

### Ejemplos y estadisticas de la información cargada

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla1.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla2.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla3.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla4.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla5.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla6.png)

***

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/tabla7.png)


### Links a la información

[Carpeta con modelo final](https://github.com/jglobaton10/Entregas_grupales_ETL/tree/main/CreacionETL/ModeloFinal)

https://drive.google.com/drive/folders/17zmJK2KQmp8JYrTm_1LTPLGfak_1b0ez?usp=sharing

