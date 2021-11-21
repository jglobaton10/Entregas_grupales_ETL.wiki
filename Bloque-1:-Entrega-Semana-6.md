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
imagen1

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

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETL/ETL1.png)


