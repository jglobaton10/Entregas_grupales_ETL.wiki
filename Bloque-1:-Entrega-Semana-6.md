# ETL con historia

## Perfilamiento de datos 
1. Los valores nulos en las columnas iata, propietario, pbmo, resolucion y explotador fueron reemplazados con el valor no-especificado. 
2.  Se elimina los resgistrados duplicados para el aeropuerto con sigla CUC.

## Perfilamiento base de datos Aeropuertos


## Perfilamiento base de datos Vuelos
1. Se eliminan 173 registros correspondientes a vuelos con mismo origen y destino
2. Existen 44.211 registros en donde la cantidad de sillas es 0 y la cantidad de pasajeros es mayor a 0. Estos registros debemos considerarlos como errados y eliminarlos o cuál el la recomendación para tratarlos?
3. Del mismo modo con la carga ofrecida tenemos 30.989 registros con oferta 0 y carga_bordo mayor a 0.
4. La columna relacionada con el tipo  de tráfico solo se encuentran con registros de tipo nacional

