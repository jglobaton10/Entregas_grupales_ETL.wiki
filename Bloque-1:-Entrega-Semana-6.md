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

