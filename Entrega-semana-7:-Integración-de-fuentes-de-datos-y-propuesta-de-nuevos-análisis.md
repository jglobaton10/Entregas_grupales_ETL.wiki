
# Entregable 1
### Parte 1: Formato de Análisis de Fuentes

El análisis de las fuentes se encuentra en el siguiente [Enlace](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Plantilla-Fuentes%20de%20datos.xlsx)

### Parte 2: Perfilamiento de la base de datos del PIB

El producto interior bruto (PIB) es un indicador económico que refleja el valor monetario de todos los bienes y servicios finales producidos por un territorio en un determinado periodo de tiempo. En este caso se trabajará con las bases de datos proporcionadas por el DANE entre los años 2014 al 2020.
La calidad de la información es excelente pues se están tomando los datos directamente de la página del Departamento Administrativo Nacional de Estadística (DANE)


```python
from pyspark.sql import SparkSession
from pyspark.sql import functions
from pyspark.sql.types import StructType
from pyspark import SparkContext, SparkConf, SQLContext
from pyspark.sql.types import FloatType
from pyspark.sql.functions import udf
```


```python
import os 
os.environ['PYSPARK_SUBMIT_ARGS'] = '--jars /usr/share/java/mariadb-java-client-2.5.3.jar pyspark-shell'
```


```python
#Configuración de la sesión
spark_context = SparkContext()
sql_context = SQLContext(spark_context)
spark = sql_context.sparkSession
```

### Exploración de los datos:

Se procede a importar la base de datos tal cual se extrae desde la página del PIB, exactamente desde https://www.dane.gov.co/index.php/estadisticas-por-tema/cuentas-nacionales/cuentas-nacionales-departamentales en la opción "Resultados por regiones". Esta base de datos contiene un gran número de información que se desagrega de acuerdo a la actividad económica
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_01_0.png)


```python
PATH = "./data/"
```


```python
pip install openpyxl
```

    Requirement already satisfied: openpyxl in /opt/conda/lib/python3.9/site-packages (3.0.9)
    Requirement already satisfied: et-xmlfile in /opt/conda/lib/python3.9/site-packages (from openpyxl) (1.1.0)
    Note: you may need to restart the kernel to use updated packages.



```python
import pandas as pd
PIB = pd.read_excel(PATH+"PIB_DANE_ORIGINAL.xlsx", engine='openpyxl')
PIB
```


<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Unnamed: 0</th>
      <th>Unnamed: 1</th>
      <th>Unnamed: 2</th>
      <th>Unnamed: 3</th>
      <th>Unnamed: 4</th>
      <th>Unnamed: 5</th>
      <th>Unnamed: 6</th>
      <th>Unnamed: 7</th>
      <th>Unnamed: 8</th>
      <th>Unnamed: 9</th>
      <th>...</th>
      <th>Unnamed: 28</th>
      <th>Unnamed: 29</th>
      <th>Unnamed: 30</th>
      <th>Unnamed: 31</th>
      <th>Unnamed: 32</th>
      <th>Unnamed: 33</th>
      <th>Unnamed: 34</th>
      <th>Unnamed: 35</th>
      <th>Unnamed: 36</th>
      <th>Unnamed: 37</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>0</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>1</th>
      <td>Producto Interno Bruto por regiones - Base 2015</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>2</th>
      <td>Agricultura, ganadería, caza, silvicultura y p...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>3</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>4</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>...</th>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
      <td>...</td>
    </tr>
    <tr>
      <th>875</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>876</th>
      <td>Fuente: DANE, Cuentas nacionales</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>877</th>
      <td>pprovisional</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>878</th>
      <td>prpreliminar</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>879</th>
      <td>Actualizado el 25 de junio de 2021</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>...</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
  </tbody>
</table>
<p>880 rows × 38 columns</p>
</div>



La base inicial cuenta con 38 columnas y 880 filas


```python
## Numero de columnas
PIB.shape[1]
```




    38




```python
## Numero de filas
PIB.shape[0]
```




    880



En la base se cuenta con una subdivisión del PIB por actividad económica. En nuestro caso nos interesa los datos de la actividad "Comercio al por mayor y al por menor; reparación de vehículos automotores y motocicletas; transporte y almacenamiento; alojamiento y servicios de comida" ya que en esta se encuentra el PIB relacionado con el transporte aereo. Se necesita que la información de interés se visualice de la siguiente manera:

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_02_0.png)

Por lo tanto se filtra de la base inicial los datos de interés


```python
PIB_FILTRO=PIB.iloc[302:348,0:9]
PIB_FILTRO
```


<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Unnamed: 0</th>
      <th>Unnamed: 1</th>
      <th>Unnamed: 2</th>
      <th>Unnamed: 3</th>
      <th>Unnamed: 4</th>
      <th>Unnamed: 5</th>
      <th>Unnamed: 6</th>
      <th>Unnamed: 7</th>
      <th>Unnamed: 8</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>302</th>
      <td>Código Departamento (DIVIPOLA)</td>
      <td>DEPARTAMENTOS</td>
      <td>2014.000000</td>
      <td>2015.000000</td>
      <td>2016.000000</td>
      <td>2017.000000</td>
      <td>2018.000000</td>
      <td>2019p</td>
      <td>2020pr</td>
    </tr>
    <tr>
      <th>303</th>
      <td>NaN</td>
      <td>COLOMBIA</td>
      <td>120677.000000</td>
      <td>135429.000000</td>
      <td>152684.000000</td>
      <td>163052.000000</td>
      <td>173708.000000</td>
      <td>188282.0</td>
      <td>163213.272458</td>
    </tr>
    <tr>
      <th>304</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>305</th>
      <td>11</td>
      <td>BOGOTÁ D.C.</td>
      <td>35337.537934</td>
      <td>39759.924109</td>
      <td>44468.927442</td>
      <td>47413.330940</td>
      <td>50966.456308</td>
      <td>55823.680038</td>
      <td>48915.080348</td>
    </tr>
    <tr>
      <th>306</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>307</th>
      <td>NaN</td>
      <td>CARIBE</td>
      <td>18407.096000</td>
      <td>20742.637302</td>
      <td>23283.649170</td>
      <td>24988.492372</td>
      <td>26590.718933</td>
      <td>28572.732213</td>
      <td>23427.509966</td>
    </tr>
    <tr>
      <th>308</th>
      <td>08</td>
      <td>Atlántico</td>
      <td>6040.513733</td>
      <td>7001.013013</td>
      <td>7898.623063</td>
      <td>8294.312435</td>
      <td>8886.021694</td>
      <td>9651.543526</td>
      <td>8805.513222</td>
    </tr>
    <tr>
      <th>309</th>
      <td>13</td>
      <td>Bolívar</td>
      <td>4370.102466</td>
      <td>4871.885902</td>
      <td>5377.620507</td>
      <td>5807.506525</td>
      <td>6200.665317</td>
      <td>6665.631244</td>
      <td>4756.996142</td>
    </tr>
    <tr>
      <th>310</th>
      <td>20</td>
      <td>Cesar</td>
      <td>1591.021969</td>
      <td>1779.523305</td>
      <td>2031.689959</td>
      <td>2215.957723</td>
      <td>2301.329928</td>
      <td>2431.224551</td>
      <td>1997.133196</td>
    </tr>
    <tr>
      <th>311</th>
      <td>23</td>
      <td>Córdoba</td>
      <td>1798.084012</td>
      <td>1958.874064</td>
      <td>2209.074883</td>
      <td>2393.009959</td>
      <td>2537.737256</td>
      <td>2736.91083</td>
      <td>2294.548965</td>
    </tr>
    <tr>
      <th>312</th>
      <td>44</td>
      <td>La Guajira</td>
      <td>1022.717034</td>
      <td>1127.188015</td>
      <td>1228.238841</td>
      <td>1373.202830</td>
      <td>1459.085317</td>
      <td>1517.703802</td>
      <td>1158.16759</td>
    </tr>
    <tr>
      <th>313</th>
      <td>47</td>
      <td>Magdalena</td>
      <td>1914.204392</td>
      <td>2162.119811</td>
      <td>2475.525994</td>
      <td>2662.623119</td>
      <td>2846.472907</td>
      <td>3063.35282</td>
      <td>2503.257096</td>
    </tr>
    <tr>
      <th>314</th>
      <td>88</td>
      <td>San Andrés, Providencia y Santa Catalina (Arch...</td>
      <td>642.196527</td>
      <td>725.222413</td>
      <td>773.678629</td>
      <td>829.955064</td>
      <td>875.946673</td>
      <td>937.54489</td>
      <td>626.651599</td>
    </tr>
    <tr>
      <th>315</th>
      <td>70</td>
      <td>Sucre</td>
      <td>1028.255867</td>
      <td>1116.810778</td>
      <td>1289.197294</td>
      <td>1411.924719</td>
      <td>1483.459839</td>
      <td>1568.820549</td>
      <td>1285.242155</td>
    </tr>
    <tr>
      <th>316</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>317</th>
      <td>NaN</td>
      <td>ORIENTAL</td>
      <td>20663.300617</td>
      <td>23102.160448</td>
      <td>25925.191641</td>
      <td>27884.422734</td>
      <td>29699.746980</td>
      <td>32100.177873</td>
      <td>27932.435796</td>
    </tr>
    <tr>
      <th>318</th>
      <td>15</td>
      <td>Boyacá</td>
      <td>3638.290343</td>
      <td>4053.567678</td>
      <td>4491.940674</td>
      <td>4741.234264</td>
      <td>5042.285819</td>
      <td>5412.487151</td>
      <td>4539.212212</td>
    </tr>
    <tr>
      <th>319</th>
      <td>25</td>
      <td>Cundinamarca</td>
      <td>6102.776862</td>
      <td>6828.373108</td>
      <td>7850.400948</td>
      <td>8523.010078</td>
      <td>9104.148135</td>
      <td>10003.917921</td>
      <td>8833.627479</td>
    </tr>
    <tr>
      <th>320</th>
      <td>50</td>
      <td>Meta</td>
      <td>2888.583527</td>
      <td>3297.400142</td>
      <td>3596.184357</td>
      <td>3875.103242</td>
      <td>4099.560577</td>
      <td>4346.128001</td>
      <td>3776.965071</td>
    </tr>
    <tr>
      <th>321</th>
      <td>54</td>
      <td>Norte de Santander</td>
      <td>2052.051699</td>
      <td>2302.013910</td>
      <td>2507.365616</td>
      <td>2673.276660</td>
      <td>2823.352797</td>
      <td>3021.97739</td>
      <td>2561.93926</td>
    </tr>
    <tr>
      <th>322</th>
      <td>68</td>
      <td>Santander</td>
      <td>5981.598187</td>
      <td>6620.805610</td>
      <td>7479.300046</td>
      <td>8071.798490</td>
      <td>8630.399652</td>
      <td>9315.66741</td>
      <td>8220.691774</td>
    </tr>
    <tr>
      <th>323</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>324</th>
      <td>NaN</td>
      <td>CENTRAL</td>
      <td>27265.678048</td>
      <td>30516.566445</td>
      <td>34832.343378</td>
      <td>36988.753458</td>
      <td>39226.192883</td>
      <td>42532.465197</td>
      <td>37296.531116</td>
    </tr>
    <tr>
      <th>325</th>
      <td>05</td>
      <td>Antioquia</td>
      <td>16705.345575</td>
      <td>18733.951378</td>
      <td>21461.502240</td>
      <td>22796.859394</td>
      <td>24232.489384</td>
      <td>26404.577247</td>
      <td>23337.455501</td>
    </tr>
    <tr>
      <th>326</th>
      <td>17</td>
      <td>Caldas</td>
      <td>1894.496553</td>
      <td>2141.870967</td>
      <td>2395.770271</td>
      <td>2578.873443</td>
      <td>2728.776941</td>
      <td>2947.459995</td>
      <td>2602.464506</td>
    </tr>
    <tr>
      <th>327</th>
      <td>18</td>
      <td>Caquetá</td>
      <td>551.812294</td>
      <td>603.385044</td>
      <td>690.698101</td>
      <td>748.282887</td>
      <td>787.113948</td>
      <td>840.723646</td>
      <td>673.339984</td>
    </tr>
    <tr>
      <th>328</th>
      <td>41</td>
      <td>Huila</td>
      <td>1983.132900</td>
      <td>2197.943601</td>
      <td>2469.787763</td>
      <td>2615.513029</td>
      <td>2763.416357</td>
      <td>2954.094516</td>
      <td>2579.543706</td>
    </tr>
    <tr>
      <th>329</th>
      <td>63</td>
      <td>Quindío</td>
      <td>1177.585270</td>
      <td>1321.621388</td>
      <td>1475.906888</td>
      <td>1561.702898</td>
      <td>1645.688477</td>
      <td>1781.006913</td>
      <td>1546.69193</td>
    </tr>
    <tr>
      <th>330</th>
      <td>66</td>
      <td>Risaralda</td>
      <td>2198.069435</td>
      <td>2446.735103</td>
      <td>2865.790135</td>
      <td>3059.276383</td>
      <td>3242.713965</td>
      <td>3506.008387</td>
      <td>3150.10961</td>
    </tr>
    <tr>
      <th>331</th>
      <td>73</td>
      <td>Tolima</td>
      <td>2755.236022</td>
      <td>3071.058965</td>
      <td>3472.887979</td>
      <td>3628.245424</td>
      <td>3825.993811</td>
      <td>4098.594493</td>
      <td>3406.925879</td>
    </tr>
    <tr>
      <th>332</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>333</th>
      <td>NaN</td>
      <td>PACÍFICA</td>
      <td>15794.201598</td>
      <td>17622.508776</td>
      <td>20135.879845</td>
      <td>21623.802454</td>
      <td>22802.236962</td>
      <td>24595.916999</td>
      <td>21531.565489</td>
    </tr>
    <tr>
      <th>334</th>
      <td>19</td>
      <td>Cauca</td>
      <td>1568.887024</td>
      <td>1778.055929</td>
      <td>2020.673864</td>
      <td>2190.049661</td>
      <td>2268.079182</td>
      <td>2399.465146</td>
      <td>1877.119999</td>
    </tr>
    <tr>
      <th>335</th>
      <td>27</td>
      <td>Chocó</td>
      <td>403.447907</td>
      <td>453.441285</td>
      <td>525.274729</td>
      <td>560.222772</td>
      <td>589.858449</td>
      <td>628.983926</td>
      <td>477.896598</td>
    </tr>
    <tr>
      <th>336</th>
      <td>52</td>
      <td>Nariño</td>
      <td>2025.476499</td>
      <td>2275.593619</td>
      <td>2607.431816</td>
      <td>2785.732122</td>
      <td>2926.373547</td>
      <td>3144.641794</td>
      <td>2843.311085</td>
    </tr>
    <tr>
      <th>337</th>
      <td>76</td>
      <td>Valle del Cauca</td>
      <td>11796.390168</td>
      <td>13115.417943</td>
      <td>14982.499436</td>
      <td>16087.797900</td>
      <td>17017.925783</td>
      <td>18422.826133</td>
      <td>16333.237807</td>
    </tr>
    <tr>
      <th>338</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>339</th>
      <td>NaN</td>
      <td>AMAZONÍA - ORINOQUÍA</td>
      <td>3209.185803</td>
      <td>3685.202920</td>
      <td>4038.008524</td>
      <td>4153.198041</td>
      <td>4422.647934</td>
      <td>4657.027679</td>
      <td>4110.149744</td>
    </tr>
    <tr>
      <th>340</th>
      <td>91</td>
      <td>Amazonas</td>
      <td>157.148412</td>
      <td>177.745532</td>
      <td>199.081542</td>
      <td>213.443497</td>
      <td>224.345292</td>
      <td>237.935991</td>
      <td>174.160733</td>
    </tr>
    <tr>
      <th>341</th>
      <td>81</td>
      <td>Arauca</td>
      <td>411.033476</td>
      <td>456.943134</td>
      <td>517.317768</td>
      <td>514.006427</td>
      <td>542.190028</td>
      <td>579.811058</td>
      <td>519.0669</td>
    </tr>
    <tr>
      <th>342</th>
      <td>85</td>
      <td>Casanare</td>
      <td>1962.170165</td>
      <td>2288.662443</td>
      <td>2470.290505</td>
      <td>2526.917018</td>
      <td>2699.043129</td>
      <td>2829.910311</td>
      <td>2620.900656</td>
    </tr>
    <tr>
      <th>343</th>
      <td>94</td>
      <td>Guainía</td>
      <td>42.297633</td>
      <td>46.071038</td>
      <td>54.205363</td>
      <td>58.453478</td>
      <td>61.867294</td>
      <td>65.015466</td>
      <td>50.500566</td>
    </tr>
    <tr>
      <th>344</th>
      <td>95</td>
      <td>Guaviare</td>
      <td>107.245208</td>
      <td>118.775291</td>
      <td>123.223166</td>
      <td>135.084581</td>
      <td>144.956133</td>
      <td>153.772697</td>
      <td>113.997181</td>
    </tr>
    <tr>
      <th>345</th>
      <td>86</td>
      <td>Putumayo</td>
      <td>426.200714</td>
      <td>482.708590</td>
      <td>551.065372</td>
      <td>574.847389</td>
      <td>612.600688</td>
      <td>646.853667</td>
      <td>521.793594</td>
    </tr>
    <tr>
      <th>346</th>
      <td>97</td>
      <td>Vaupés</td>
      <td>50.645391</td>
      <td>56.797745</td>
      <td>63.375579</td>
      <td>66.854079</td>
      <td>70.552932</td>
      <td>73.713707</td>
      <td>57.082433</td>
    </tr>
    <tr>
      <th>347</th>
      <td>99</td>
      <td>Vichada</td>
      <td>52.444805</td>
      <td>57.499148</td>
      <td>59.449229</td>
      <td>63.591571</td>
      <td>67.092437</td>
      <td>70.014782</td>
      <td>52.647681</td>
    </tr>
  </tbody>
</table>
</div>



Se toma la primera fila como los nombres de las columnas


```python
PIB_FILTRO.drop([302], axis = 0, inplace = True)

```


```python
PIB_FILTRO = PIB_FILTRO.rename(columns = {'Unnamed: 0':"Código Departamento (DIVIPOLA)",'Unnamed: 1':"DEPARTAMENTOS",'Unnamed: 2':"2014",'Unnamed: 3':"2015",'Unnamed: 4':"2016",'Unnamed: 5':"2017",'Unnamed: 6':"2018",'Unnamed: 7':"2019",'Unnamed: 8':"2020"})
PIB_FILTRO
```


<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Código Departamento (DIVIPOLA)</th>
      <th>DEPARTAMENTOS</th>
      <th>2014</th>
      <th>2015</th>
      <th>2016</th>
      <th>2017</th>
      <th>2018</th>
      <th>2019</th>
      <th>2020</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>303</th>
      <td>NaN</td>
      <td>COLOMBIA</td>
      <td>120677.000000</td>
      <td>135429.000000</td>
      <td>152684.000000</td>
      <td>163052.000000</td>
      <td>173708.000000</td>
      <td>188282.0</td>
      <td>163213.272458</td>
    </tr>
    <tr>
      <th>304</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>305</th>
      <td>11</td>
      <td>BOGOTÁ D.C.</td>
      <td>35337.537934</td>
      <td>39759.924109</td>
      <td>44468.927442</td>
      <td>47413.330940</td>
      <td>50966.456308</td>
      <td>55823.680038</td>
      <td>48915.080348</td>
    </tr>
    <tr>
      <th>306</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>307</th>
      <td>NaN</td>
      <td>CARIBE</td>
      <td>18407.096000</td>
      <td>20742.637302</td>
      <td>23283.649170</td>
      <td>24988.492372</td>
      <td>26590.718933</td>
      <td>28572.732213</td>
      <td>23427.509966</td>
    </tr>
    <tr>
      <th>308</th>
      <td>08</td>
      <td>Atlántico</td>
      <td>6040.513733</td>
      <td>7001.013013</td>
      <td>7898.623063</td>
      <td>8294.312435</td>
      <td>8886.021694</td>
      <td>9651.543526</td>
      <td>8805.513222</td>
    </tr>
    <tr>
      <th>309</th>
      <td>13</td>
      <td>Bolívar</td>
      <td>4370.102466</td>
      <td>4871.885902</td>
      <td>5377.620507</td>
      <td>5807.506525</td>
      <td>6200.665317</td>
      <td>6665.631244</td>
      <td>4756.996142</td>
    </tr>
    <tr>
      <th>310</th>
      <td>20</td>
      <td>Cesar</td>
      <td>1591.021969</td>
      <td>1779.523305</td>
      <td>2031.689959</td>
      <td>2215.957723</td>
      <td>2301.329928</td>
      <td>2431.224551</td>
      <td>1997.133196</td>
    </tr>
    <tr>
      <th>311</th>
      <td>23</td>
      <td>Córdoba</td>
      <td>1798.084012</td>
      <td>1958.874064</td>
      <td>2209.074883</td>
      <td>2393.009959</td>
      <td>2537.737256</td>
      <td>2736.91083</td>
      <td>2294.548965</td>
    </tr>
    <tr>
      <th>312</th>
      <td>44</td>
      <td>La Guajira</td>
      <td>1022.717034</td>
      <td>1127.188015</td>
      <td>1228.238841</td>
      <td>1373.202830</td>
      <td>1459.085317</td>
      <td>1517.703802</td>
      <td>1158.16759</td>
    </tr>
    <tr>
      <th>313</th>
      <td>47</td>
      <td>Magdalena</td>
      <td>1914.204392</td>
      <td>2162.119811</td>
      <td>2475.525994</td>
      <td>2662.623119</td>
      <td>2846.472907</td>
      <td>3063.35282</td>
      <td>2503.257096</td>
    </tr>
    <tr>
      <th>314</th>
      <td>88</td>
      <td>San Andrés, Providencia y Santa Catalina (Arch...</td>
      <td>642.196527</td>
      <td>725.222413</td>
      <td>773.678629</td>
      <td>829.955064</td>
      <td>875.946673</td>
      <td>937.54489</td>
      <td>626.651599</td>
    </tr>
    <tr>
      <th>315</th>
      <td>70</td>
      <td>Sucre</td>
      <td>1028.255867</td>
      <td>1116.810778</td>
      <td>1289.197294</td>
      <td>1411.924719</td>
      <td>1483.459839</td>
      <td>1568.820549</td>
      <td>1285.242155</td>
    </tr>
    <tr>
      <th>316</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>317</th>
      <td>NaN</td>
      <td>ORIENTAL</td>
      <td>20663.300617</td>
      <td>23102.160448</td>
      <td>25925.191641</td>
      <td>27884.422734</td>
      <td>29699.746980</td>
      <td>32100.177873</td>
      <td>27932.435796</td>
    </tr>
    <tr>
      <th>318</th>
      <td>15</td>
      <td>Boyacá</td>
      <td>3638.290343</td>
      <td>4053.567678</td>
      <td>4491.940674</td>
      <td>4741.234264</td>
      <td>5042.285819</td>
      <td>5412.487151</td>
      <td>4539.212212</td>
    </tr>
    <tr>
      <th>319</th>
      <td>25</td>
      <td>Cundinamarca</td>
      <td>6102.776862</td>
      <td>6828.373108</td>
      <td>7850.400948</td>
      <td>8523.010078</td>
      <td>9104.148135</td>
      <td>10003.917921</td>
      <td>8833.627479</td>
    </tr>
    <tr>
      <th>320</th>
      <td>50</td>
      <td>Meta</td>
      <td>2888.583527</td>
      <td>3297.400142</td>
      <td>3596.184357</td>
      <td>3875.103242</td>
      <td>4099.560577</td>
      <td>4346.128001</td>
      <td>3776.965071</td>
    </tr>
    <tr>
      <th>321</th>
      <td>54</td>
      <td>Norte de Santander</td>
      <td>2052.051699</td>
      <td>2302.013910</td>
      <td>2507.365616</td>
      <td>2673.276660</td>
      <td>2823.352797</td>
      <td>3021.97739</td>
      <td>2561.93926</td>
    </tr>
    <tr>
      <th>322</th>
      <td>68</td>
      <td>Santander</td>
      <td>5981.598187</td>
      <td>6620.805610</td>
      <td>7479.300046</td>
      <td>8071.798490</td>
      <td>8630.399652</td>
      <td>9315.66741</td>
      <td>8220.691774</td>
    </tr>
    <tr>
      <th>323</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>324</th>
      <td>NaN</td>
      <td>CENTRAL</td>
      <td>27265.678048</td>
      <td>30516.566445</td>
      <td>34832.343378</td>
      <td>36988.753458</td>
      <td>39226.192883</td>
      <td>42532.465197</td>
      <td>37296.531116</td>
    </tr>
    <tr>
      <th>325</th>
      <td>05</td>
      <td>Antioquia</td>
      <td>16705.345575</td>
      <td>18733.951378</td>
      <td>21461.502240</td>
      <td>22796.859394</td>
      <td>24232.489384</td>
      <td>26404.577247</td>
      <td>23337.455501</td>
    </tr>
    <tr>
      <th>326</th>
      <td>17</td>
      <td>Caldas</td>
      <td>1894.496553</td>
      <td>2141.870967</td>
      <td>2395.770271</td>
      <td>2578.873443</td>
      <td>2728.776941</td>
      <td>2947.459995</td>
      <td>2602.464506</td>
    </tr>
    <tr>
      <th>327</th>
      <td>18</td>
      <td>Caquetá</td>
      <td>551.812294</td>
      <td>603.385044</td>
      <td>690.698101</td>
      <td>748.282887</td>
      <td>787.113948</td>
      <td>840.723646</td>
      <td>673.339984</td>
    </tr>
    <tr>
      <th>328</th>
      <td>41</td>
      <td>Huila</td>
      <td>1983.132900</td>
      <td>2197.943601</td>
      <td>2469.787763</td>
      <td>2615.513029</td>
      <td>2763.416357</td>
      <td>2954.094516</td>
      <td>2579.543706</td>
    </tr>
    <tr>
      <th>329</th>
      <td>63</td>
      <td>Quindío</td>
      <td>1177.585270</td>
      <td>1321.621388</td>
      <td>1475.906888</td>
      <td>1561.702898</td>
      <td>1645.688477</td>
      <td>1781.006913</td>
      <td>1546.69193</td>
    </tr>
    <tr>
      <th>330</th>
      <td>66</td>
      <td>Risaralda</td>
      <td>2198.069435</td>
      <td>2446.735103</td>
      <td>2865.790135</td>
      <td>3059.276383</td>
      <td>3242.713965</td>
      <td>3506.008387</td>
      <td>3150.10961</td>
    </tr>
    <tr>
      <th>331</th>
      <td>73</td>
      <td>Tolima</td>
      <td>2755.236022</td>
      <td>3071.058965</td>
      <td>3472.887979</td>
      <td>3628.245424</td>
      <td>3825.993811</td>
      <td>4098.594493</td>
      <td>3406.925879</td>
    </tr>
    <tr>
      <th>332</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>333</th>
      <td>NaN</td>
      <td>PACÍFICA</td>
      <td>15794.201598</td>
      <td>17622.508776</td>
      <td>20135.879845</td>
      <td>21623.802454</td>
      <td>22802.236962</td>
      <td>24595.916999</td>
      <td>21531.565489</td>
    </tr>
    <tr>
      <th>334</th>
      <td>19</td>
      <td>Cauca</td>
      <td>1568.887024</td>
      <td>1778.055929</td>
      <td>2020.673864</td>
      <td>2190.049661</td>
      <td>2268.079182</td>
      <td>2399.465146</td>
      <td>1877.119999</td>
    </tr>
    <tr>
      <th>335</th>
      <td>27</td>
      <td>Chocó</td>
      <td>403.447907</td>
      <td>453.441285</td>
      <td>525.274729</td>
      <td>560.222772</td>
      <td>589.858449</td>
      <td>628.983926</td>
      <td>477.896598</td>
    </tr>
    <tr>
      <th>336</th>
      <td>52</td>
      <td>Nariño</td>
      <td>2025.476499</td>
      <td>2275.593619</td>
      <td>2607.431816</td>
      <td>2785.732122</td>
      <td>2926.373547</td>
      <td>3144.641794</td>
      <td>2843.311085</td>
    </tr>
    <tr>
      <th>337</th>
      <td>76</td>
      <td>Valle del Cauca</td>
      <td>11796.390168</td>
      <td>13115.417943</td>
      <td>14982.499436</td>
      <td>16087.797900</td>
      <td>17017.925783</td>
      <td>18422.826133</td>
      <td>16333.237807</td>
    </tr>
    <tr>
      <th>338</th>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
      <td>NaN</td>
    </tr>
    <tr>
      <th>339</th>
      <td>NaN</td>
      <td>AMAZONÍA - ORINOQUÍA</td>
      <td>3209.185803</td>
      <td>3685.202920</td>
      <td>4038.008524</td>
      <td>4153.198041</td>
      <td>4422.647934</td>
      <td>4657.027679</td>
      <td>4110.149744</td>
    </tr>
    <tr>
      <th>340</th>
      <td>91</td>
      <td>Amazonas</td>
      <td>157.148412</td>
      <td>177.745532</td>
      <td>199.081542</td>
      <td>213.443497</td>
      <td>224.345292</td>
      <td>237.935991</td>
      <td>174.160733</td>
    </tr>
    <tr>
      <th>341</th>
      <td>81</td>
      <td>Arauca</td>
      <td>411.033476</td>
      <td>456.943134</td>
      <td>517.317768</td>
      <td>514.006427</td>
      <td>542.190028</td>
      <td>579.811058</td>
      <td>519.0669</td>
    </tr>
    <tr>
      <th>342</th>
      <td>85</td>
      <td>Casanare</td>
      <td>1962.170165</td>
      <td>2288.662443</td>
      <td>2470.290505</td>
      <td>2526.917018</td>
      <td>2699.043129</td>
      <td>2829.910311</td>
      <td>2620.900656</td>
    </tr>
    <tr>
      <th>343</th>
      <td>94</td>
      <td>Guainía</td>
      <td>42.297633</td>
      <td>46.071038</td>
      <td>54.205363</td>
      <td>58.453478</td>
      <td>61.867294</td>
      <td>65.015466</td>
      <td>50.500566</td>
    </tr>
    <tr>
      <th>344</th>
      <td>95</td>
      <td>Guaviare</td>
      <td>107.245208</td>
      <td>118.775291</td>
      <td>123.223166</td>
      <td>135.084581</td>
      <td>144.956133</td>
      <td>153.772697</td>
      <td>113.997181</td>
    </tr>
    <tr>
      <th>345</th>
      <td>86</td>
      <td>Putumayo</td>
      <td>426.200714</td>
      <td>482.708590</td>
      <td>551.065372</td>
      <td>574.847389</td>
      <td>612.600688</td>
      <td>646.853667</td>
      <td>521.793594</td>
    </tr>
    <tr>
      <th>346</th>
      <td>97</td>
      <td>Vaupés</td>
      <td>50.645391</td>
      <td>56.797745</td>
      <td>63.375579</td>
      <td>66.854079</td>
      <td>70.552932</td>
      <td>73.713707</td>
      <td>57.082433</td>
    </tr>
    <tr>
      <th>347</th>
      <td>99</td>
      <td>Vichada</td>
      <td>52.444805</td>
      <td>57.499148</td>
      <td>59.449229</td>
      <td>63.591571</td>
      <td>67.092437</td>
      <td>70.014782</td>
      <td>52.647681</td>
    </tr>
  </tbody>
</table>
</div>



### Verificar si existe NaN en la base filtrada del PIB


```python
PIB_FILTRO_NA= PIB_FILTRO.isnull().sum().sum()
print (PIB_FILTRO_NA)
```

    60


Visualmente la base presenta varios valores NaN que corresponden a filas que funcionan como separador de información y además se presenta la suma del PIB por pais y regiones: Colombia, Caribe, Oriental, Central, Pacífica y Amazonía-Orinoquía. Para el modelo propuesto, esta nueva fuente de información solo debe contener el PIB por año y departamento, asi que estas filas no son se interés y se procede a eliminarlas para realizar adecuadamente el análisis descriptivo de los datos


```python
PIB_FILTRO=PIB_FILTRO.dropna()
PIB_FILTRO
```


<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>Código Departamento (DIVIPOLA)</th>
      <th>DEPARTAMENTOS</th>
      <th>2014</th>
      <th>2015</th>
      <th>2016</th>
      <th>2017</th>
      <th>2018</th>
      <th>2019</th>
      <th>2020</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>305</th>
      <td>11</td>
      <td>BOGOTÁ D.C.</td>
      <td>35337.537934</td>
      <td>39759.924109</td>
      <td>44468.927442</td>
      <td>47413.330940</td>
      <td>50966.456308</td>
      <td>55823.680038</td>
      <td>48915.080348</td>
    </tr>
    <tr>
      <th>308</th>
      <td>08</td>
      <td>Atlántico</td>
      <td>6040.513733</td>
      <td>7001.013013</td>
      <td>7898.623063</td>
      <td>8294.312435</td>
      <td>8886.021694</td>
      <td>9651.543526</td>
      <td>8805.513222</td>
    </tr>
    <tr>
      <th>309</th>
      <td>13</td>
      <td>Bolívar</td>
      <td>4370.102466</td>
      <td>4871.885902</td>
      <td>5377.620507</td>
      <td>5807.506525</td>
      <td>6200.665317</td>
      <td>6665.631244</td>
      <td>4756.996142</td>
    </tr>
    <tr>
      <th>310</th>
      <td>20</td>
      <td>Cesar</td>
      <td>1591.021969</td>
      <td>1779.523305</td>
      <td>2031.689959</td>
      <td>2215.957723</td>
      <td>2301.329928</td>
      <td>2431.224551</td>
      <td>1997.133196</td>
    </tr>
    <tr>
      <th>311</th>
      <td>23</td>
      <td>Córdoba</td>
      <td>1798.084012</td>
      <td>1958.874064</td>
      <td>2209.074883</td>
      <td>2393.009959</td>
      <td>2537.737256</td>
      <td>2736.91083</td>
      <td>2294.548965</td>
    </tr>
    <tr>
      <th>312</th>
      <td>44</td>
      <td>La Guajira</td>
      <td>1022.717034</td>
      <td>1127.188015</td>
      <td>1228.238841</td>
      <td>1373.202830</td>
      <td>1459.085317</td>
      <td>1517.703802</td>
      <td>1158.16759</td>
    </tr>
    <tr>
      <th>313</th>
      <td>47</td>
      <td>Magdalena</td>
      <td>1914.204392</td>
      <td>2162.119811</td>
      <td>2475.525994</td>
      <td>2662.623119</td>
      <td>2846.472907</td>
      <td>3063.35282</td>
      <td>2503.257096</td>
    </tr>
    <tr>
      <th>314</th>
      <td>88</td>
      <td>San Andrés, Providencia y Santa Catalina (Arch...</td>
      <td>642.196527</td>
      <td>725.222413</td>
      <td>773.678629</td>
      <td>829.955064</td>
      <td>875.946673</td>
      <td>937.54489</td>
      <td>626.651599</td>
    </tr>
    <tr>
      <th>315</th>
      <td>70</td>
      <td>Sucre</td>
      <td>1028.255867</td>
      <td>1116.810778</td>
      <td>1289.197294</td>
      <td>1411.924719</td>
      <td>1483.459839</td>
      <td>1568.820549</td>
      <td>1285.242155</td>
    </tr>
    <tr>
      <th>318</th>
      <td>15</td>
      <td>Boyacá</td>
      <td>3638.290343</td>
      <td>4053.567678</td>
      <td>4491.940674</td>
      <td>4741.234264</td>
      <td>5042.285819</td>
      <td>5412.487151</td>
      <td>4539.212212</td>
    </tr>
    <tr>
      <th>319</th>
      <td>25</td>
      <td>Cundinamarca</td>
      <td>6102.776862</td>
      <td>6828.373108</td>
      <td>7850.400948</td>
      <td>8523.010078</td>
      <td>9104.148135</td>
      <td>10003.917921</td>
      <td>8833.627479</td>
    </tr>
    <tr>
      <th>320</th>
      <td>50</td>
      <td>Meta</td>
      <td>2888.583527</td>
      <td>3297.400142</td>
      <td>3596.184357</td>
      <td>3875.103242</td>
      <td>4099.560577</td>
      <td>4346.128001</td>
      <td>3776.965071</td>
    </tr>
    <tr>
      <th>321</th>
      <td>54</td>
      <td>Norte de Santander</td>
      <td>2052.051699</td>
      <td>2302.013910</td>
      <td>2507.365616</td>
      <td>2673.276660</td>
      <td>2823.352797</td>
      <td>3021.97739</td>
      <td>2561.93926</td>
    </tr>
    <tr>
      <th>322</th>
      <td>68</td>
      <td>Santander</td>
      <td>5981.598187</td>
      <td>6620.805610</td>
      <td>7479.300046</td>
      <td>8071.798490</td>
      <td>8630.399652</td>
      <td>9315.66741</td>
      <td>8220.691774</td>
    </tr>
    <tr>
      <th>325</th>
      <td>05</td>
      <td>Antioquia</td>
      <td>16705.345575</td>
      <td>18733.951378</td>
      <td>21461.502240</td>
      <td>22796.859394</td>
      <td>24232.489384</td>
      <td>26404.577247</td>
      <td>23337.455501</td>
    </tr>
    <tr>
      <th>326</th>
      <td>17</td>
      <td>Caldas</td>
      <td>1894.496553</td>
      <td>2141.870967</td>
      <td>2395.770271</td>
      <td>2578.873443</td>
      <td>2728.776941</td>
      <td>2947.459995</td>
      <td>2602.464506</td>
    </tr>
    <tr>
      <th>327</th>
      <td>18</td>
      <td>Caquetá</td>
      <td>551.812294</td>
      <td>603.385044</td>
      <td>690.698101</td>
      <td>748.282887</td>
      <td>787.113948</td>
      <td>840.723646</td>
      <td>673.339984</td>
    </tr>
    <tr>
      <th>328</th>
      <td>41</td>
      <td>Huila</td>
      <td>1983.132900</td>
      <td>2197.943601</td>
      <td>2469.787763</td>
      <td>2615.513029</td>
      <td>2763.416357</td>
      <td>2954.094516</td>
      <td>2579.543706</td>
    </tr>
    <tr>
      <th>329</th>
      <td>63</td>
      <td>Quindío</td>
      <td>1177.585270</td>
      <td>1321.621388</td>
      <td>1475.906888</td>
      <td>1561.702898</td>
      <td>1645.688477</td>
      <td>1781.006913</td>
      <td>1546.69193</td>
    </tr>
    <tr>
      <th>330</th>
      <td>66</td>
      <td>Risaralda</td>
      <td>2198.069435</td>
      <td>2446.735103</td>
      <td>2865.790135</td>
      <td>3059.276383</td>
      <td>3242.713965</td>
      <td>3506.008387</td>
      <td>3150.10961</td>
    </tr>
    <tr>
      <th>331</th>
      <td>73</td>
      <td>Tolima</td>
      <td>2755.236022</td>
      <td>3071.058965</td>
      <td>3472.887979</td>
      <td>3628.245424</td>
      <td>3825.993811</td>
      <td>4098.594493</td>
      <td>3406.925879</td>
    </tr>
    <tr>
      <th>334</th>
      <td>19</td>
      <td>Cauca</td>
      <td>1568.887024</td>
      <td>1778.055929</td>
      <td>2020.673864</td>
      <td>2190.049661</td>
      <td>2268.079182</td>
      <td>2399.465146</td>
      <td>1877.119999</td>
    </tr>
    <tr>
      <th>335</th>
      <td>27</td>
      <td>Chocó</td>
      <td>403.447907</td>
      <td>453.441285</td>
      <td>525.274729</td>
      <td>560.222772</td>
      <td>589.858449</td>
      <td>628.983926</td>
      <td>477.896598</td>
    </tr>
    <tr>
      <th>336</th>
      <td>52</td>
      <td>Nariño</td>
      <td>2025.476499</td>
      <td>2275.593619</td>
      <td>2607.431816</td>
      <td>2785.732122</td>
      <td>2926.373547</td>
      <td>3144.641794</td>
      <td>2843.311085</td>
    </tr>
    <tr>
      <th>337</th>
      <td>76</td>
      <td>Valle del Cauca</td>
      <td>11796.390168</td>
      <td>13115.417943</td>
      <td>14982.499436</td>
      <td>16087.797900</td>
      <td>17017.925783</td>
      <td>18422.826133</td>
      <td>16333.237807</td>
    </tr>
    <tr>
      <th>340</th>
      <td>91</td>
      <td>Amazonas</td>
      <td>157.148412</td>
      <td>177.745532</td>
      <td>199.081542</td>
      <td>213.443497</td>
      <td>224.345292</td>
      <td>237.935991</td>
      <td>174.160733</td>
    </tr>
    <tr>
      <th>341</th>
      <td>81</td>
      <td>Arauca</td>
      <td>411.033476</td>
      <td>456.943134</td>
      <td>517.317768</td>
      <td>514.006427</td>
      <td>542.190028</td>
      <td>579.811058</td>
      <td>519.0669</td>
    </tr>
    <tr>
      <th>342</th>
      <td>85</td>
      <td>Casanare</td>
      <td>1962.170165</td>
      <td>2288.662443</td>
      <td>2470.290505</td>
      <td>2526.917018</td>
      <td>2699.043129</td>
      <td>2829.910311</td>
      <td>2620.900656</td>
    </tr>
    <tr>
      <th>343</th>
      <td>94</td>
      <td>Guainía</td>
      <td>42.297633</td>
      <td>46.071038</td>
      <td>54.205363</td>
      <td>58.453478</td>
      <td>61.867294</td>
      <td>65.015466</td>
      <td>50.500566</td>
    </tr>
    <tr>
      <th>344</th>
      <td>95</td>
      <td>Guaviare</td>
      <td>107.245208</td>
      <td>118.775291</td>
      <td>123.223166</td>
      <td>135.084581</td>
      <td>144.956133</td>
      <td>153.772697</td>
      <td>113.997181</td>
    </tr>
    <tr>
      <th>345</th>
      <td>86</td>
      <td>Putumayo</td>
      <td>426.200714</td>
      <td>482.708590</td>
      <td>551.065372</td>
      <td>574.847389</td>
      <td>612.600688</td>
      <td>646.853667</td>
      <td>521.793594</td>
    </tr>
    <tr>
      <th>346</th>
      <td>97</td>
      <td>Vaupés</td>
      <td>50.645391</td>
      <td>56.797745</td>
      <td>63.375579</td>
      <td>66.854079</td>
      <td>70.552932</td>
      <td>73.713707</td>
      <td>57.082433</td>
    </tr>
    <tr>
      <th>347</th>
      <td>99</td>
      <td>Vichada</td>
      <td>52.444805</td>
      <td>57.499148</td>
      <td>59.449229</td>
      <td>63.591571</td>
      <td>67.092437</td>
      <td>70.014782</td>
      <td>52.647681</td>
    </tr>
  </tbody>
</table>
</div>



### Convertir el DataFrame de Pandas a Pyspark

El proceso anterior de importación y filtración de los datos para escoger los datos de interés se realizó en Pandas. De ahora en adelante la base de datos está en Pyspark


```python
#Create PySpark DataFrame from Pandas
PIB_FILTRO_SPARK=spark.createDataFrame(PIB_FILTRO.astype(str)) 
PIB_FILTRO_SPARK.show()
```

    +------------------------------+--------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    |Código Departamento (DIVIPOLA)|       DEPARTAMENTOS|              2014|              2015|              2016|              2017|              2018|              2019|              2020|
    +------------------------------+--------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    |                            11|         BOGOTÁ D.C.| 35337.53793423419| 39759.92410868568|  44468.9274419604|47413.330940410044| 50966.45630833357| 55823.68003849812| 48915.08034762111|
    |                            08|           Atlántico|  6040.51373322879| 7001.013013163696|7898.6230628802605| 8294.312434705813| 8886.021694150246| 9651.543526289764| 8805.513222219482|
    |                            13|             Bolívar| 4370.102466445347|  4871.88590182903|5377.6205070187125| 5807.506525310091| 6200.665317498225| 6665.631244127421| 4756.996142184764|
    |                            20|               Cesar|1591.0219688135628|1779.5233053059892|2031.6899594121319|2215.9577227104965|2301.3299281192003| 2431.224550778319| 1997.133196437704|
    |                            23|             Córdoba| 1798.084011560114|1958.8740644367654| 2209.074882865923|2393.0099586240754|2537.7372563693007|2736.9108301794454|2294.5489653728723|
    |                            44|          La Guajira| 1022.717034081501|1127.1880154198361|1228.2388406708114|1373.2028299416982|  1459.08531709704|1517.7038024806648|1158.1675897681894|
    |                            47|           Magdalena| 1914.204391971171|2162.1198110848986|2475.5259943684423|  2662.62311857549| 2846.472907416084|  3063.35282014303|2503.2570958181673|
    |                            88|San Andrés, Provi...| 642.1965269259149| 725.2224134516098| 773.6786285667705| 829.9550637643729| 875.9466734794635| 937.5448900519244| 626.6515990418054|
    |                            70|               Sucre|1028.2558671044349|1116.8107775455842|  1289.19729430599|1411.9247187504939| 1483.459839058188|1568.8205489539387|1285.2421549477608|
    |                            15|              Boyacá|3638.2903430643273| 4053.567678046454|4491.9406741990915| 4741.234264145616|5042.2858187612355|5412.4871510630055| 4539.212212343172|
    |                            25|        Cundinamarca| 6102.776861534481| 6828.373107946167|  7850.40094799247|  8523.01007833835| 9104.148135261863|10003.917921461589| 8833.627478905957|
    |                            50|                Meta|2888.5835269882546|  3297.40014172032|3596.1843567929354| 3875.103241631647| 4099.560576949655| 4346.128000700444|3776.9650710101046|
    |                            54|  Norte de Santander|2052.0516985330423| 2302.013910233272| 2507.365616270105|2673.2766598452636| 2823.352797025791|3021.9773897934197|2561.9392600668034|
    |                            68|           Santander| 5981.598186627523| 6620.805609620445| 7479.300046126357| 8071.798490398149| 8630.399651742087| 9315.667410440457| 8220.691774148358|
    |                            05|           Antioquia|16705.345575031675|18733.951378250913| 21461.50224018206|22796.859394362233| 24232.48938444555|26404.577247372774| 23337.45550072977|
    |                            17|              Caldas| 1894.496552973923|2141.8709671819392|2395.7702713497024| 2578.873443381773|2728.7769410591363|2947.4599949621365|2602.4645061894403|
    |                            18|             Caquetá| 551.8122935596695| 603.3850439342991| 690.6981012340484| 748.2828868456751|  787.113948010951| 840.7236457272385| 673.3399841816432|
    |                            41|               Huila|1983.1328995232466|  2197.94360072957|2469.7877630346698|2615.5130294605583|2763.4163567369087| 2954.094515559831|2579.5437059764545|
    |                            63|             Quindío| 1177.585270370874|1321.6213875215046|1475.9068884322448| 1561.702897835176|1645.6884766653056|1781.0069134536393|1546.6919303215789|
    |                            66|           Risaralda| 2198.069434602816|2446.7351030572217|2865.7901345090168|3059.2763829392657|3242.7139651923153|  3506.00838651698|3150.1096095021444|
    +------------------------------+--------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    only showing top 20 rows
    


### 

### Número de filas y columnas de la fuente de datos

La base de datos filtrada que corresponde a los datos proporcionados por el DANE sobre el PIB, exactamente sobre la actividad económica  "Comercio al por mayor y al por menor; reparación de vehículos automotores y motocicletas; transporte y almacenamiento; alojamiento y servicios de comida" , donde se encuentra incluido el transporte aéreo. Se cuenta con nueve  columnas  que corresponden a la información sobre el código del departamento, el nombre del departamento y los años (entre el 2014 al 2020) en los que se calculó el PIB, y 33 filas donde 32 corresponden a los departamentos de Colombia y una fila adicional en donde se presenta el Producto Interno Bruto de la capital del pais.


```python
## Numero de columnas
len(PIB_FILTRO_SPARK.columns)
```




    9




```python
## Número de filas
PIB_FILTRO_SPARK.count()
```




    33



### Número de filas duplicadas

A continuación se eliminan las filas duplicadas en la base de datos filtradas, al realizar el proceso se observa que continuamos con 33 filas y por lo tanto concluimos que no habían filas duplicadas


```python
PIB_FILTRO_SPARK = PIB_FILTRO_SPARK.distinct()
PIB_FILTRO_SPARK.show(truncate=False)
```

    +------------------------------+-------------------------------------------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    |Código Departamento (DIVIPOLA)|DEPARTAMENTOS                                          |2014              |2015              |2016              |2017              |2018              |2019              |2020              |
    +------------------------------+-------------------------------------------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    |76                            |Valle del Cauca                                        |11796.390168003689|13115.417942863303|14982.499436392984|16087.797899595575|17017.92578316925 |18422.826132981707|16333.237806938221|
    |20                            |Cesar                                                  |1591.0219688135628|1779.5233053059892|2031.6899594121319|2215.9577227104965|2301.3299281192003|2431.224550778319 |1997.133196437704 |
    |95                            |Guaviare                                               |107.24520777289183|118.7752909678023 |123.22316635729155|135.0845810649647 |144.95613326981257|153.77269673551956|113.99718083141367|
    |44                            |La Guajira                                             |1022.717034081501 |1127.1880154198361|1228.2388406708114|1373.2028299416982|1459.08531709704  |1517.7038024806648|1158.1675897681894|
    |52                            |Nariño                                                 |2025.4764986178006|2275.5936191788496|2607.4318156301943|2785.732121699504 |2926.3735472222315|3144.6417938089126|2843.3110848063684|
    |11                            |BOGOTÁ D.C.                                            |35337.53793423419 |39759.92410868568 |44468.9274419604  |47413.330940410044|50966.45630833357 |55823.68003849812 |48915.08034762111 |
    |97                            |Vaupés                                                 |50.645391386114255|56.79774480962753 |63.37557915362643 |66.85407855909538 |70.55293158940732 |73.71370684195166 |57.082432870109066|
    |86                            |Putumayo                                               |426.20071370387774|482.7085902280674 |551.0653717469058 |574.8473894207198 |612.6006877249351 |646.8536670895644 |521.7935935553769 |
    |94                            |Guainía                                                |42.29763277303705 |46.07103793498506 |54.20536347318833 |58.45347836458702 |61.86729426234277 |65.0154661977352  |50.50056623128317 |
    |08                            |Atlántico                                              |6040.51373322879  |7001.013013163696 |7898.6230628802605|8294.312434705813 |8886.021694150246 |9651.543526289764 |8805.513222219482 |
    |18                            |Caquetá                                                |551.8122935596695 |603.3850439342991 |690.6981012340484 |748.2828868456751 |787.113948010951  |840.7236457272385 |673.3399841816432 |
    |63                            |Quindío                                                |1177.585270370874 |1321.6213875215046|1475.9068884322448|1561.702897835176 |1645.6884766653056|1781.0069134536393|1546.6919303215789|
    |25                            |Cundinamarca                                           |6102.776861534481 |6828.373107946167 |7850.40094799247  |8523.01007833835  |9104.148135261863 |10003.917921461589|8833.627478905957 |
    |73                            |Tolima                                                 |2755.2360216054126|3071.058964519022 |3472.8879788746494|3628.24542366098  |3825.9938112726495|4098.594493451742 |3406.9258791318603|
    |88                            |San Andrés, Providencia y Santa Catalina (Archipiélago)|642.1965269259149 |725.2224134516098 |773.6786285667705 |829.9550637643729 |875.9466734794635 |937.5448900519244 |626.6515990418054 |
    |66                            |Risaralda                                              |2198.069434602816 |2446.7351030572217|2865.7901345090168|3059.2763829392657|3242.7139651923153|3506.00838651698  |3150.1096095021444|
    |19                            |Cauca                                                  |1568.887023738353 |1778.0559287700175|2020.6738643914753|2190.049660567122 |2268.079181866049 |2399.4651456526517|1877.1199994408782|
    |91                            |Amazonas                                               |157.14841170349138|177.74553152872662|199.08154173069897|213.44349680340395|224.34529239315106|237.93599133703498|174.16073341029144|
    |47                            |Magdalena                                              |1914.204391971171 |2162.1198110848986|2475.5259943684423|2662.62311857549  |2846.472907416084 |3063.35282014303  |2503.2570958181673|
    |15                            |Boyacá                                                 |3638.2903430643273|4053.567678046454 |4491.9406741990915|4741.234264145616 |5042.2858187612355|5412.4871510630055|4539.212212343172 |
    +------------------------------+-------------------------------------------------------+------------------+------------------+------------------+------------------+------------------+------------------+------------------+
    only showing top 20 rows
    



```python
## Número de filas
PIB_FILTRO_SPARK.count()
```




    33



### Número de valores faltantes

No hay valores faltantes en la base de datos


```python
from pyspark.sql.functions import col,isnan, when, count
PIB_FILTRO_SPARK.select([count(when(isnan(c) | col(c).isNull(), c)).alias(c) for c in PIB_FILTRO_SPARK.columns]
   ).show()
```

    +------------------------------+-------------+----+----+----+----+----+----+----+
    |Código Departamento (DIVIPOLA)|DEPARTAMENTOS|2014|2015|2016|2017|2018|2019|2020|
    +------------------------------+-------------+----+----+----+----+----+----+----+
    |                             0|            0|   0|   0|   0|   0|   0|   0|   0|
    +------------------------------+-------------+----+----+----+----+----+----+----+
    


### Tipo de variables de la fuente de datos


```python
print(PIB_FILTRO_SPARK.schema)
```

    StructType(List(StructField(Código Departamento (DIVIPOLA),StringType,true),StructField(DEPARTAMENTOS,StringType,true),StructField(2014,StringType,true),StructField(2015,StringType,true),StructField(2016,StringType,true),StructField(2017,StringType,true),StructField(2018,StringType,true),StructField(2019,StringType,true),StructField(2020,StringType,true)))


Se observa que todas las variables son de tipo String. Para las variables que presentan el valor del PIB, es decir las columnas nombradas con el valor 2014,2015,2016,2017,2018,2019 y 2020, el tipo debe ser númerico.

### Análisis descriptivo de las variables por año

### Variable código de departamento y nombre del departamento

No se encuentran valores duplicados en el código y nombre del departamento


```python
PIB_FILTRO_SPARK.select('Código Departamento (DIVIPOLA)').distinct().count()
```




    33




```python
PIB_FILTRO_SPARK.select('DEPARTAMENTOS').distinct().count()
```




    33



###  PIB año 2014

El promedio del PIB por departamento en el año 2014 fue de 3.656 con una desviación de 6.672 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 42 mil millones y el valor máximo en Bogotá D.C con un valor de 35.337 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2014",PIB_FILTRO_SPARK["2014"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2014').summary().show()
```

    +-------+-----------------+
    |summary|             2014|
    +-------+-----------------+
    |  count|               33|
    |   mean|3656.878835389108|
    | stddev|6672.274527507529|
    |    min|        42.297634|
    |    25%|         551.8123|
    |    50%|        1894.4966|
    |    75%|        2888.5835|
    |    max|         35337.54|
    +-------+-----------------+
    



```python
import matplotlib.pyplot as plt

PIB_2014=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2014.groupby('DEPARTAMENTOS')['2014'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2014 por departamentos")
plt.xticks(rotation=90)
plt.show()


```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_48_0.png)
    


### PIB año 2015

El promedio del PIB por departamento en el año 2015 fue de 4.103 con una desviación de 7.499 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 46 mil millones y el valor máximo en Bogotá D.C con un valor de 39.759 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2015",PIB_FILTRO_SPARK["2015"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2015').summary().show()
```

    +-------+-----------------+
    |summary|             2015|
    +-------+-----------------+
    |  count|               33|
    |   mean|4103.909128478079|
    | stddev|7499.588405921604|
    |    min|        46.071037|
    |    25%|         603.3851|
    |    50%|        2141.8708|
    |    75%|        3297.4001|
    |    max|        39759.926|
    +-------+-----------------+
    



```python
PIB_2015=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2015.groupby('DEPARTAMENTOS')['2015'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2015 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_52_0.png)
    


### PIB año 2016

El promedio del PIB por departamento en el año 2016 fue de 4.626 con una desviación de 8.433 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 54 mil millones y el valor máximo en Bogotá D.C con un valor de 44.468 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2016",PIB_FILTRO_SPARK["2016"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2016').summary().show()
```

    +-------+-----------------+
    |summary|             2016|
    +-------+-----------------+
    |  count|               33|
    |   mean|4626.787808042584|
    | stddev|8433.496197201113|
    |    min|        54.205364|
    |    25%|         690.6981|
    |    50%|        2395.7703|
    |    75%|        3596.1843|
    |    max|        44468.926|
    +-------+-----------------+
    



```python
PIB_2016=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2016.groupby('DEPARTAMENTOS')['2016'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2016 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_56_0.png)
    


### PIB año 2017

El promedio del PIB por departamento en el año 2017 fue de 4.940 con una desviación de 8.991 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 58 mil millones y el valor máximo en Bogotá D.C con un valor de 47.413 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2017",PIB_FILTRO_SPARK["2017"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2017').summary().show()
```

    +-------+-----------------+
    |summary|             2017|
    +-------+-----------------+
    |  count|               33|
    |   mean|4940.969710610129|
    | stddev|8991.485591625891|
    |    min|         58.45348|
    |    25%|         748.2829|
    |    50%|         2526.917|
    |    75%|        3875.1033|
    |    max|        47413.332|
    +-------+-----------------+
    



```python
PIB_2017=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2017.groupby('DEPARTAMENTOS')['2017'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2017 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_60_0.png)
    


### PIB 2018

El promedio del PIB por departamento en el año 2018 fue de 5.263 con una desviación de 9.643 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 61 mil millones y el valor máximo en Bogotá D.C con un valor de 50.966 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2018",PIB_FILTRO_SPARK["2018"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2018').summary().show()
```

    +-------+-----------------+
    |summary|             2018|
    +-------+-----------------+
    |  count|               33|
    |   mean|5263.878823020242|
    | stddev|9643.003501591415|
    |    min|        61.867294|
    |    25%|        787.11395|
    |    50%|        2699.0432|
    |    75%|        4099.5605|
    |    max|        50966.457|
    +-------+-----------------+
    



```python
PIB_2018=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2018.groupby('DEPARTAMENTOS')['2018'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2018 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_64_0.png)
    


### PIB 2019

El promedio del PIB por departamento en el año 2019 fue de 5.705 con una desviación de 10.553 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 65 mil millones y el valor máximo en Bogotá D.C con un valor de 55.823 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2019",PIB_FILTRO_SPARK["2019"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2019').summary().show()
```

    +-------+------------------+
    |summary|              2019|
    +-------+------------------+
    |  count|                33|
    |   mean| 5705.515181107955|
    | stddev|10553.600273578213|
    |    min|         65.015465|
    |    25%|         840.72363|
    |    50%|         2829.9104|
    |    75%|          4346.128|
    |    max|          55823.68|
    +-------+------------------+
    



```python
PIB_2019=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2019.groupby('DEPARTAMENTOS')['2019'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2019 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_68_0.png)
    


### PIB año 2020

El promedio del PIB por departamento en el año 2020 fue de 4.945 con una desviación de 9.287 mil millones de pesos. El valor minimo del PIB ocurrió en el departamento de Guainía con un PIB de 50 mil millones y el valor máximo en Bogotá D.C con un valor de 49.915 mil millones de pesos


```python
## Cambiando de tipo String a Float
PIB_FILTRO_SPARK= PIB_FILTRO_SPARK.withColumn("2020",PIB_FILTRO_SPARK["2020"].cast(FloatType()))
PIB_FILTRO_SPARK.select('2020').summary().show()
```

    +-------+-----------------+
    |summary|             2020|
    +-------+-----------------+
    |  count|               33|
    |   mean|4945.856812795003|
    | stddev|9287.234454971382|
    |    min|        50.500565|
    |    25%|         626.6516|
    |    50%|         2503.257|
    |    75%|         3776.965|
    |    max|        48915.082|
    +-------+-----------------+
    



```python
PIB_2020=PIB_FILTRO_SPARK.toPandas()
fig=plt.figure(figsize=(15,8))
PIB_2020.groupby('DEPARTAMENTOS')['2020'].sum().plot(marker='o',linestyle="-")

plt.xlabel("Departamentos")
plt.ylabel("Producto Interno Bruto (Miles de millones de pesos)")
plt.title("Producto Interno Bruto (Miles de millones de pesos) del año 2020 por departamentos")
plt.xticks(rotation=90)
plt.show()
```


    
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/output_72_0.png)
    


En conclusión Bogotá D.C aporta en gran medida al PIB del pais, mientras que Guainía es el departamento que aporta en menor cantidad al Producto Interno de Colombia. Durante los años 2014 al 2019 el PIB por departamento aumentó pero en el 2020 disminuyó. El comportamiento de las gráficas es similar

### Análisis descriptivo de las variables por departamento

Continuando con la idea anterior,el promedio de PIB desde el 2014 al 2020 para Bogotá D.C es 46.097 mil millones de pesos mientras que para Guainía es 54 mil millones


```python
ESTADISTICAS_PIB = PIB_FILTRO.copy()
ESTADISTICAS_PIB['2019'] = ESTADISTICAS_PIB['2019'].astype(float)
ESTADISTICAS_PIB['2020'] = ESTADISTICAS_PIB['2020'].astype(float)
ESTADISTICAS_PIB['Promedio'] = ESTADISTICAS_PIB.mean(numeric_only=True,axis=1)
ESTADISTICAS_PIB['Desviacion'] = ESTADISTICAS_PIB.std(numeric_only=True,axis=1)
ESTADISTICAS_PIB['Minimo'] = ESTADISTICAS_PIB.min(numeric_only=True,axis=1)
ESTADISTICAS_PIB['Maximo'] = ESTADISTICAS_PIB.max(numeric_only=True,axis=1)

```


```python
ESTADISTICAS_PIB.loc[:,['DEPARTAMENTOS','Promedio','Desviacion','Minimo','Maximo']]
```




<table border="1" class="dataframe">
  <thead>
    <tr style="text-align: right;">
      <th></th>
      <th>DEPARTAMENTOS</th>
      <th>Promedio</th>
      <th>Desviacion</th>
      <th>Minimo</th>
      <th>Maximo</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th>305</th>
      <td>BOGOTÁ D.C.</td>
      <td>46097.848160</td>
      <td>6398.318789</td>
      <td>6398.318789</td>
      <td>55823.680038</td>
    </tr>
    <tr>
      <th>308</th>
      <td>Atlántico</td>
      <td>8082.505812</td>
      <td>1136.931338</td>
      <td>1136.931338</td>
      <td>9651.543526</td>
    </tr>
    <tr>
      <th>309</th>
      <td>Bolívar</td>
      <td>5435.772586</td>
      <td>770.300447</td>
      <td>770.300447</td>
      <td>6665.631244</td>
    </tr>
    <tr>
      <th>310</th>
      <td>Cesar</td>
      <td>2049.697233</td>
      <td>273.336226</td>
      <td>273.336226</td>
      <td>2431.224551</td>
    </tr>
    <tr>
      <th>311</th>
      <td>Córdoba</td>
      <td>2275.462853</td>
      <td>299.625977</td>
      <td>299.625977</td>
      <td>2736.910830</td>
    </tr>
    <tr>
      <th>312</th>
      <td>La Guajira</td>
      <td>1269.471918</td>
      <td>170.526041</td>
      <td>170.526041</td>
      <td>1517.703802</td>
    </tr>
    <tr>
      <th>313</th>
      <td>Magdalena</td>
      <td>2518.222306</td>
      <td>362.424552</td>
      <td>362.424552</td>
      <td>3063.352820</td>
    </tr>
    <tr>
      <th>314</th>
      <td>San Andrés, Providencia y Santa Catalina (Arch...</td>
      <td>773.027971</td>
      <td>108.052549</td>
      <td>108.052549</td>
      <td>937.544890</td>
    </tr>
    <tr>
      <th>315</th>
      <td>Sucre</td>
      <td>1311.958743</td>
      <td>179.358269</td>
      <td>179.358269</td>
      <td>1568.820549</td>
    </tr>
    <tr>
      <th>318</th>
      <td>Boyacá</td>
      <td>4559.859735</td>
      <td>548.148346</td>
      <td>548.148346</td>
      <td>5412.487151</td>
    </tr>
    <tr>
      <th>319</th>
      <td>Cundinamarca</td>
      <td>8178.036362</td>
      <td>1252.196409</td>
      <td>1252.196409</td>
      <td>10003.917921</td>
    </tr>
    <tr>
      <th>320</th>
      <td>Meta</td>
      <td>3697.132131</td>
      <td>454.331262</td>
      <td>454.331262</td>
      <td>4346.128001</td>
    </tr>
    <tr>
      <th>321</th>
      <td>Norte de Santander</td>
      <td>2563.139619</td>
      <td>298.300626</td>
      <td>298.300626</td>
      <td>3021.977390</td>
    </tr>
    <tr>
      <th>322</th>
      <td>Santander</td>
      <td>7760.037310</td>
      <td>1070.808852</td>
      <td>1070.808852</td>
      <td>9315.667410</td>
    </tr>
    <tr>
      <th>325</th>
      <td>Antioquia</td>
      <td>21953.168674</td>
      <td>3065.549319</td>
      <td>3065.549319</td>
      <td>26404.577247</td>
    </tr>
    <tr>
      <th>326</th>
      <td>Caldas</td>
      <td>2469.958954</td>
      <td>331.385995</td>
      <td>331.385995</td>
      <td>2947.459995</td>
    </tr>
    <tr>
      <th>327</th>
      <td>Caquetá</td>
      <td>699.336558</td>
      <td>93.969196</td>
      <td>93.969196</td>
      <td>840.723646</td>
    </tr>
    <tr>
      <th>328</th>
      <td>Huila</td>
      <td>2509.061696</td>
      <td>305.658099</td>
      <td>305.658099</td>
      <td>2954.094516</td>
    </tr>
    <tr>
      <th>329</th>
      <td>Quindío</td>
      <td>1501.457681</td>
      <td>186.130980</td>
      <td>186.130980</td>
      <td>1781.006913</td>
    </tr>
    <tr>
      <th>330</th>
      <td>Risaralda</td>
      <td>2924.100431</td>
      <td>425.589154</td>
      <td>425.589154</td>
      <td>3506.008387</td>
    </tr>
    <tr>
      <th>331</th>
      <td>Tolima</td>
      <td>3465.563225</td>
      <td>417.611342</td>
      <td>417.611342</td>
      <td>4098.594493</td>
    </tr>
    <tr>
      <th>334</th>
      <td>Cauca</td>
      <td>2014.618686</td>
      <td>271.689490</td>
      <td>271.689490</td>
      <td>2399.465146</td>
    </tr>
    <tr>
      <th>335</th>
      <td>Chocó</td>
      <td>519.875095</td>
      <td>73.863226</td>
      <td>73.863226</td>
      <td>628.983926</td>
    </tr>
    <tr>
      <th>336</th>
      <td>Nariño</td>
      <td>2658.365783</td>
      <td>360.233479</td>
      <td>360.233479</td>
      <td>3144.641794</td>
    </tr>
    <tr>
      <th>337</th>
      <td>Valle del Cauca</td>
      <td>15393.727881</td>
      <td>2120.596640</td>
      <td>2120.596640</td>
      <td>18422.826133</td>
    </tr>
    <tr>
      <th>340</th>
      <td>Amazonas</td>
      <td>197.694428</td>
      <td>27.190812</td>
      <td>27.190812</td>
      <td>237.935991</td>
    </tr>
    <tr>
      <th>341</th>
      <td>Arauca</td>
      <td>505.766970</td>
      <td>51.471997</td>
      <td>51.471997</td>
      <td>579.811058</td>
    </tr>
    <tr>
      <th>342</th>
      <td>Casanare</td>
      <td>2485.413461</td>
      <td>266.489950</td>
      <td>266.489950</td>
      <td>2829.910311</td>
    </tr>
    <tr>
      <th>343</th>
      <td>Guainía</td>
      <td>54.058691</td>
      <td>7.701078</td>
      <td>7.701078</td>
      <td>65.015466</td>
    </tr>
    <tr>
      <th>344</th>
      <td>Guaviare</td>
      <td>128.150608</td>
      <td>15.750413</td>
      <td>15.750413</td>
      <td>153.772697</td>
    </tr>
    <tr>
      <th>345</th>
      <td>Putumayo</td>
      <td>545.152859</td>
      <td>70.105575</td>
      <td>70.105575</td>
      <td>646.853667</td>
    </tr>
    <tr>
      <th>346</th>
      <td>Vaupés</td>
      <td>62.717409</td>
      <td>7.675454</td>
      <td>7.675454</td>
      <td>73.713707</td>
    </tr>
    <tr>
      <th>347</th>
      <td>Vichada</td>
      <td>60.391379</td>
      <td>6.325920</td>
      <td>6.325920</td>
      <td>70.014782</td>
    </tr>
  </tbody>
</table>
</div>


# Entregable 2
### Parte 1: Nueva versión Modelo Multidimensional
![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETLSem7/modelo.PNG)

Para la inclusión de la información del PIB, se realizaron las siguientes modificaciones al modelo:
- Se crea la dimensión DimInformaciónPIB, con manejo de historia tipo 2, que contiene la información del valor del PIB por año y departamento según la nueva base de datos.
- Se modifica la dimensión DimAeropuertoHistoria, incluyendo la llave IDPIB, la cual será la relación de la nueva información con el modelo actual

Las demas dimensiones y la tabla de hechos no se modifican

A continuación se presenta el script de creación de la dimensión nueva, y de la modificación de la dimensión DimAeropuertoHistoria

CREATE TABLE IF NOT EXISTS DimAeropuertoHistoria\
(\
    IDAeropuerto INT NOT NULL,\
    Sigla CHARACTER(3),\
    IATA CHARACTER(3),\
    NombreAeropuerto CHARACTER(50),\
    Municipio CHARACTER(50),\
    Departamento CHARACTER(50),\
    Categoria CHARACTER(50),\
    Latitud DOUBLE,\
    Longitud DOUBLE,\
    idMunicipio INT,\
    Propietario CHARACTER(50),\
    Explotador CHARACTER(50),\
    LongitudPista INT,\
    AnchoPista INT,\
    PBMO INT,\
    Elevacion INT,\
    Resolucion INT,\
    Clase CHARACTER(50),\
    Tipo CHARACTER(50),\
    GCD_Municipio CHARACTER(50),\
    GCD_Departamento CHARACTER(50),\
    FechaInicioVigencia DATE,\
    FechaFinVigencia DATE,\
    VersionDelRegistro CHARACTER(1),\
    Anio INT,\
    IDPIB INT,\ 
    PRIMARY KEY(IDAeropuerto)\
);\
\
CREATE TABLE IF NOT EXISTS DimInformacionPIB\
(\
    IDPIB INT NOT NULL,\
    PIB INT,\
    FechaInicioVigencia DATE,\
    FechaFinVigencia DATE,\
    VersionRegistro CHARACTER(1),\
    PRIMARY KEY(IDPIB)\
);\

### Parte 2: Código asociado al nuevo ETL

A continuación se presenta el codigo para la creación de la dimension nueva, y la modificación de la dimension DimAeropuertosHistoria

Se cargan nuevamente los archivos al modelo, incluyendo la nueva información

```python
dfvuelosnew = spark.read.format("csv").load("vuelos.csv",format="csv",sep=",",
                                         inferSchema='true',header='true')
dfaeropuertosconhistoria =spark.read.format("csv").load("aeropuertos.csv",format="csv",sep=",",
                                         inferSchema='true',header='true')
dfPIB=spark.read.format("csv").load("InformacionPIB.csv",format="csv",sep=",",
                                         inferSchema='true',header='true')
```
Se realizan las transformaciones necesarias a como viene de origen la información de PIB

```python
#TransformacionInformacionPIB
dfPIBUnpivot=dfPIB.withColumnRenamed("DEPARTAMENTOS","Departamento").withColumnRenamed("2014","Ano2014").withColumnRenamed("2015","Ano2015").withColumnRenamed("2016","Ano2016")\
             .withColumnRenamed("2017","Ano2017").withColumnRenamed("2018","Ano2018").withColumnRenamed("2019","Ano2019")\
             .withColumnRenamed("2020","Ano2020")
unpivotExpr = "stack(7, 'Ano2014',Ano2014, 'Ano2015', Ano2015, 'Ano2016', Ano2016,'Ano2017', Ano2017,'Ano2018', Ano2018,'Ano2019', Ano2019,'Ano2020', Ano2020) as (Anio,PIB)"
dfPIBUnpivot = dfPIBUnpivot.selectExpr("Codigo","Departamento", unpivotExpr).where("PIB is not null")    
dfPIBUnpivot=dfPIBUnpivot.withColumn('Anio', substring('Anio', 4,4))
dfPIBUnpivot=dfPIBUnpivot.withColumn('Departamento', 
    when(dfPIBUnpivot.Departamento.startswith('San Andrés'),'San Andrés islas') \
   .when(dfPIBUnpivot.Departamento.startswith('BOG'),'Bogotá, D.C.') \
   .otherwise(dfPIBUnpivot.Departamento))
```

Se divide la información por año para simular la carga de la información en el tiempo
```python
#Para el ejemplo del manejo de historia, se divide el datafranme de PIB por año, 
#con el fin de crear una base, y actualizaciones
dfBIPparte1 = dfPIBUnpivot.filter(dfPIBUnpivot.Anio=="2014")
dfBIPparte2 = dfPIBUnpivot.filter(dfPIBUnpivot.Anio=="2015")
dfBIPparte3 = dfPIBUnpivot.filter(dfPIBUnpivot.Anio=="2016")
dfBIPparte4 = dfPIBUnpivot.filter(dfPIBUnpivot.Anio=="2017")
dfBIPparte5 = dfPIBUnpivot.filter(dfPIBUnpivot.Anio=="2018")
```

Se crea la función que pemritirá cargar los nuevos datos cuando esten disponibles

```python
# Actualización tabla Dim InformacionPIB
from pyspark.sql.types import DateType
def actualizar_historia_PIB(df_a_cargar):
    
    tablaDWH=spark.read.format('jdbc')\
    .option('url', db_multidimensional_connection_string) \
    .option('dbtable', '''(SELECT *
    FROM  DimInformacionPIB) AS Temp_DimInformacionPIB''') \
    .option('user', user) \
    .option('password', passwd) \
    .option('driver', 'org.mariadb.jdbc.Driver') \
    .load()
    
    df=df_a_cargar.selectExpr('Departamento as Departamento', 'Anio as Anio', 'PIB as PIB')
    if tablaDWH.count()==0:
        
        df=df.withColumn("FechaInicioVigencia",lit("1900-01-01"))
        df=df.withColumn("FechaFinVigencia",lit("2300-01-01"))
        df=df.withColumn("VersionDelRegistro",lit("S"))
        df=df.dropDuplicates()
        df=df.sort(col("Departamento"))
        df = df.coalesce(1).withColumn("IDPIB", mid())
        df.createOrReplaceTempView("df")
        df = spark.sql("SELECT INT(IDPIB),STRING(Departamento),INT(PIB), DATE(FechaInicioVigencia),\
                       DATE(FechaFinVigencia), STRING(VersionDelRegistro),INT(Anio) from df")
        
        df.toPandas().to_csv('ModelExt/DimInformacionPIB.csv')
        x=df.count()
        df.select('*').write.format('jdbc') \
          .mode('overwrite') \
          .option('url', db_multidimensional_connection_string) \
          .option('dbtable', 'DimInformacionPIB') \
          .option('user', user) \
          .option('password', passwd) \
          .option('driver', 'org.mariadb.jdbc.Driver') \
          .save()
    else:
        tablaDWH.persist()
        df_fechas_antiguas=tablaDWH.selectExpr('Departamento','Departamento as DepartamentoAnt')
        df_fechas_antiguas=df_fechas_antiguas.dropDuplicates()
        df_nuevo=df.selectExpr('Departamento','Anio as AnioNuevo')
        df_nuevo=df_nuevo.dropDuplicates()
        df_temp=tablaDWH.join(df_nuevo, how = 'left', on = 'Departamento')
        #registros que no tienen actualizacion
        df_temp.persist()
        df_mantener=df_temp.filter(df_temp.AnioNuevo.isNull())
        df_mantener=df_mantener.drop('AnioNuevo')
        df_mantener=df_mantener.withColumn("Origen",lit("Mantener"))
        #registros que si tienen actualización
        df_actualizar=df_temp.filter(df_temp.AnioNuevo.isNotNull())
        #registros viejos que no van a cambiar
        df_actualizar.persist()
        df_actualizar_registrosviejos=df_actualizar.filter(df_actualizar.VersionDelRegistro=="N")
        df_actualizar_registrosviejos=df_actualizar_registrosviejos.drop('AnioNuevo')
        #actualización de registros que eran vigentes
        df_actualizar_registrosvigentes=df_actualizar.filter(df_actualizar.VersionDelRegistro=="S")
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.withColumn("VersionDelRegistro",lit("N"))
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.withColumn("FechaFinVigencia",
                                                                                    sf.concat(sf.col('Anio'),sf.lit('-12-31'))
                                                                                   )    
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.drop('AnioNuevo')
        #registros nuevos para ingresar a la base
        #Encontar llave máxima
        max_key = tablaDWH.agg({"IDPIB": "max"}).collect()[0][0]
        df_nuevos_registros=df.alias('df_nuevos_registros')
        df_nuevos_registros=df_nuevos_registros.join(df_fechas_antiguas,how = 'left', on = 'Departamento')
        df_nuevos_registros=df_nuevos_registros.withColumn("FechaInicioVigencia",when(df_nuevos_registros.DepartamentoAnt.isNull(),\
                                                                                     '1900-01-01')\
                                                           .otherwise(sf.concat(sf.col('Anio'),sf.lit('-01-01'))))
        df_nuevos_registros=df_nuevos_registros.withColumn("FechaFinVigencia",lit("2300-01-01"))
        df_nuevos_registros=df_nuevos_registros.withColumn("VersionDelRegistro",lit("S"))
        df_nuevos_registros = df_nuevos_registros.withColumn('IDPIB',  mid() + max_key+1)
        #unir en un solo dataframe
        df_mantener.createOrReplaceTempView("df_mantener")
        df_mantener = spark.sql("SELECT INT(IDPIB) ,STRING(Departamento),INT(PIB), DATE(FechaInicioVigencia),\
                       DATE(FechaFinVigencia), STRING(VersionDelRegistro),INT(Anio) from df_mantener")
        
        df_actualizar_registrosviejos.createOrReplaceTempView("df_actualizar_registrosviejos")
        df_actualizar_registrosviejos = spark.sql("SELECT INT(IDPIB) ,STRING(Departamento),INT(PIB), DATE(FechaInicioVigencia),\
                       DATE(FechaFinVigencia), STRING(VersionDelRegistro),INT(Anio) from df_actualizar_registrosviejos")
        
        df_actualizar_registrosvigentes.createOrReplaceTempView("df_actualizar_registrosvigentes")
        df_actualizar_registrosvigentes = spark.sql("SELECT INT(IDPIB) ,STRING(Departamento),INT(PIB), DATE(FechaInicioVigencia),\
                       DATE(FechaFinVigencia), STRING(VersionDelRegistro),INT(Anio) from df_actualizar_registrosvigentes")
        
        df_nuevos_registros.createOrReplaceTempView("df_nuevos_registros")
        df_nuevos_registros = spark.sql("SELECT INT(IDPIB) ,STRING(Departamento),INT(PIB), DATE(FechaInicioVigencia),\
                       DATE(FechaFinVigencia), STRING(VersionDelRegistro),INT(Anio) from df_nuevos_registros")
        
        df2 = df_nuevos_registros.union(df_mantener)
        df2 = df2.union(df_actualizar_registrosviejos)
        df2 = df2.union(df_actualizar_registrosvigentes)
        df2.toPandas().to_csv('ModelExt/DimInformacionPIB.csv')
        x=df2.count()
        df2.select('*').write.format('jdbc') \
          .mode('overwrite') \
          .option('url', db_multidimensional_connection_string) \
          .option('dbtable', 'DimInformacionPIB') \
          .option('user', user) \
          .option('password', passwd) \
          .option('driver', 'org.mariadb.jdbc.Driver') \
          .save()
    return x
```

Finalmente se actualiza la función que carga la historia de la información de los aeropuertos, con el fin de crear la nueva columna IDPIB

```python
# Actualización tabla DimAeropuertoHistoria
from pyspark.sql.types import DateType
def actualizar_historia_aeropuertos(df_a_cargar):
    
    tablaDWH=spark.read.format('jdbc')\
    .option('url', db_multidimensional_connection_string) \
    .option('dbtable', '''(SELECT *
    FROM  DimAeropuertoHistoria) AS Temp_DimAeropuertoHistoria''') \
    .option('user', user) \
    .option('password', passwd) \
    .option('driver', 'org.mariadb.jdbc.Driver') \
    .load()

    
    InfoPIB=spark.read.format('jdbc')\
    .option('url', db_multidimensional_connection_string) \
    .option('dbtable', '''(SELECT *
    FROM  DimInformacionPIB) AS Temp_DimInformacionPIB''') \
    .option('user', user) \
    .option('password', passwd) \
    .option('driver', 'org.mariadb.jdbc.Driver') \
    .load()
    InfoPIB.createOrReplaceTempView("InfoPIB")
    
    df=df_a_cargar.selectExpr('sigla as Sigla', 'iata as IATA', 'nombre as NombreAeropuerto',
                                          'municipio as Municipio','departamento as Departamento', 'categoria as Categoria',
                                           'latitud as Latitud','longitud as Longitud', 'propietario as Propietario',
                                           'explotador as Explotador','longitud_pista as LongitudPista',
                                           'ancho_pista as AnchoPista', 'pbmo as PBMO', 'elevacion as Elevacion',
                                           'resolucion as Resolucion','clase as Clase', 'tipo as Tipo', 
                                           'gcd_municipio as GCD_Municipio', 'gcd_departamento as GCD_Departamento',
                                           'Ano as Anio')
    if tablaDWH.count()==0:
        
        df=df.withColumn("FechaInicioVigencia",lit("1900-01-01"))
        df=df.withColumn("FechaFinVigencia",lit("2300-01-01"))
        df=df.withColumn("VersionDelRegistro",lit("S"))
        df=df.dropDuplicates()
        df=df.sort(col("Sigla"))
        df = df.coalesce(1).withColumn("IDAeropuerto", mid())
        df.createOrReplaceTempView("df")
        df = spark.sql("SELECT INT(IDAeropuerto), STRING(Sigla), STRING(IATA), STRING(NombreAeropuerto),\
                        STRING(Categoria),DOUBLE(Latitud), DOUBLE(Longitud),STRING(Municipio), STRING(df.Departamento), \
                         STRING(Propietario),STRING(Explotador),INT(LongitudPista), INT(AnchoPista),\
                        STRING(PBMO),INT(Elevacion), STRING(Resolucion), STRING(Clase),\
                        STRING(Tipo),STRING(GCD_Municipio), STRING(GCD_Departamento), DATE(df.FechaInicioVigencia),\
                       DATE(df.FechaFinVigencia), STRING(df.VersionDelRegistro),INT(df.Anio), INT(InfoPIB.IDPIB) from df\
                       left join InfoPIB on InfoPIB.Departamento= df.Departamento and\
                             InfoPIB.Anio= df.Anio")
        
        df.toPandas().to_csv('ModelExt/DimAeropuertoHistoria.csv')
        x=df.count()
        df.select('*').write.format('jdbc') \
          .mode('overwrite') \
          .option('url', db_multidimensional_connection_string) \
          .option('dbtable', 'DimAeropuertoHistoria') \
          .option('user', user) \
          .option('password', passwd) \
          .option('driver', 'org.mariadb.jdbc.Driver') \
          .save()
    else:
        tablaDWH.persist()
        df_fechas_antiguas=tablaDWH.selectExpr('Sigla','Sigla as SiglaAnt')
        df_fechas_antiguas=df_fechas_antiguas.dropDuplicates()
        df_nuevo=df.selectExpr('Sigla','Anio as AnioNuevo')
        df_nuevo=df_nuevo.dropDuplicates()
        df_temp=tablaDWH.join(df_nuevo, how = 'left', on = 'Sigla')
        #registros que no tienen actualizacion
        df_temp.persist()
        df_mantener=df_temp.filter(df_temp.AnioNuevo.isNull())
        df_mantener=df_mantener.drop('AnioNuevo')
        df_mantener=df_mantener.withColumn("Origen",lit("Mantener"))
        #registros que si tienen actualización
        df_actualizar=df_temp.filter(df_temp.AnioNuevo.isNotNull())
        #registros viejos que no van a cambiar
        df_actualizar.persist()
        df_actualizar_registrosviejos=df_actualizar.filter(df_actualizar.VersionDelRegistro=="N")
        df_actualizar_registrosviejos=df_actualizar_registrosviejos.drop('AnioNuevo')
        #actualización de registros que eran vigentes
        df_actualizar_registrosvigentes=df_actualizar.filter(df_actualizar.VersionDelRegistro=="S")
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.withColumn("VersionDelRegistro",lit("N"))
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.withColumn("FechaFinVigencia",
                                                                                    sf.concat(sf.col('AnioNuevo')-1,sf.lit('-12-31'))
                                                                                   )    
        df_actualizar_registrosvigentes=df_actualizar_registrosvigentes.drop('AnioNuevo')
        #registros nuevos para ingresar a la base
        #Encontar llave máxima
        max_key = tablaDWH.agg({"IDAeropuerto": "max"}).collect()[0][0]
        df_nuevos_registros=df.alias('df_nuevos_registros')
        df_nuevos_registros=df_nuevos_registros.join(df_fechas_antiguas,how = 'left', on = 'Sigla')
        df_nuevos_registros=df_nuevos_registros.withColumn("FechaInicioVigencia",when(df_nuevos_registros.SiglaAnt.isNull(),\
                                                                                     '1900-01-01')\
                                                           .otherwise(sf.concat(sf.col('Anio'),sf.lit('-01-01'))))
        df_nuevos_registros=df_nuevos_registros.withColumn("FechaFinVigencia",lit("2300-01-01"))
        df_nuevos_registros=df_nuevos_registros.withColumn("VersionDelRegistro",lit("S"))
        df_nuevos_registros = df_nuevos_registros.withColumn('IDAeropuerto',  mid() + max_key+1)
        #unir en un solo dataframe
        df_mantener.createOrReplaceTempView("df_mantener")
        df_mantener = spark.sql("SELECT INT(IDAeropuerto), STRING(Sigla), STRING(IATA), STRING(NombreAeropuerto),\
                        STRING(Categoria),DOUBLE(Latitud), DOUBLE(Longitud),STRING(Municipio), STRING(df_mantener.Departamento), \
                         STRING(Propietario),STRING(Explotador),INT(LongitudPista), INT(AnchoPista),\
                        STRING(PBMO),INT(Elevacion), STRING(Resolucion), STRING(Clase),\
                        STRING(Tipo),STRING(GCD_Municipio), STRING(GCD_Departamento), DATE(df_mantener.FechaInicioVigencia),\
                       DATE(df_mantener.FechaFinVigencia), STRING(df_mantener.VersionDelRegistro),INT(df_mantener.Anio), INT(InfoPIB.IDPIB) from df_mantener\
                       left join InfoPIB on InfoPIB.Departamento= df_mantener.Departamento and\
                             InfoPIB.Anio= df_mantener.Anio")
        
        df_actualizar_registrosviejos.createOrReplaceTempView("df_actualizar_registrosviejos")
        df_actualizar_registrosviejos = spark.sql("SELECT INT(IDAeropuerto), STRING(Sigla), STRING(IATA), STRING(NombreAeropuerto),\
                        STRING(Categoria),DOUBLE(Latitud), DOUBLE(Longitud),STRING(Municipio), STRING(df_actualizar_registrosviejos.Departamento), \
                         STRING(Propietario),STRING(Explotador),INT(LongitudPista), INT(AnchoPista),\
                        STRING(PBMO),INT(Elevacion), STRING(Resolucion), STRING(Clase),\
                        STRING(Tipo),STRING(GCD_Municipio), STRING(GCD_Departamento), DATE(df_actualizar_registrosviejos.FechaInicioVigencia),\
                       DATE(df_actualizar_registrosviejos.FechaFinVigencia), STRING(df_actualizar_registrosviejos.VersionDelRegistro),INT(df_actualizar_registrosviejos.Anio), INT(InfoPIB.IDPIB) from df_actualizar_registrosviejos\
                       left join InfoPIB on InfoPIB.Departamento= df_actualizar_registrosviejos.Departamento and\
                             InfoPIB.Anio= df_actualizar_registrosviejos.Anio")
        
        df_actualizar_registrosvigentes.createOrReplaceTempView("df_actualizar_registrosvigentes")
        df_actualizar_registrosvigentes = spark.sql("SELECT INT(IDAeropuerto), STRING(Sigla), STRING(IATA), STRING(NombreAeropuerto),\
                        STRING(Categoria),DOUBLE(Latitud), DOUBLE(Longitud),STRING(Municipio), STRING(df_actualizar_registrosvigentes.Departamento), \
                         STRING(Propietario),STRING(Explotador),INT(LongitudPista), INT(AnchoPista),\
                        STRING(PBMO),INT(Elevacion), STRING(Resolucion), STRING(Clase),\
                        STRING(Tipo),STRING(GCD_Municipio), STRING(GCD_Departamento), DATE(df_actualizar_registrosvigentes.FechaInicioVigencia),\
                       DATE(df_actualizar_registrosvigentes.FechaFinVigencia), STRING(df_actualizar_registrosvigentes.VersionDelRegistro),INT(df_actualizar_registrosvigentes.Anio), INT(InfoPIB.IDPIB) from df_actualizar_registrosvigentes\
                       left join InfoPIB on InfoPIB.Departamento= df_actualizar_registrosvigentes.Departamento and\
                             InfoPIB.Anio= df_actualizar_registrosvigentes.Anio")
        
        df_nuevos_registros.createOrReplaceTempView("df_nuevos_registros")
        df_nuevos_registros = spark.sql("SELECT INT(IDAeropuerto), STRING(Sigla), STRING(IATA), STRING(NombreAeropuerto),\
                        STRING(Categoria),DOUBLE(Latitud), DOUBLE(Longitud),STRING(Municipio), STRING(df_nuevos_registros.Departamento), \
                         STRING(Propietario),STRING(Explotador),INT(LongitudPista), INT(AnchoPista),\
                        STRING(PBMO),INT(Elevacion), STRING(Resolucion), STRING(Clase),\
                        STRING(Tipo),STRING(GCD_Municipio), STRING(GCD_Departamento), DATE(df_nuevos_registros.FechaInicioVigencia),\
                       DATE(df_nuevos_registros.FechaFinVigencia), STRING(df_nuevos_registros.VersionDelRegistro),INT(df_nuevos_registros.Anio), INT(InfoPIB.IDPIB) from df_nuevos_registros\
                       left join InfoPIB on InfoPIB.Departamento= df_nuevos_registros.Departamento and\
                             InfoPIB.Anio= df_nuevos_registros.Anio")
        
        df2 = df_nuevos_registros.union(df_mantener)
        df2 = df2.union(df_actualizar_registrosviejos)
        df2 = df2.union(df_actualizar_registrosvigentes)
        
        df2.toPandas().to_csv('ModelExt/DimAeropuertoHistoria.csv')
        x=df2.count()
        df2.select('*').write.format('jdbc') \
          .mode('overwrite') \
          .option('url', db_multidimensional_connection_string) \
          .option('dbtable', 'DimAeropuertoHistoria') \
          .option('user', user) \
          .option('password', passwd) \
          .option('driver', 'org.mariadb.jdbc.Driver') \
          .save()
    return x
```


El resultado total del ejercicio se puede consultar en el siguiente enlace

[ETL notebook Jupyter](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETLSem7/ETLAeropuertosInfoExt.ipynb)\
[ETL PDF](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETLSem7/ETLAeropuertosInfoExt.pdf)

### Parte 3: Resultados Base de Datos

Se presenta los prmeros 5 registros de las tablas creadas en la base de datos de sql server

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETLSem7/tablasfinales.PNG)

al igual quer la información de columnas y filas de dichas tablas

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/CreacionETLSem7/detalle.PNG)


Copia de la base de datos final

[Base de datos version3](https://drive.google.com/file/d/1d2-di5oF46GcOa_fI9Z-ssMpBt-NAqAR/view?usp=sharing)

# Entregable 3

### Parte 1: Documentación de nuevos análisis
En el archivo adjunto se puede observar la documentación de los nuevos análisis propuestos en la hoja Temas analíticos Bloque 1.
[Temas analíticos Bloque 1](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Plantilla-Hoja%20Temas%20anal%C3%ADticos.xlsx)


### Parte 2: Documentación correspondiente a los análisis

### Análisis 1: Relación entre PIB y número de pasajeros 

Para este análisis se desarrolló un tablero de control el cual se encuentra desplegado en PowerBi. [Link al tablero](https://app.powerbi.com/view?r=eyJrIjoiNzM5MzIzYzMtY2E1Yy00MDg3LWI3ODYtMzQ3NDVlNGE5OGRmIiwidCI6IjQ0ODhlODRkLWI3NjMtNDUzOC1hY2EyLWU1ZTEwNGNlNTI0NiIsImMiOjN9)

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Bloque%201%20semana%207/tablero%201.PNG)

### Análisis 2: Variaciones del PIB vs Infraestructura y comportamiento en vuelos

Para este análisis se desarrolló un análisis OLAP que se encuentra desplegado en Excel. [Link al OLAP](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/OLAP%20Fuente%20Ext.xlsx)

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Imagen%20OLAP%20Fuente%20Ext.png)

#### Publicación en el padlet 

![](https://github.com/jglobaton10/Entregas_grupales_ETL/blob/main/Bloque%202%20semana%207/Prueba%20de%20publicaci%C3%B3n%20en%20el%20padlet.png)









