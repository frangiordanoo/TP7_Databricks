# Databricks notebook source
# MAGIC %md
# MAGIC # TP 7 · Introducción a Databricks y procesamiento de datos con Apache Spark
# MAGIC **Materia:** Análisis de Datos en la Nube
# MAGIC **Alumnos:** Francisco Giordano, Facundo Fornes, Gonzalo Lorca, Renzo Suarez
# MAGIC
# MAGIC Este notebook recorre un proceso **ETL completo** (extracción, transformación y carga) sobre un dataset de
# MAGIC ventas de una cadena de comercios, usando **PySpark**, **Spark SQL** y **Delta Lake**:
# MAGIC
# MAGIC | Etapa | Contenido |
# MAGIC |---|---|
# MAGIC | 1 | Configuración del entorno en Databricks y primeros comandos en Python y SQL |
# MAGIC | 2 | Carga de archivos CSV y exploración con Spark SQL |
# MAGIC | 3 | Transformaciones: duplicados, nulos, columnas calculadas, filtros, agregaciones y joins |
# MAGIC | 4 | Almacenamiento en Delta Lake, lectura y validación de integridad |
# MAGIC | 5 | Visualizaciones (barras y líneas) y conclusiones |
# MAGIC | 6 | Resumen del proceso y resultados |
# MAGIC
# MAGIC **Dataset elegido.** Un dataset de *ventas* con tres archivos CSV (`ventas.csv`, `productos.csv`, `sucursales.csv`).
# MAGIC Lo elegimos así porque la consigna pide limpiar duplicados y nulos y hacer *joins*, y datasets clásicos como Iris
# MAGIC son una sola tabla ya limpia: no permiten practicar nada de eso. Los datos son **sintéticos** (se generan
# MAGIC con una semilla fija en la Etapa 2, así que son reproducibles) e incluyen a propósito duplicados, nulos y valores inválidos
# MAGIC como los que aparecen en datos reales.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 1 · Configuración del entorno
# MAGIC
# MAGIC **Pasos realizados en Databricks** (parte manual):
# MAGIC 1. Crear una cuenta gratuita en <https://www.databricks.com/learn/free-edition> (Databricks **Free Edition**, que
# MAGIC    reemplaza a la antigua Community Edition).
# MAGIC 2. Ingresar al *workspace* y crear un notebook nuevo (**+ New → Notebook**), lenguaje por defecto **Python**.
# MAGIC 3. Asociar el notebook al cómputo. En Free Edition el cómputo es **serverless**: no se crea ni se configura un
# MAGIC    clúster a mano, el notebook se conecta solo a un clúster administrado por Databricks (en Community Edition
# MAGIC    había que crear un clúster desde *Compute* y esperar a que arrancara).
# MAGIC
# MAGIC > En Databricks el notebook ya trae una sesión de Spark lista en la variable `spark`; no hay que crearla.
# MAGIC > También están disponibles `display()` (tablas y gráficos) y `dbutils` (utilidades de archivos).
# MAGIC
# MAGIC Las dos celdas siguientes son los primeros comandos de prueba, uno en **Python** y otro en **SQL**
# MAGIC (cada celda puede usar un lenguaje distinto con la "magia" `%sql`, `%python`, `%md`).

# COMMAND ----------

# Primer comando en Python: versión de Spark y de Python en uso
import sys
print("Hola Databricks!")
print("Versión de Spark :", spark.version)
print("Versión de Python:", sys.version.split()[0])

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Primer comando en SQL: una consulta simple, sin tablas
# MAGIC SELECT 'Hola desde Spark SQL' AS saludo, current_date() AS hoy, 1 + 1 AS suma

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuración común del notebook
# MAGIC La celda siguiente importa las librerías, detecta si estamos en Databricks y define **dónde se guardan los archivos**.
# MAGIC
# MAGIC * En Databricks los archivos se guardan en un **Volume** de Unity Catalog (`/Volumes/<catálogo>/<esquema>/<volumen>`),
# MAGIC   que es la forma actual de manejar archivos en Free Edition (el sistema de archivos DBFS público está deshabilitado).
# MAGIC   Se usan el catálogo y el esquema que tenga el workspace por defecto (en Free Edition: `workspace.default`).
# MAGIC * Si el notebook se ejecuta fuera de Databricks (por ejemplo, para probarlo en una PC con PySpark) usa una carpeta local.

# COMMAND ----------

import os, csv, random
from datetime import date, timedelta

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, DateType)
import matplotlib.pyplot as plt
import pandas as pd

# ¿Estamos en Databricks? (dbutils solo existe ahí)
try:
    dbutils
    ES_DATABRICKS = True
except NameError:
    ES_DATABRICKS = False

if ES_DATABRICKS:
    # Catálogo y esquema por defecto del workspace (en Free Edition: workspace / default)
    CATALOGO = spark.catalog.currentCatalog()
    ESQUEMA = spark.catalog.currentDatabase()
    VOLUMEN = "tp7_datos"
    # Volume donde guardamos los CSV (se crea una sola vez)
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{ESQUEMA}.{VOLUMEN}")
    RUTA_DATOS = f"/Volumes/{CATALOGO}/{ESQUEMA}/{VOLUMEN}"
    print(f"Entorno: Databricks | tablas en {CATALOGO}.{ESQUEMA} | archivos en {RUTA_DATOS}")
else:
    # Solo para pruebas locales: carpeta relativa y display() simplificado
    RUTA_DATOS = "tp7_local_datos"
    os.makedirs(RUTA_DATOS, exist_ok=True)
    def display(df):
        df.show(20, truncate=False)
    print("Entorno: local (fuera de Databricks) | archivos en", RUTA_DATOS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 2 · Carga y exploración de datos
# MAGIC
# MAGIC ### 2.1 Obtención de los CSV
# MAGIC Los tres archivos CSV (`ventas.csv`, `productos.csv`, `sucursales.csv`) tienen que estar en el Volume.
# MAGIC Hay dos formas de tenerlos:
# MAGIC
# MAGIC * **Opción A (automática):** la celda siguiente los **genera** si todavía no existen. Los datos son sintéticos y
# MAGIC   se crean con una semilla fija (`random.Random(2024)`), por lo que siempre salen idénticos.
# MAGIC * **Opción B (manual):** subir los archivos de la carpeta `datos/` del proyecto desde la interfaz:
# MAGIC   *Catalog → workspace → default → Volumes → tp7_datos → Upload to this volume*. Si los archivos ya están,
# MAGIC   la celda siguiente no los toca.
# MAGIC
# MAGIC Características del dataset (se verán en la exploración): ~5.000 ventas durante 2024, 20 productos en 5 categorías y
# MAGIC 5 sucursales en 4 regiones. A propósito tiene **filas duplicadas, valores nulos y cantidades inválidas**.

# COMMAND ----------

# Generador de los CSV de ventas (datos sintéticos y reproducibles)
def generar_csvs(ruta):
    rnd = random.Random(2024)

    # --- productos.csv (dimensión): id, nombre, categoría, precio de lista y costo ---
    catalogo = [
        ("Electrónica", [("Auriculares Bluetooth", 45000), ("Smartwatch", 120000),
                         ("Teclado mecánico", 60000), ("Parlante portátil", 55000)]),
        ("Hogar",       [("Licuadora", 70000), ("Aspiradora", 150000),
                         ("Juego de sábanas", 38000), ("Cafetera", 90000)]),
        ("Indumentaria",[("Campera", 85000), ("Zapatillas", 95000),
                         ("Remera", 18000), ("Jean", 52000)]),
        ("Librería",    [("Cuaderno", 6000), ("Set de lapiceras", 4500),
                         ("Mochila", 40000), ("Agenda", 9000)]),
        ("Deportes",    [("Pelota de fútbol", 28000), ("Bicicleta rodado 29", 320000),
                         ("Set de pesas", 25000), ("Colchoneta", 22000)]),
    ]
    productos, n = [], 1
    for categoria, items in catalogo:
        for nombre, precio in items:
            costo = round(precio * rnd.uniform(0.55, 0.75), 2)
            productos.append((f"P{n:03d}", nombre, categoria, float(precio), costo))
            n += 1

    # --- sucursales.csv (dimensión) ---
    sucursales = [("Buenos Aires", "AMBA"), ("Córdoba", "Centro"), ("Rosario", "Centro"),
                  ("Mendoza", "Cuyo"), ("Tucumán", "NOA")]
    peso_sucursal = [0.35, 0.22, 0.18, 0.13, 0.12]

    # --- ventas.csv (hechos): más ventas en fin de año, productos baratos se venden más ---
    peso_mes = [0.80, 0.75, 0.90, 0.95, 1.00, 1.00, 1.10, 0.95, 1.00, 1.05, 1.25, 1.50]
    peso_producto = [1.0 / (p[3] ** 0.5) for p in productos]
    medios = ["Tarjeta de crédito", "Tarjeta de débito", "Efectivo", "Transferencia", "Mercado Pago"]
    filas = []
    for i in range(1, 5001):
        mes = rnd.choices(range(1, 13), weights=peso_mes)[0]
        dias_mes = (date(2024, mes % 12 + 1, 1) - timedelta(days=1)).day if mes < 12 else 31
        fecha = date(2024, mes, rnd.randint(1, dias_mes))
        prod = rnd.choices(productos, weights=peso_producto)[0]
        suc = rnd.choices(sucursales, weights=peso_sucursal)[0][0]
        cantidad = rnd.choices([1, 2, 3, 4], weights=[60, 25, 10, 5])[0]
        descuento = rnd.choice([0, 0, 0, 5, 10, 15, 20])
        filas.append([f"V{i:05d}", fecha.isoformat(), prod[0], suc, cantidad,
                      prod[3], float(descuento), rnd.choice(medios)])

    # --- "ensuciamos" los datos como pasa en la realidad ---
    for f in rnd.sample(filas, 150):  f[5] = ""        # precio_unitario faltante
    for f in rnd.sample(filas, 50):   f[4] = ""        # cantidad faltante
    for f in rnd.sample(filas, 100):  f[6] = ""        # descuento_pct faltante
    for f in rnd.sample(filas, 150):  f[7] = ""        # medio_pago faltante
    for f in rnd.sample(filas, 25):   f[4] = rnd.choice([0, -1])   # cantidades inválidas
    filas += [list(f) for f in rnd.sample(filas, 120)]            # 120 filas duplicadas
    rnd.shuffle(filas)

    def escribir(nombre, encabezado, datos):
        with open(f"{ruta}/{nombre}", "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(encabezado)
            w.writerows(datos)

    escribir("ventas.csv", ["id_venta", "fecha", "id_producto", "sucursal", "cantidad",
                            "precio_unitario", "descuento_pct", "medio_pago"], filas)
    escribir("productos.csv", ["id_producto", "nombre", "categoria", "precio_lista", "costo"], productos)
    escribir("sucursales.csv", ["sucursal", "region"], sucursales)


# Solo se generan si no existen (por ejemplo, si ya se subieron a mano)
if not all(os.path.exists(f"{RUTA_DATOS}/{a}") for a in ["ventas.csv", "productos.csv", "sucursales.csv"]):
    generar_csvs(RUTA_DATOS)
    print("CSV generados en", RUTA_DATOS)
else:
    print("Los CSV ya existían en", RUTA_DATOS)
print(sorted(os.listdir(RUTA_DATOS)))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 Lectura con Spark
# MAGIC Se define el **esquema explícito** de cada archivo (en lugar de `inferSchema`) para controlar los tipos de dato
# MAGIC (por ejemplo `fecha` como `DateType`) y evitar una pasada extra por los archivos. Los valores vacíos del CSV se leen como `null`.

# COMMAND ----------

# Esquemas explícitos
esquema_ventas = StructType([
    StructField("id_venta",        StringType()),
    StructField("fecha",           DateType()),
    StructField("id_producto",     StringType()),
    StructField("sucursal",        StringType()),
    StructField("cantidad",        IntegerType()),
    StructField("precio_unitario", DoubleType()),
    StructField("descuento_pct",   DoubleType()),
    StructField("medio_pago",      StringType()),
])
esquema_productos = StructType([
    StructField("id_producto",  StringType()),
    StructField("nombre",       StringType()),
    StructField("categoria",    StringType()),
    StructField("precio_lista", DoubleType()),
    StructField("costo",        DoubleType()),
])
esquema_sucursales = StructType([
    StructField("sucursal", StringType()),
    StructField("region",   StringType()),
])

def leer_csv(nombre, esquema):
    # header=True: la primera fila es el encabezado
    return spark.read.option("header", True).schema(esquema).csv(f"{RUTA_DATOS}/{nombre}")

ventas_raw     = leer_csv("ventas.csv", esquema_ventas)
productos      = leer_csv("productos.csv", esquema_productos)
sucursales     = leer_csv("sucursales.csv", esquema_sucursales)

# Primeras filas y estructura
print("Primeras filas de ventas:")
display(ventas_raw.limit(10))
ventas_raw.printSchema()
print("Filas en ventas.csv:", ventas_raw.count())

# COMMAND ----------

# Las otras dos tablas (dimensiones)
print("productos:");  display(productos)
print("sucursales:"); display(sucursales)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 Consultas básicas con Spark SQL
# MAGIC Para consultar con SQL se registra el DataFrame como **vista temporal**; desde ese momento se puede usar
# MAGIC en celdas `%sql` o con `spark.sql(...)`.

# COMMAND ----------

# Vistas temporales para usar SQL sobre los DataFrames
ventas_raw.createOrReplaceTempView("ventas_raw")
productos.createOrReplaceTempView("productos")
sucursales.createOrReplaceTempView("sucursales")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Cuántas filas hay y cuántos id_venta distintos? (si difieren, hay duplicados)
# MAGIC SELECT COUNT(*)                                AS filas,
# MAGIC        COUNT(DISTINCT id_venta)                AS ids_distintos,
# MAGIC        COUNT(*) - COUNT(DISTINCT id_venta)     AS filas_repetidas,
# MAGIC        MIN(fecha)                              AS primera_fecha,
# MAGIC        MAX(fecha)                              AS ultima_fecha
# MAGIC FROM ventas_raw

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Cuántos nulos hay en cada columna? (count_if cuenta las filas que cumplen la condición)
# MAGIC SELECT count_if(id_venta IS NULL)        AS id_venta,
# MAGIC        count_if(fecha IS NULL)           AS fecha,
# MAGIC        count_if(id_producto IS NULL)     AS id_producto,
# MAGIC        count_if(sucursal IS NULL)        AS sucursal,
# MAGIC        count_if(cantidad IS NULL)        AS cantidad,
# MAGIC        count_if(precio_unitario IS NULL) AS precio_unitario,
# MAGIC        count_if(descuento_pct IS NULL)   AS descuento_pct,
# MAGIC        count_if(medio_pago IS NULL)      AS medio_pago,
# MAGIC        count_if(cantidad <= 0)           AS cantidad_invalida
# MAGIC FROM ventas_raw

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Ventas y unidades por sucursal (sobre los datos "crudos", todavía sin limpiar)
# MAGIC SELECT sucursal, COUNT(*) AS ventas, SUM(cantidad) AS unidades
# MAGIC FROM ventas_raw
# MAGIC GROUP BY sucursal
# MAGIC ORDER BY ventas DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Distribución por medio de pago (se ve el valor nulo como una categoría más)
# MAGIC SELECT medio_pago, COUNT(*) AS ventas
# MAGIC FROM ventas_raw
# MAGIC GROUP BY medio_pago
# MAGIC ORDER BY ventas DESC

# COMMAND ----------

# MAGIC %md
# MAGIC **Qué muestra la exploración:** hay más filas que `id_venta` distintos (**duplicados exactos**), nulos en `cantidad`,
# MAGIC `precio_unitario`, `descuento_pct` y `medio_pago`, y algunas cantidades `<= 0` (errores de carga o devoluciones mal
# MAGIC cargadas). Esto es lo que se arregla en la Etapa 3.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 3 · Transformaciones de datos
# MAGIC
# MAGIC Plan de limpieza, con el criterio aplicado a cada problema:
# MAGIC
# MAGIC | Problema | Decisión |
# MAGIC |---|---|
# MAGIC | Filas duplicadas (idénticas) | `dropDuplicates()` |
# MAGIC | `cantidad` nula | Se **descarta** la fila: sin cantidad no se puede calcular el ingreso y no hay forma razonable de estimarla |
# MAGIC | `cantidad` ≤ 0 | Se **filtra**: no son ventas válidas |
# MAGIC | `precio_unitario` nulo | Se **imputa** con el `precio_lista` del producto (se obtiene con un *join*) |
# MAGIC | `descuento_pct` nulo | Se asume **0 %** (sin descuento) |
# MAGIC | `medio_pago` nulo | Se reemplaza por `"Sin dato"` |

# COMMAND ----------

# 3.1 Eliminar duplicados
n_inicial = ventas_raw.count()
ventas_sin_dup = ventas_raw.dropDuplicates()
n_sin_dup = ventas_sin_dup.count()
print(f"Filas iniciales: {n_inicial} | sin duplicados: {n_sin_dup} | duplicados eliminados: {n_inicial - n_sin_dup}")

# Control: tras quitar duplicados exactos, cada id_venta debe aparecer una sola vez
ids_repetidos = n_sin_dup - ventas_sin_dup.select("id_venta").distinct().count()
print("id_venta que siguen repetidos:", ids_repetidos)

# COMMAND ----------

# 3.2 Manejo de nulos y valores inválidos
# (a) Conteo de nulos por columna, antes de tratarlos
print("Nulos por columna (después de quitar duplicados):")
display(ventas_sin_dup.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in ventas_sin_dup.columns]))

# (b) Sin cantidad o con cantidad <= 0 no hay venta válida: se descartan esas filas
ventas_validas = (ventas_sin_dup
                  .dropna(subset=["cantidad"])
                  .filter(F.col("cantidad") > 0))
n_validas = ventas_validas.count()
print(f"Filas descartadas por cantidad nula o inválida: {n_sin_dup - n_validas} | quedan {n_validas}")

# COMMAND ----------

# 3.3 Join con productos y sucursales (tablas pequeñas -> broadcast)
# left join: se conservan todas las ventas aunque no encontraran producto/sucursal
ventas_enriquecidas = (ventas_validas
                       .join(F.broadcast(productos), on="id_producto", how="left")
                       .join(F.broadcast(sucursales), on="sucursal", how="left"))

# Control de integridad del join: no deben quedar ventas sin producto ni sin región
sin_match = ventas_enriquecidas.filter(F.col("categoria").isNull() | F.col("region").isNull()).count()
print("Ventas sin producto o sin región asociados tras el join:", sin_match)
display(ventas_enriquecidas.limit(5))

# COMMAND ----------

# 3.4 Imputar nulos restantes y crear columnas calculadas
ventas_final = (ventas_enriquecidas
    # nulos: precio -> precio de lista del producto; descuento -> 0; medio de pago -> "Sin dato"
    .withColumn("precio_unitario", F.coalesce("precio_unitario", "precio_lista"))
    .fillna({"descuento_pct": 0.0, "medio_pago": "Sin dato"})
    # columnas calculadas
    .withColumn("precio_final", F.round(F.col("precio_unitario") * (1 - F.col("descuento_pct") / 100), 2))
    .withColumn("ingreso",      F.round(F.col("cantidad") * F.col("precio_final"), 2))
    .withColumn("costo_total",  F.round(F.col("cantidad") * F.col("costo"), 2))
    .withColumn("margen",       F.round(F.col("ingreso") - F.col("costo_total"), 2))
    .withColumn("mes",          F.month("fecha"))
    .withColumn("trimestre",    F.quarter("fecha"))
    .withColumn("dia_semana",   F.date_format("fecha", "E"))
    # orden lógico de columnas
    .select("id_venta", "fecha", "mes", "trimestre", "dia_semana", "sucursal", "region",
            "id_producto", "nombre", "categoria", "cantidad", "precio_unitario", "descuento_pct",
            "precio_final", "ingreso", "costo_total", "margen", "medio_pago")
)

# Verificación: no debe quedar ningún nulo
print("Nulos por columna en el dataset final:")
display(ventas_final.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in ventas_final.columns]))
print("Filas finales:", ventas_final.count())
display(ventas_final.limit(10))

# COMMAND ----------

# 3.5 Filtros
# (a) Ventas grandes: ingreso >= 300.000
ventas_grandes = ventas_final.filter(F.col("ingreso") >= 300000)
print("Ventas con ingreso >= $300.000:", ventas_grandes.count())

# (b) Electrónica pagada con tarjeta de crédito durante el último trimestre
filtro = ((F.col("categoria") == "Electrónica")
          & (F.col("medio_pago") == "Tarjeta de crédito")
          & (F.col("trimestre") == 4))
print("Electrónica con tarjeta de crédito en el 4.º trimestre:", ventas_final.filter(filtro).count())
display(ventas_final.filter(filtro).select("id_venta", "fecha", "sucursal", "nombre", "cantidad", "ingreso").limit(5))

# COMMAND ----------

# 3.6 Agregaciones
# Por categoría: ventas, unidades, ingreso, margen y margen porcentual
por_categoria = (ventas_final.groupBy("categoria")
    .agg(F.count("*").alias("ventas"),
         F.sum("cantidad").alias("unidades"),
         F.round(F.sum("ingreso"), 2).alias("ingreso_total"),
         F.round(F.sum("margen"), 2).alias("margen_total"))
    .withColumn("margen_pct", F.round(F.col("margen_total") / F.col("ingreso_total") * 100, 1))
    .orderBy(F.desc("ingreso_total")))
print("Por categoría:"); display(por_categoria)

# Por mes
por_mes = (ventas_final.groupBy("mes")
    .agg(F.count("*").alias("ventas"),
         F.round(F.sum("ingreso"), 2).alias("ingreso_total"),
         F.round(F.sum("margen"), 2).alias("margen_total"))
    .orderBy("mes"))
print("Por mes:"); display(por_mes)

# Por sucursal y región
por_sucursal = (ventas_final.groupBy("region", "sucursal")
    .agg(F.count("*").alias("ventas"),
         F.round(F.sum("ingreso"), 2).alias("ingreso_total"))
    .orderBy(F.desc("ingreso_total")))
print("Por sucursal:"); display(por_sucursal)

# Top 5 productos por ingreso
top_productos = (ventas_final.groupBy("nombre", "categoria")
    .agg(F.sum("cantidad").alias("unidades"), F.round(F.sum("ingreso"), 2).alias("ingreso_total"))
    .orderBy(F.desc("ingreso_total")).limit(5))
print("Top 5 productos:"); display(top_productos)

# COMMAND ----------

# MAGIC %md
# MAGIC **Resultado de la etapa:** se partió de las filas del CSV crudo y se llegó a un dataset limpio (`ventas_final`) sin
# MAGIC duplicados, sin nulos y sin cantidades inválidas, enriquecido con la categoría del producto y la región de la
# MAGIC sucursal, y con las columnas calculadas `precio_final`, `ingreso`, `costo_total`, `margen`, `mes`, `trimestre`
# MAGIC y `dia_semana`. Las cantidades exactas de cada paso están impresas en las celdas de arriba.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 4 · Almacenamiento con Delta Lake
# MAGIC
# MAGIC **Delta Lake** es un formato de almacenamiento abierto que agrega a los archivos Parquet un **log de transacciones**
# MAGIC (`_delta_log`). Eso aporta transacciones ACID, control de versiones (*time travel*), validación de esquema y
# MAGIC operaciones `UPDATE`/`DELETE`/`MERGE`. En Databricks, las tablas administradas de Unity Catalog son Delta por defecto;
# MAGIC aun así se indica `format("delta")` de forma explícita.
# MAGIC
# MAGIC Se guarda el dataset limpio y las tablas agregadas como tablas Delta en el catálogo.

# COMMAND ----------

# 4.1 Guardar en formato Delta Lake (tablas administradas)
(ventas_final.write
    .format("delta")
    .mode("overwrite")                  # permite volver a ejecutar el notebook
    .option("overwriteSchema", "true")
    .saveAsTable("ventas_limpias"))

# También se guardan los resultados agregados, útiles para dashboards
for nombre, df in [("ventas_por_categoria", por_categoria), ("ventas_por_mes", por_mes),
                   ("ventas_por_sucursal", por_sucursal)]:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(nombre)

print("Tablas Delta creadas:")
display(spark.sql("SHOW TABLES").select("tableName").where("tableName LIKE 'ventas_%' AND tableName <> 'ventas_raw'"))

# COMMAND ----------

# 4.2 Leer nuevamente desde Delta Lake
ventas_delta = spark.table("ventas_limpias")
print("Filas leídas desde Delta:", ventas_delta.count())
display(ventas_delta.limit(5))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Detalle físico de la tabla: el formato debe ser "delta"
# MAGIC DESCRIBE DETAIL ventas_limpias

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.3 Validación de integridad
# MAGIC Se compara lo leído desde Delta con el DataFrame que se escribió y se verifican las reglas de calidad definidas en la Etapa 3.

# COMMAND ----------

# Validaciones: cada una devuelve True/False
def sin_nulos(df):
    fila = df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).first()
    return all(v == 0 for v in fila)

n_orig, n_delta = ventas_final.count(), ventas_delta.count()
validaciones = {
    "misma cantidad de filas":                   n_orig == n_delta,
    "mismas columnas y tipos de dato":           ventas_final.dtypes == ventas_delta.dtypes,
    "mismo ingreso total":                       ventas_final.agg(F.round(F.sum("ingreso"), 2)).first()[0]
                                                 == ventas_delta.agg(F.round(F.sum("ingreso"), 2)).first()[0],
    "mismo margen total":                        ventas_final.agg(F.round(F.sum("margen"), 2)).first()[0]
                                                 == ventas_delta.agg(F.round(F.sum("margen"), 2)).first()[0],
    "contenido idéntico fila a fila (exceptAll)": ventas_final.exceptAll(ventas_delta).count() == 0
                                                 and ventas_delta.exceptAll(ventas_final).count() == 0,
    "id_venta único (sin duplicados)":           ventas_delta.select("id_venta").distinct().count() == n_delta,
    "sin nulos en ninguna columna":              sin_nulos(ventas_delta),
    "cantidad siempre > 0":                      ventas_delta.filter(F.col("cantidad") <= 0).count() == 0,
    "ingreso = cantidad x precio_final":         ventas_delta.filter(
                                                    F.abs(F.col("ingreso") - F.col("cantidad") * F.col("precio_final")) > 0.01).count() == 0,
}
for nombre, ok in validaciones.items():
    print(("OK   " if ok else "FALLA"), "-", nombre)
print("\nTodas las validaciones OK" if all(validaciones.values()) else "\nHay validaciones que fallaron")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.4 Historial de versiones y *time travel* (extra)
# MAGIC Cada operación sobre una tabla Delta genera una **versión** nueva. Para ver cómo funciona, se hace una **copia** de la tabla
# MAGIC (`ventas_demo`), se borra a propósito una sucursal de la copia, se compara con la versión anterior y luego se **restaura**
# MAGIC (`RESTORE`). Así la tabla principal `ventas_limpias` no se toca.
# MAGIC
# MAGIC > En Databricks las tablas administradas pueden recibir tareas de mantenimiento automático en segundo plano. Si justo coincide
# MAGIC > con el `RESTORE`, aparece un `ConcurrentWriteException`; por eso el `RESTORE` se reintenta unas veces.

# COMMAND ----------

import time

# Copia de la tabla para la demo (la tabla principal queda intacta)
spark.sql("CREATE OR REPLACE TABLE ventas_demo USING DELTA AS SELECT * FROM ventas_limpias")
version_ok = spark.sql("DESCRIBE HISTORY ventas_demo").agg(F.max("version")).first()[0]
n_antes = spark.table("ventas_demo").count()

# Borrado "por error" de una sucursal
spark.sql("DELETE FROM ventas_demo WHERE sucursal = 'Tucumán'")
n_borrado = spark.table("ventas_demo").count()

# Time travel: consultar la versión anterior sin haber restaurado nada
n_version_anterior = spark.sql(f"SELECT COUNT(*) FROM ventas_demo VERSION AS OF {version_ok}").first()[0]
print(f"Filas antes: {n_antes} | después del DELETE: {n_borrado} | versión {version_ok} (time travel): {n_version_anterior}")

# Restaurar la tabla a la versión buena (con reintentos por si hay mantenimiento automático en curso)
for intento in range(1, 6):
    try:
        spark.sql(f"RESTORE TABLE ventas_demo TO VERSION AS OF {version_ok}")
        break
    except Exception as e:
        if "Concurrent" not in str(e) or intento == 5:
            raise
        print(f"Intento {intento}: la tabla estaba ocupada, reintento en 5 segundos...")
        time.sleep(5)

n_restaurado = spark.table("ventas_demo").count()
print(f"Filas tras RESTORE: {n_restaurado} | coincide con el original: {n_restaurado == n_antes}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Historial completo de operaciones sobre la copia
# MAGIC DESCRIBE HISTORY ventas_demo

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 5 · Visualización y análisis
# MAGIC
# MAGIC En Databricks, cualquier tabla mostrada con `display()` permite agregar un gráfico con el botón **+** de la salida
# MAGIC (*Visualization*). Acá se usa además **matplotlib** (viene instalado) sobre los resultados ya agregados, que son
# MAGIC pocas filas y se pueden pasar a pandas sin problema. Las lecturas se hacen desde las **tablas Delta**.

# COMMAND ----------

# Datos para graficar: tablas Delta agregadas -> pandas (son pocas filas)
pd_cat = spark.table("ventas_por_categoria").orderBy(F.desc("ingreso_total")).toPandas()
pd_suc = spark.table("ventas_por_sucursal").orderBy("ingreso_total").toPandas()
pd_mes = spark.table("ventas_por_mes").orderBy("mes").toPandas()
MESES = ["Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
AZUL, NARANJA = "#2a6fdb", "#e8833a"

# Gráfico 1 (barras): ingreso total por categoría, con el margen % sobre cada barra
fig, ax = plt.subplots(figsize=(8, 4.5))
barras = ax.bar(pd_cat["categoria"], pd_cat["ingreso_total"] / 1e6, color=AZUL)
for b, m in zip(barras, pd_cat["margen_pct"]):
    ax.text(b.get_x() + b.get_width() / 2, b.get_height(), f"margen {m:.0f}%", ha="center", va="bottom", fontsize=9)
ax.set_title("Ingreso total por categoría (2024)")
ax.set_ylabel("Ingreso (millones de $)")
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout(); plt.show()

# COMMAND ----------

# Gráfico 2 (barras horizontales): ingreso por sucursal
fig, ax = plt.subplots(figsize=(8, 4))
ax.barh(pd_suc["sucursal"], pd_suc["ingreso_total"] / 1e6, color=AZUL)
for y, (v, r) in enumerate(zip(pd_suc["ingreso_total"] / 1e6, pd_suc["region"])):
    ax.text(v, y, f" {v:.0f} M · {r}", va="center", fontsize=9)
ax.set_title("Ingreso total por sucursal (2024)")
ax.set_xlabel("Ingreso (millones de $)")
ax.set_xlim(0, pd_suc["ingreso_total"].max() / 1e6 * 1.25)
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout(); plt.show()

# COMMAND ----------

# Gráfico 3 (líneas): evolución mensual del ingreso y del margen
fig, ax = plt.subplots(figsize=(8, 4.5))
ax.plot(pd_mes["mes"], pd_mes["ingreso_total"] / 1e6, marker="o", color=AZUL, label="Ingreso")
ax.plot(pd_mes["mes"], pd_mes["margen_total"] / 1e6, marker="s", color=NARANJA, label="Margen")
ax.set_xticks(range(1, 13)); ax.set_xticklabels(MESES)
ax.set_title("Evolución mensual de ingreso y margen (2024)")
ax.set_ylabel("Millones de $")
ax.legend(frameon=False)
ax.grid(axis="y", alpha=0.3)
ax.spines[["top", "right"]].set_visible(False)
plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Interpretación
# MAGIC La celda siguiente calcula las conclusiones **a partir de los datos** (así el texto siempre coincide con los números).

# COMMAND ----------

# Conclusiones calculadas a partir de las tablas
total = pd_cat["ingreso_total"].sum()
cat_top = pd_cat.iloc[0]
cat_margen = pd_cat.sort_values("margen_pct", ascending=False).iloc[0]
mes_max = pd_mes.loc[pd_mes["ingreso_total"].idxmax()]
mes_min = pd_mes.loc[pd_mes["ingreso_total"].idxmin()]
nov_dic = pd_mes[pd_mes["mes"] >= 11]["ingreso_total"].sum() / total * 100
suc_top = pd_suc.iloc[-1]
prod_top = top_productos.first()

print(f"Ingreso total 2024: ${total/1e6:,.0f} millones")
print(f"- La categoría que más ingresa es {cat_top['categoria']}: ${cat_top['ingreso_total']/1e6:,.0f} M "
      f"({cat_top['ingreso_total']/total*100:.0f}% del total).")
print(f"- La de mayor margen porcentual es {cat_margen['categoria']} ({cat_margen['margen_pct']:.0f}%).")
print(f"- Mes pico: {MESES[int(mes_max['mes'])-1]} (${mes_max['ingreso_total']/1e6:,.0f} M); "
      f"mes más bajo: {MESES[int(mes_min['mes'])-1]} (${mes_min['ingreso_total']/1e6:,.0f} M).")
print(f"- Noviembre y diciembre concentran el {nov_dic:.0f}% del ingreso anual (dos meses = 17% si fuera parejo).")
print(f"- La sucursal líder es {suc_top['sucursal']} con el {suc_top['ingreso_total']/total*100:.0f}% del ingreso.")
print(f"- El producto con más ingresos es {prod_top['nombre']} ({prod_top['categoria']}).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 6 · Resumen del proceso y resultados
# MAGIC
# MAGIC **Proceso seguido**
# MAGIC 1. **Entorno:** cuenta en Databricks Free Edition, notebook con cómputo serverless y primeras consultas en Python y SQL.
# MAGIC 2. **Extracción:** carga de tres CSV (`ventas`, `productos`, `sucursales`) con esquema explícito y exploración con
# MAGIC    DataFrames y Spark SQL (vistas temporales).
# MAGIC 3. **Transformación:** eliminación de duplicados exactos, descarte de filas sin cantidad o con cantidad inválida,
# MAGIC    imputación de nulos (precio de lista, descuento 0, "Sin dato"), *joins* con productos y sucursales, columnas
# MAGIC    calculadas (`precio_final`, `ingreso`, `costo_total`, `margen`, `mes`, `trimestre`, `dia_semana`), filtros y agregaciones.
# MAGIC 4. **Carga:** tablas Delta Lake (`ventas_limpias` y tres tablas agregadas), lectura posterior y validación de
# MAGIC    integridad (filas, esquema, totales, comparación `exceptAll`, unicidad, nulos y reglas de negocio), más
# MAGIC    historial y *time travel* con `DELETE` + `RESTORE`.
# MAGIC 5. **Análisis:** gráficos de barras y de líneas, y conclusiones calculadas sobre las tablas Delta.
# MAGIC
# MAGIC **Resultados.** Los conteos de cada paso y las conclusiones quedan impresos en las celdas anteriores. En
# MAGIC resumen: el CSV crudo traía duplicados, nulos y cantidades inválidas; el dataset limpio pasó todas las
# MAGIC validaciones al leerse desde Delta; y el análisis muestra concentración de ventas en fin de año y diferencias de
# MAGIC ingreso y margen entre categorías y sucursales.
# MAGIC
# MAGIC **Limitaciones.** Los datos son sintéticos (no reflejan un comercio real) y el volumen es chico, por lo que no se
# MAGIC aprovecha el paralelismo de Spark; el objetivo es practicar el flujo ETL, no medir rendimiento.
