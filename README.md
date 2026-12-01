# TP 7 · Introducción a Databricks y procesamiento de datos con Apache Spark

**Materia:** Análisis de Datos en la Nube

**Integrantes:** Francisco Giordano, Facundo Fornes, Gonzalo Lorca, Renzo Suarez

## Objetivo
Realizar un proceso ETL completo en **Databricks Free Edition** (cómputo serverless) con **PySpark**, **Spark SQL** y **Delta Lake**: cargar datos, limpiarlos y transformarlos, guardarlos en Delta, validarlos y analizarlos con gráficos.

## Dataset
Ventas de una cadena de comercios durante 2024, en tres archivos CSV:

| Archivo | Contenido |
|---|---|
| `ventas.csv` | 5.120 filas de ventas (id, fecha, producto, sucursal, cantidad, precio, descuento, medio de pago) |
| `productos.csv` | 20 productos en 5 categorías, con precio de lista y costo |
| `sucursales.csv` | 5 sucursales en 4 regiones |

Los datos son **sintéticos** y se generan dentro del notebook con una semilla fija, así que son reproducibles. Se eligió este dataset porque incluye a propósito duplicados, nulos y valores inválidos, y varias tablas para practicar *joins*, cosa que no permiten datasets de una sola tabla como Iris.

## Contenido de la entrega
| Archivo | Descripción |
|---|---|
| `TP7_Databricks_ejecutado.ipynb` | **Notebook ejecutado en Databricks**, con código comentado, texto y salidas |
| `TP7_Databricks.py` | El mismo notebook en formato fuente de Databricks (para importarlo y volver a ejecutarlo) |
| `datos/` | Los tres CSV |
| `capturas/` | Capturas de la ejecución en Databricks |

## Cómo se ejecuta
1. En Databricks: **Workspace → ⋮ → Import** y elegir `TP7_Databricks.py`.
2. Conectar el cómputo **Serverless** y ejecutar con **Run all**.
3. La primera celda de datos crea el Volume `tp7_datos` y genera los CSV en él (también pueden subirse a mano desde `datos/`).

## Proceso seguido
1. **Entorno:** cuenta en Databricks Free Edition, notebook con cómputo serverless, primeros comandos en Python y SQL.
2. **Carga y exploración:** lectura de los CSV con esquema explícito y consultas con Spark SQL sobre vistas temporales.
3. **Transformaciones:** eliminación de duplicados, descarte de filas sin cantidad o con cantidad inválida, imputación de nulos (precio de lista, descuento 0, "Sin dato"), *joins* con productos y sucursales, columnas calculadas (`precio_final`, `ingreso`, `costo_total`, `margen`, `mes`, `trimestre`, `dia_semana`), filtros y agregaciones.
4. **Delta Lake:** tablas `ventas_limpias`, `ventas_por_categoria`, `ventas_por_mes` y `ventas_por_sucursal`; lectura posterior y 9 validaciones de integridad; historial y *time travel* con `DELETE` y `RESTORE` sobre una copia (`ventas_demo`).
5. **Visualización:** gráficos de barras y de líneas con matplotlib y conclusiones calculadas a partir de las tablas Delta.

## Resultados
- **Limpieza:** 5.120 filas → 120 duplicados eliminados → 75 filas descartadas por cantidad nula o inválida → **4.925 filas limpias**, sin nulos.
- **Delta Lake:** la tabla leída es idéntica a la escrita; las **9 validaciones dieron OK**. Se probó `DELETE` + `RESTORE`: la tabla volvió a las 4.925 filas. Al restaurar, Databricks tenía la tabla ocupada por mantenimiento automático, por lo que el `RESTORE` se reintenta.
- **Análisis:**
  - Ingreso total 2024: unos **$297 millones**.
  - **Hogar** es la categoría con más ingresos (25 %) y mayor margen porcentual (30 %).
  - **Noviembre y diciembre** concentran el 21 % del ingreso anual; diciembre es el mes pico.
  - **Buenos Aires** es la sucursal líder (33 %).
  - El producto con más ingresos es la **Bicicleta rodado 29**.

## Limitaciones
Los datos son sintéticos y de volumen chico, por lo que el objetivo es practicar el flujo ETL y no medir el rendimiento de Spark.
