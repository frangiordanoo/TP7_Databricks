# TP 7 · Introducción a Databricks y procesamiento de datos con Apache Spark

Materia: Análisis de Datos en la Nube.

ETL completo de un dataset de ventas con **PySpark + Spark SQL + Delta Lake**, pensado para correr en **Databricks Free Edition**
(cómputo serverless). Las 6 etapas de la consigna están en un solo notebook.

## Contenido

| Archivo | Para qué sirve |
|---|---|
| `TP7_Databricks.py` | Notebook en **formato fuente de Databricks** (el que conviene importar) |
| `TP7_Databricks.ipynb` | El mismo notebook en formato Jupyter (alternativa de importación), sin salidas |
| `TP7_Databricks_Presentacion.pptx` | Presentación de 10 diapositivas (código en `presentacion/build_deck.js`) |
| `datos/` | Los 3 CSV (`ventas`, `productos`, `sucursales`) por si preferís subirlos a mano en vez de generarlos |
| `evidencia_local/` | Salida y gráficos de una **ejecución local** (NO es Databricks, ver más abajo) |
| `prueba_local/` | Código usado para generar los notebooks y probarlos en la PC |

## Dataset
Ventas sintéticas de una cadena (5.000 ventas de 2024, 20 productos, 5 categorías, 5 sucursales / 4 regiones).
Se eligió así porque la consigna pide limpiar duplicados y nulos y hacer joins, y Iris u otros datasets clásicos son una sola tabla limpia.
Se genera con semilla fija, por lo que siempre sale igual, e incluye a propósito 120 duplicados, nulos y 25 cantidades inválidas.
Si el docente exige un dataset público, hay que cambiar solo las celdas de la Etapa 2 y los nombres de columna del resto.

## Qué te queda hacer a vos (pasos manuales)
1. **Crear la cuenta** en <https://www.databricks.com/learn/free-edition> (la consigna lo pide; esto no lo puedo hacer yo).
2. **Importar el notebook:** *Workspace → Import* (o menú ⋮ → *Import*) y elegir `TP7_Databricks.py` (o el `.ipynb`).
3. **Conectar al cómputo serverless** (arriba a la derecha del notebook) y ejecutar con *Run all*.
   La primera celda de datos crea un Volume `tp7_datos` y genera los CSV ahí. Si preferís subirlos vos:
   *Catalog → workspace → default → Volumes → tp7_datos → Upload* con los archivos de `datos/`.
4. Nombre y legajo ya están cargados en el notebook y en la portada de la presentación.
5. **Tomar capturas** de la interfaz de Databricks (workspace, notebook conectado al cómputo, tablas en *Catalog*, gráficos): la Etapa 1 pide familiarizarse con la interfaz y lo ideal es mostrarlo.
6. Opcional: subir esta carpeta a GitHub. Cuando termine la corrida, *File → Export → IPython Notebook* te da el `.ipynb` **con las salidas**.

## Qué entregar
* El notebook **ejecutado en Databricks** (exportado con salidas como `.ipynb`, o el link / `.dbc` / HTML) más este README o un breve texto del proceso.
* Opcional: el repo de GitHub.

## Qué revisar antes de subir
* Que **Run all** termine sin errores en tu workspace y que la celda de validaciones muestre todo `OK`.
* Que los números de las conclusiones (celda final de la Etapa 5) salgan en tu corrida; deberían coincidir con los de `evidencia_local/salida_local.txt` porque los datos son deterministas (ver nota abajo).
* Leer el notebook y entender cada decisión (por qué se descartan y se imputan ciertos nulos, qué es `RESTORE`, etc.): el docente puede preguntar.

## Qué se probó y qué NO

**Probado (en la PC, fuera de Databricks):** se ejecutaron todas las celdas de código y SQL del notebook (de punta a punta) con **PySpark 4.2.0 + Delta Lake 4.4.1**
en un entorno virtual aparte (Python 3.11), sin tocar la instalación de PySpark 4.2.1 que ya estaba. Resultados reales en `evidencia_local/`:
5.120 filas crudas → 120 duplicados eliminados → 75 filas descartadas (cantidad nula o inválida) → **4.925 filas limpias**,
escritas y leídas desde Delta, con las 9 validaciones en OK, y `DELETE` + `RESTORE` + time travel funcionando.

**NO probado:** nada de esto corrió en Databricks real. Lo que depende de la plataforma y puede necesitar un ajuste:
* `CREATE VOLUME` y la escritura de los CSV en `/Volumes/...` (requiere permisos sobre el esquema `workspace.default`; si falla, subí los CSV a mano o cambiá la ruta).
* `spark.catalog.currentCatalog()`, `saveAsTable` en Unity Catalog, `DESCRIBE DETAIL/HISTORY`, `DELETE`, `RESTORE` y `VERSION AS OF` sobre tablas administradas.
* El aspecto de `display()` y de los gráficos de matplotlib en la interfaz.
* Si algo falla, copiá el error y lo ajustamos. No inventes que corrió: ejecutalo y verificá.

**Notas técnicas de la prueba local.**
* `delta-spark` 4.4.1 exige `pyspark<=4.2.0`, así que **no es compatible con el PySpark 4.2.1** instalado globalmente; por eso se usó un venv aparte con 4.2.0.
* En Windows, Hadoop pide `winutils.exe` para escribir archivos. Para no descargar binarios, se usó un pequeño parche en Java (`prueba_local/shim_windows/`) que simula los permisos. Solo afecta la prueba local; en Databricks no hace falta nada.
* Los CSV de `datos/` se generaron con Python 3.11; el generador usa solo `random.Random(2024)`, que debería dar los mismos datos en Python de Databricks, pero si por alguna diferencia de versión los números varían un poco, no es un error (las conclusiones se calculan solas).
* Alguna salida local muestra números como `7.30519E7`: es solo el `show()` de consola. En Databricks `display()` los muestra normales.

## Regenerar / re-probar (opcional)
```bash
cd prueba_local
python construir.py        # regenera TP7_Databricks.py y .ipynb desde contenido_tp7.py
python run_local.py ...    # ejecuta todas las celdas localmente (ver encabezado del archivo)
```
