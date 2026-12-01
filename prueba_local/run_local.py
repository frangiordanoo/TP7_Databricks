# -*- coding: utf-8 -*-
"""Ejecuta TODAS las celdas del notebook (contenido_tp7.py) en la PC con PySpark + Delta Lake.
NO es Databricks: sirve para comprobar que el código corre y para generar evidencia local.

Uso (Windows):  python run_local.py --jars-dir <carpeta con jars de Delta> --shim-jar <nowinutils.jar>
Uso (Linux/Mac/Colab, con delta-spark instalado):  python run_local.py
Requiere: pyspark + delta-spark compatibles (probado con pyspark 4.2.0 + delta-spark 4.4.1), pandas<3, matplotlib.
"""
import argparse, contextlib, glob, io, os, pathlib, sys, tempfile, shutil

ap = argparse.ArgumentParser()
ap.add_argument("--jars-dir", help="(Windows) carpeta con los jars de Delta Lake")
ap.add_argument("--shim-jar", help="(Windows) jar con NoWinutilsFS/NoWinutilsAFS (ver shim_windows/)")
ap.add_argument("--salida", default=str(pathlib.Path(__file__).resolve().parent.parent / "evidencia_local"))
args = ap.parse_args()

AQUI = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(AQUI))
from contenido_tp7 import CELDAS

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

salida = pathlib.Path(args.salida); salida.mkdir(parents=True, exist_ok=True)
for f in salida.glob("grafico_*.png"): f.unlink()
trabajo = pathlib.Path(tempfile.mkdtemp(prefix="tp7_trabajo_"))
os.chdir(trabajo)

from pyspark.sql import SparkSession
b = (SparkSession.builder.master("local[2]").appName("TP7_local")
     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
     .config("spark.sql.warehouse.dir", str(trabajo / "warehouse"))
     .config("spark.sql.shuffle.partitions", "4")
     .config("spark.ui.enabled", "false"))
if os.name == "nt":
    # Windows: Hadoop quiere winutils.exe; se simula con un archivo vacio y un FileSystem sin permisos POSIX
    hh = trabajo / "hadoop"; (hh / "bin").mkdir(parents=True); (hh / "bin" / "winutils.exe").write_bytes(b"")
    os.environ["HADOOP_HOME"] = str(hh)
    jars = glob.glob(os.path.join(args.jars_dir, "*.jar")) + [args.shim_jar]
    b = (b.config("spark.jars", ",".join(jars))
          .config("spark.driver.extraClassPath", os.pathsep.join(jars))
          .config("spark.hadoop.fs.file.impl", "NoWinutilsFS")
          .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "NoWinutilsAFS")
          .config("spark.hadoop.fs.file.impl.disable.cache", "true"))
    spark = b.getOrCreate()
else:
    from delta import configure_spark_with_delta_pip
    spark = configure_spark_with_delta_pip(b).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- guardar los graficos en vez de mostrarlos ---
contador = {"n": 0}
def guardar_show(*a, **k):
    contador["n"] += 1
    plt.savefig(salida / f"grafico_{contador['n']}.png", dpi=110)
    plt.close("all")
plt.show = guardar_show

class Tee(io.TextIOBase):
    def __init__(self, *s): self.s = s
    def write(self, t):
        for x in self.s: x.write(t)
        return len(t)
    def flush(self):
        for x in self.s: x.flush()

ns = {"spark": spark, "__name__": "__tp7__",
      "display": lambda df: df.show(20, truncate=False)}  # en Databricks display() ya existe
log = open(salida / "salida_local.txt", "w", encoding="utf-8")
orig = sys.stdout
sys.stdout = Tee(orig, log)
try:
    for i, (tipo, txt) in enumerate(CELDAS, 1):
        if tipo == "md":
            continue
        print(f"\n===== Celda {i} ({tipo}) =====")
        if tipo == "py":
            exec(compile(txt, f"<celda {i}>", "exec"), ns)
        else:  # %sql
            ns["display"](spark.sql(txt))
finally:
    sys.stdout = orig
    log.close()

# copia de los CSV generados, para subirlos a mano a Databricks si se prefiere
datos = AQUI.parent / "datos"; datos.mkdir(exist_ok=True)
for f in (trabajo / "tp7_local_datos").glob("*.csv"):
    shutil.copy(f, datos / f.name)
print("\nOK: todas las celdas ejecutadas. Graficos:", contador["n"], "| evidencia en", salida)
spark.stop()
