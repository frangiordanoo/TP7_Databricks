# -*- coding: utf-8 -*-
"""Genera TP7_Databricks.py (formato fuente de Databricks) y TP7_Databricks.ipynb
a partir de contenido_tp7.py.   Uso:  python construir.py"""
import json
import pathlib

from contenido_tp7 import CELDAS

RAIZ = pathlib.Path(__file__).resolve().parent.parent


def a_fuente_databricks(celdas):
    """Formato 'Source' de Databricks: '# MAGIC' para md/sql y '# COMMAND ----------' como separador."""
    trozos = []
    for tipo, txt in celdas:
        if tipo == "py":
            trozos.append(txt)
        else:
            magia = "%md" if tipo == "md" else "%sql"
            lineas = [f"# MAGIC {magia}"] + [("# MAGIC " + l).rstrip() for l in txt.split("\n")]
            trozos.append("\n".join(lineas))
    return "# Databricks notebook source\n" + "\n\n# COMMAND ----------\n\n".join(trozos) + "\n"


def a_ipynb(celdas):
    cells = []
    for tipo, txt in celdas:
        if tipo == "md":
            cells.append({"cell_type": "markdown", "metadata": {}, "source": txt.splitlines(keepends=True)})
        else:
            src = ("%sql\n" + txt) if tipo == "sql" else txt
            cells.append({"cell_type": "code", "metadata": {}, "execution_count": None,
                          "outputs": [], "source": src.splitlines(keepends=True)})
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 4,
    }


if __name__ == "__main__":
    (RAIZ / "TP7_Databricks.py").write_text(a_fuente_databricks(CELDAS), encoding="utf-8", newline="\n")
    (RAIZ / "TP7_Databricks.ipynb").write_text(
        json.dumps(a_ipynb(CELDAS), ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")
    print("Generados TP7_Databricks.py y TP7_Databricks.ipynb en", RAIZ, "-", len(CELDAS), "celdas")
