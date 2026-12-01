# Genera TP7_Databricks_Capturas.docx con las capturas de la ejecución en Databricks
import io, pathlib
from PIL import Image
from docx import Document
from docx.shared import Cm, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml.ns import qn

RAIZ = pathlib.Path(__file__).resolve().parent.parent
CAP = RAIZ / "capturas"
doc = Document()
sec = doc.sections[0]
sec.page_width, sec.page_height = Cm(21), Cm(29.7)
sec.left_margin = sec.right_margin = Cm(2.2)
sec.top_margin = sec.bottom_margin = Cm(2)

def fuente(style, nombre, size, bold=None, color=None):
    st = doc.styles[style]
    st.font.name = nombre; st.font.size = Pt(size)
    st.element.rPr.rFonts.set(qn("w:eastAsia"), nombre)
    if bold is not None: st.font.bold = bold
    if color: st.font.color.rgb = RGBColor.from_string(color)
fuente("Normal", "Calibri", 11)
fuente("Heading 1", "Calibri", 16, True, "1B3139")
fuente("Title", "Calibri", 24, True, "1B3139")
for s in ("Heading 1", "Title"):
    doc.styles[s].paragraph_format.space_before = Pt(14 if s == "Heading 1" else 0)
    doc.styles[s].paragraph_format.keep_with_next = True

def parrafo(txt, bold=False, size=None, color=None, align=None, after=4, junto=False):
    p = doc.add_paragraph(); r = p.add_run(txt); r.bold = bold
    p.paragraph_format.keep_with_next = junto
    if size: r.font.size = Pt(size)
    if color: r.font.color.rgb = RGBColor.from_string(color)
    if align: p.alignment = align
    p.paragraph_format.space_after = Pt(after)
    return p

def captura(archivo, ancho_cm, pie, alt, recorte_abajo=None):
    p = doc.add_paragraph(); p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.keep_with_next = True; p.paragraph_format.space_after = Pt(2)
    im = Image.open(CAP / archivo)
    if recorte_abajo:  # saca la barra flotante de dibujo de la app que quedó en la captura
        im = im.crop((0, 0, im.width, recorte_abajo))
    buf = io.BytesIO(); im.save(buf, "PNG"); buf.seek(0)
    p.add_run().add_picture(buf, width=Cm(ancho_cm))
    # texto alternativo para accesibilidad
    p._p.xpath(".//wp:docPr")[0].set("descr", alt)
    c = parrafo(pie, size=10, color="5B6B73", align=WD_ALIGN_PARAGRAPH.CENTER, after=10)

# Encabezado
doc.add_paragraph("TP 7 · Capturas de la ejecución en Databricks", style="Title")
parrafo("Introducción a Databricks y procesamiento de datos con Apache Spark", bold=True, size=14, color="1B3139", after=2)
parrafo("Materia: Análisis de Datos en la Nube", after=2)
parrafo("Integrantes: Francisco Giordano, Facundo Fornes, Gonzalo Lorca, Renzo Suarez", after=8)
parrafo("Este documento reúne las capturas de pantalla de la ejecución del notebook en Databricks Free Edition (cómputo serverless), "
        "ordenadas según las etapas de la consigna. El código completo, con sus salidas, está en el notebook "
        "TP7_Databricks_ejecutado.ipynb.", after=6)

doc.add_heading("Etapa 1 · Entorno de Databricks", level=1)
parrafo("Notebook importado en el workspace y conectado al cómputo serverless (punto verde en la barra superior).", junto=True)
captura("1_notebook_arriba.png", 13.5, "Figura 1. Notebook TP7 en Databricks Free Edition.", "Captura del notebook TP7 en Databricks conectado a cómputo serverless", recorte_abajo=625)

doc.add_heading("Etapa 4 · Almacenamiento con Delta Lake", level=1)
parrafo("Tablas Delta creadas por el notebook en workspace.default y Volume tp7_datos con los archivos CSV.", junto=True)
captura("4_tablas_catalog.png", 13.5, "Figura 2. Catálogo de Databricks con las 5 tablas Delta (ventas_limpias, ventas_demo y tres tablas agregadas).", "Captura del Catalog de Databricks con las tablas Delta y el Volume")
parrafo("Validación de integridad: se compara la tabla leída desde Delta con el DataFrame escrito y se verifican las reglas de calidad. Las 9 validaciones dieron OK.", junto=True)
captura("2_validaciones.png", 13.5, "Figura 3. Resultado de las 9 validaciones de integridad (todas OK).", "Captura de Databricks con las 9 validaciones en OK")

doc.add_heading("Etapa 5 · Visualización y análisis", level=1)
parrafo("Gráficos generados con matplotlib a partir de las tablas Delta agregadas.", junto=True)
captura("3a_grafico_categoria.png", 13, "Figura 4. Ingreso total por categoría (barras), con el margen porcentual. Hogar lidera en ingresos y margen.", "Gráfico de barras del ingreso por categoría")
captura("3b_grafico_sucursal.png", 13, "Figura 5. Ingreso total por sucursal (barras horizontales). Buenos Aires concentra un tercio del ingreso.", "Gráfico de barras horizontales del ingreso por sucursal", recorte_abajo=625)
captura("3c_grafico_mensual.png", 13, "Figura 6. Evolución mensual del ingreso y del margen (líneas). Diciembre es el mes pico.", "Gráfico de líneas del ingreso y margen mensual", recorte_abajo=625)

out = RAIZ / "TP7_Databricks_Capturas.docx"
doc.save(out); print("OK", out)
