import unicodedata
import pandas as pd
from datetime import datetime, timezone
import re
import os
import sys
# Asegurar que el import de paquete funcione al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# --- Conexiones centralizadas ---
conexion_origen = get_origen_connection()
conexion_destino = get_destino_connection()

def slugify(texto: str) -> str:
    if not texto:
        return ""
    texto = re.sub(r"ñ", "__eni__", str(texto))  
    texto = re.sub(r"Ñ", "__ENI__", texto)
    texto = texto.replace("ñ", "__eni__").replace("Ñ", "__ENI__")
    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join([c for c in texto if not unicodedata.combining(c)])
    texto = texto.replace("__eni__", "ñ").replace("__ENI__", "Ñ")
    texto = texto.lower()
    texto = re.sub(r"[^a-z0-9ñ]+", "-", texto)
    texto = re.sub(r"-{2,}", "-", texto).strip("-")
    return texto

def safe_text(val, col):
    return f"no hay {col}" if val is None else str(val).strip()

try:
    print("📤 Extrayendo datos combinados desde 'Curso' y 'ProductoAtributo'...")
    # --- Datos principales del curso + atributos ---
    df = pd.read_sql_query("""
        SELECT 
            c."IdCurso" AS id,
            c."Curso" AS nombre,
            c."CodigoCurso" AS codigo,
            c."Especializacion_id" AS especializacion_id,
            c."TipoCurso_id" AS tipocurso_id,
            c."Estado_id" AS estado,
            pa."Descripcion" AS descripcion,
            pa."Calificacion" AS calificacion,
            pa."Seguidores" AS seguidores,
            pa."Nivel" AS nivel,
            pa."HorasAcademicas" AS horas_academicas,
            pa."Frecuencia" AS frecuencia,
            pa."NumeroWhatsapp" AS link_whatsapp,
            pa."totalpdu" AS pdus
        FROM "Curso" c
        LEFT JOIN "ProductoAtributo" pa ON c."IdCurso" = pa."Curso_id"
    """, conexion_origen)

    # --- Adjuntos para brochure ---
    db_brochure = pd.read_sql_query("""
        SELECT 
            "Curso_id" AS curso_id,
            "Tipo1", "Tipo2", "Tipo3", "Tipo4", "NombreArchivo"
        FROM "ProductoAdjunto" 
        WHERE "Tipo1" = 'Documentos'
    """, conexion_origen)

    db_brochure["url_brochure"] = db_brochure.apply(
        lambda row: f'{row["Tipo1"]}/{row["Tipo2"]}/{row["Tipo3"]}/{row["Tipo4"]}/{row["NombreArchivo"]}',
        axis=1
    )

    df["slug"] = df["nombre"].apply(slugify)

    seen_slugs = {}
    def make_unique(slug):
        if slug not in seen_slugs:
            seen_slugs[slug] = 0
            return slug
        seen_slugs[slug] += 1
        return f"{slug}-{seen_slugs[slug]}"

    df["slug"] = df["slug"].apply(make_unique)

    # --- Agregar timestamps UTC ---
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    print(f"📄 Total de filas a procesar: {len(df)}")

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    # 🔹 Reemplazo de nulls según tipo
    df = df.replace(["null", "NULL", "NaN", "nan", ""], None)

    for index, fila in df.iterrows():
        try:
            # ✅ Conversión y default de valores
            def safe_text(val, col):
                return f"no hay {col}" if val is None else str(val).strip()

            def safe_int(val):
                try:
                    return 0 if val is None else int(val)
                except:
                    return 0

            def safe_float(val):
                try:
                    return 0.0 if val is None else float(val)
                except:
                    return 0.0

            estado = None
            if not pd.isna(fila["estado"]):
                estado = bool(int(fila["estado"]))  # convierte "0"/"1" en boolean

            # buscar brochure de este curso
            url_brochure = None
            brochure_row = db_brochure.loc[db_brochure["curso_id"] == fila["id"], "url_brochure"]
            if not brochure_row.empty:
                url_brochure = brochure_row.values[0]

            cursor_destino.execute("""
                INSERT INTO curso (
                    id, slug, nombre, descripcion, codigo, especializacion_id, tipocurso_id, estado,
                    calificacion, seguidores, nivel, horas_academicas, frecuencia,
                    link_whatsapp, "createdAt", "updatedAt", url_brochure, pdus
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                safe_int(fila["id"]),
                safe_text(fila["slug"], "slug"),
                safe_text(fila["nombre"], "nombre"),
                safe_text(fila["descripcion"], "descripcion"),
                safe_text(fila["codigo"], "codigo"),
                safe_int(fila["especializacion_id"]),
                safe_int(fila["tipocurso_id"]),
                estado,
                safe_float(fila["calificacion"]),
                safe_int(fila["seguidores"]),
                safe_int(fila["nivel"]),
                safe_int(fila["horas_academicas"]),
                safe_text(fila["frecuencia"], "frecuencia"),
                safe_text(fila["link_whatsapp"], "whatsapp"),
                fila["createdAt"],
                fila["updatedAt"],
                url_brochure,
                safe_int(fila["pdus"])
            ))
            insertados += 1

        except Exception as err:
            errores += 1
            conexion_destino.rollback()
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración finalizada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
