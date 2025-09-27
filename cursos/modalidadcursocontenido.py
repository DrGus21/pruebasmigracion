import psycopg2
import pandas as pd
from datetime import datetime, timezone
import mimetypes
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# --- Conexión a la base de datos origen ---
conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde 'ProductoAdjunto'...")

    df_adjuntos = pd.read_sql_query("""
        SELECT 
            "IdProductoAdjunto" AS id,
            "Curso_id",
            "Tipo1", "Tipo2", "Tipo3", "Tipo4", "NombreArchivo"
        FROM "ProductoAdjunto"
    """, conexion_origen)

    print("📥 Extrayendo productos (modalidades por curso)...")
    df_productos = pd.read_sql_query("""
        SELECT 
            "IdProducto" AS modalidad_curso_id,
            "Curso_id"
        FROM "Producto"
    """, conexion_origen)

    # 🔗 Hacemos un merge que expanda (cada adjunto por cada modalidad del curso)
    df = df_adjuntos.merge(df_productos, on="Curso_id", how="inner")

    print(f"📄 Total de filas a procesar (después de replicar por modalidad): {len(df)}")

    # Construcción de la key (path relativo del archivo)
    df["key"] = df.apply(
        lambda row: f'{row["Tipo1"]}/{row["Tipo2"]}/{row["Tipo3"]}/{row["Tipo4"]}/{row["NombreArchivo"]}',
        axis=1
    )

    # Tipo de archivo (categoría: imagen, pdf, etc.) y mimetype
    def obtener_tipo_mimetype(nombre_archivo):
        tipo, mimetype = None, None
        mimetype, _ = mimetypes.guess_type(nombre_archivo)

        if mimetype:
            if mimetype.startswith("image"):
                tipo = "imagen"
            elif mimetype == "application/pdf":
                tipo = "pdf"
            else:
                tipo = "otro"
        return tipo, mimetype

    df[["tipo", "mimetype"]] = df["NombreArchivo"].apply(
        lambda x: pd.Series(obtener_tipo_mimetype(x))
    )

    # Agregar timestamps actuales con zona horaria UTC
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    print("📥 Insertando en la tabla destino 'modalidad_curso_contenido'...")
    for index, fila in df.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO modalidad_curso_contenido (
                    key, modalidad_curso_id, tipo, mimetype, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING;
            """, (
                fila["key"],
                int(fila["modalidad_curso_id"]) if pd.notna(fila["modalidad_curso_id"]) else None,
                fila["tipo"],
                fila["mimetype"],
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1
            print(f"✔️ Insertado: key={fila['key']}, modalidad_curso_id={fila['modalidad_curso_id']}")

        except Exception as err:
            errores += 1
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración completada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
