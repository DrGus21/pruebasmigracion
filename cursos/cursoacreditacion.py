import psycopg2
import pandas as pd
from datetime import datetime, timezone
import json
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# --- Conexión a la base de datos origen ---
conexion_origen = get_origen_connection()

conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde 'CursoUsuarioAcreditacion'...")

    df_acreditacion = pd.read_sql_query("""
        SELECT "IdCursoUsuarioAcreditacion" AS id, "Acreditacion_Id", "Producto_id"
        FROM "CursoUsuarioAcreditacion"
    """, conexion_origen)

    def extraer_id_acreditacion(x):
        try:
            if pd.isna(x):
                return None
            data = json.loads(x) if isinstance(x, str) else x
            if isinstance(data, list) and len(data) > 0:
                return data[0].get("id")  
        except Exception:
            return None
        return None

    df_acreditacion["acreditacion_id"] = df_acreditacion["Acreditacion_Id"].apply(extraer_id_acreditacion)
    df_acreditacion.rename(columns={"Producto_id": "producto_id"}, inplace=True)

    print("📥 Extrayendo productos...")
    df_productos = pd.read_sql_query("""
        SELECT "IdProducto", "Curso_id"
        FROM "Producto"
    """, conexion_origen)
    df_productos.rename(columns={"IdProducto": "producto_id", "Curso_id": "curso_id"}, inplace=True)

    df_merge = df_acreditacion.merge(df_productos, on="producto_id", how="inner")

    df_merge = df_merge.dropna(subset=["curso_id", "acreditacion_id"])

    df_merge = df_merge.drop_duplicates(subset=["curso_id", "acreditacion_id"], keep="first")

    now = datetime.now(timezone.utc)
    df_merge["createdAt"] = now
    df_merge["updatedAt"] = now

    print(f"📄 Total de filas a procesar (únicas): {len(df_merge)}")
    print(df_merge.head(3))

    print("📥 Insertando en la tabla destino 'curso_acreditacion'...")
    cursor_destino = conexion_destino.cursor()

    errores = 0
    insertados = 0

    for index, fila in df_merge.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO curso_acreditacion (curso_id, acreditacion_id, "createdAt", "updatedAt")
                VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING;
            """, (int(fila["curso_id"]), int(fila["acreditacion_id"]), fila["createdAt"], fila["updatedAt"]))
            insertados += 1

        except Exception as fila_error:
            errores += 1
            print(f"Error en fila {index}: {fila_error}")
            print(f" ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración terminada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
