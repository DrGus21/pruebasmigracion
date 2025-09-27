import psycopg2
import pandas as pd
from datetime import datetime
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
    print("📤 Extrayendo datos desde la tabla 'Encuesta'...")

    df = pd.read_sql_query("""
        SELECT "IdEncuesta", "Encuesta", "Descripcion"
        FROM "Encuesta"
    """, conexion_origen)

    # Renombrar columnas
    df.rename(columns={
        "IdEncuesta": "id",
        "Encuesta": "titulo",
        "Descripcion": "descripcion",

    }, inplace=True)

    # Agregar timestamps actuales
    now = datetime.utcnow()
    df["createdAt"] = now
    df["updatedAt"] = now

    print(f"📄 Total de filas a procesar: {len(df)}")

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    for index, fila in df.iterrows():
        try:

            if fila["id"] == 1:
                fila["tipo"] = "global"
            elif fila["id"] == 2:
                fila["tipo"] = "modulo"

            cursor_destino.execute("""
                INSERT INTO encuesta (
                    id, titulo, descripcion, tipo, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["titulo"],
                fila["descripcion"],
                fila["tipo"],
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1

        except Exception as err:
            errores += 1
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración finalizada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()


