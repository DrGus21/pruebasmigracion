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
    print("📤 Extrayendo datos desde la tabla 'PreguntaEncuesta'...")

    df = pd.read_sql_query("""
        SELECT "IdEncuestaPregunta", "Encuesta_id", "Pregunta"
        FROM "EncuestaPregunta"
    """, conexion_origen)

    # Renombrar columnas
    df.rename(columns={
        "IdEncuestaPregunta": "id",
        "Encuesta_id": "encuesta_id",
        "Pregunta": "enunciado",
        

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
            fila["tipo_pregunta"] = "rating"
            fila["es_obligatoria"] = True

            cursor_destino.execute("""
                INSERT INTO encuesta_pregunta_ep (
                    id, encuesta_id, enunciado, tipo_pregunta, es_obligatoria, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["encuesta_id"],
                fila["enunciado"],
                fila["tipo_pregunta"],
                fila["es_obligatoria"],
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


