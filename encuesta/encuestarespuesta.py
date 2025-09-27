import json
import psycopg2
import pandas as pd
from datetime import datetime, timezone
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
    print("📤 Extrayendo datos desde la tabla 'EncuestaRespuesta' (origen)...")

    # Traemos respuestas antiguas
    df = pd.read_sql_query("""
        SELECT "EncuestaPregunta_id", "Respuesta"
        FROM "EncuestaRespuesta"
    """, conexion_origen)

    # Renombramos columnas a la nueva estructura
    df.rename(columns={
        "EncuestaPregunta_id": "pregunta_id",
        "Respuesta": "opciones"
    }, inplace=True)

    # Agrupar todas las respuestas por pregunta_id en un JSON array
    df_grouped = df.groupby("pregunta_id").agg({
        "opciones": list
    }).reset_index()

    now = datetime.now(timezone.utc)
    df_grouped["createdAt"] = now
    df_grouped["updatedAt"] = now

    print(f"📄 Total de filas a procesar tras agrupación: {len(df_grouped)}")

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    conexion_destino.autocommit = True  
    for index, fila in df_grouped.iterrows():
        try:
            # Convertimos la lista de respuestas en JSON string
            opciones_json = json.dumps(fila["opciones"], ensure_ascii=False)

            opciones_json = json.dumps([str(i) for i in range(1, 11)])

            cursor_destino.execute("""
                INSERT INTO encuesta_respuesta (
                    pregunta_id, opciones, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s)
                RETURNING id;
            """, (
                fila["pregunta_id"],  
                opciones_json,
                fila["createdAt"],
                fila["updatedAt"]
            ))

            new_id = cursor_destino.fetchone()[0]
            print(f"   ➤ Insertado con id={new_id} | pregunta_id={fila['pregunta_id']}")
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
