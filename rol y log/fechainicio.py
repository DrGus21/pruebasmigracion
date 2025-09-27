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

#esta tabla nomas existe la cree y se me olvido borrarlo hasta lo migre y todo xd
# --- Conexión a la base de datos origen ---
conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde la tabla 'FechaInicio'...")

    df = pd.read_sql_query("""
        SELECT "IdFechaInicio", "Producto_id", "FechaInicio", "Estado_id"
        FROM "FechaInicio"
    """, conexion_origen)

    # Renombrar columnas
    df.rename(columns={
        "IdFechaInicio": "id",
        "Producto_id": "modalidad_curso",
        "FechaInicio": "fecha",
        "Estado_id": "estado_id",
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
            cursor_destino.execute("""
                INSERT INTO fechainicio (
                    id, modalidad_curso, fecha, estado_id, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["modalidad_curso"],
                fila["fecha"],
                fila["estado_id"],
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
