
import psycopg2
import pandas as pd
import pytz
from datetime import datetime
from pytz import timezone
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

conexion_origen = get_origen_connection()

conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde la tabla 'plan'...")

    df = pd.read_sql_query(
        'SELECT "IdPlan", "Plan", "Precio", "Estado_id" FROM "Plan"',
        conexion_origen
    )

    df.rename(columns={
        "IdPlan": "id",
        "Plan": "nombre",
        "Estado_id": "estado"
    }, inplace=True)

    print(f"📄 Total de filas a procesar: {len(df)}")
    print(df.head(3))

    print("📥 Insertando en la tabla destino 'tipo_membresia'...")
    cursor_destino = conexion_destino.cursor()

    errores = 0
    insertados = 0

    now = datetime.now(pytz.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    for index, fila in df.iterrows():
        try:
    
            cursor_destino.execute("""
                INSERT INTO tipo_membresia (id, nombre, estado, "createdAt", "updatedAt")
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, 
            (fila['id'], 
             fila['nombre'], 
             fila['estado'], 
             fila['createdAt'],
             fila['updatedAt']))
            insertados += 1

        except Exception as fila_error:
            errores += 1
            print(f"❌ Error en fila {index}: {fila_error}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración terminada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
