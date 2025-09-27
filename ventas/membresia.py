import json
import psycopg2
import pandas as pd
import pytz
from datetime import datetime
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
    print("📤 Extrayendo datos desde la tabla 'Plan'...")

    df = pd.read_sql_query(
        'SELECT "IdPlan", "Plan", "Precio", "Estado_id" FROM "Plan"',
        conexion_origen
    )

    # Renombrar
    df.rename(columns={
        "IdPlan": "id",
        "Plan": "nombre",
        "Estado_id": "estado"
    }, inplace=True)

    df["tipo_membresia_id"] = df["id"]

    print(f"📄 Total de filas a procesar: {len(df)}")
    print(df.head(3))

    print("📥 Insertando en la tabla destino 'membresia'...")
    cursor_destino = conexion_destino.cursor()

    errores = 0
    insertados = 0

    now = datetime.now(pytz.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    for index, fila in df.iterrows():
        try:
            fila['estado'] = True if fila['estado'] == 1 else False

            # Configuración según tipo_membresia_id porque sino XD
            if fila['tipo_membresia_id'] == 1:
                fila['duracion'] = 180
                fila['cantidad'] = 2
                fila['restricciones'] = json.dumps({
                    "cursos": {"cantidad_vivo": 1, "cantidad_asinc": 1},
                    "precios": {"precio_actual": 699.99, "precio_anterior": 1399.99},
                    "features": [],
                    "certificados": {"ccd": 2, "cip": 0, "pmi": 0, "autodesk": 0}
                })
            elif fila['tipo_membresia_id'] == 2:
                fila['duracion'] = 360
                fila['cantidad'] = 666
                fila['restricciones'] = json.dumps({
                    "cursos": {"cantidad_vivo": 666, "cantidad_asinc": 666},
                    "precios": {"precio_actual": 1499.99, "precio_anterior": 2999.99},
                    "features": ["1 Año de acceso total", "Más de 100 cursos", "Certificados ilimitados"],
                    "certificados": {"ccd": 666, "cip": 0, "pmi": 666, "autodesk": 0}
                })
            elif fila['tipo_membresia_id'] == 3:
                fila['duracion'] = 180
                fila['cantidad'] = 4
                fila['restricciones'] = json.dumps({
                    "cursos": {"cantidad_vivo": 2, "cantidad_asinc": 2},
                    "precios": {"precio_actual": 999.99, "precio_anterior": 1999.99},
                    "features": [],
                    "certificados": {"ccd": 4, "cip": 0, "pmi": 4, "autodesk": 0}
                })

            cursor_destino.execute("""
                INSERT INTO membresia (
                    id, tipo_membresia_id, nombre, estado, duracion, cantidad, restricciones, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila['id'],
                fila['tipo_membresia_id'],
                fila['nombre'],
                fila['estado'],
                fila['duracion'],
                fila['cantidad'],
                fila['restricciones'],
                fila['createdAt'],
                fila['updatedAt']
            ))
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
