import pandas as pd
from datetime import datetime, timezone
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# --- Conexiones centralizadas ---
conexion_origen = get_origen_connection()
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde la tabla 'Acreditacion'...")

    df = pd.read_sql_query(
        'SELECT "IdAcreditacion", "Acreditacion", "RutaImagen", "Codigo", "Precio" FROM "Acreditacion"',
        conexion_origen
    )

    # Renombrar columnas
    df.rename(columns={
        "IdAcreditacion": "id",
        "Acreditacion": "nombre",
        "RutaImagen": "url_image",
        "Codigo": "codigo",
        "Precio": "precio"
    }, inplace=True)

    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    print(f"📄 Total de filas a procesar: {len(df)}")
    print(df.head(3))

    print("📥 Insertando en la tabla destino 'acreditacion'...")
    cursor_destino = conexion_destino.cursor()

    errores = 0
    insertados = 0

    for index, fila in df.iterrows():
        try:
            # Validar que url_image no sea null (si la columna no lo permite)
            if pd.isnull(fila['url_image']):
                raise ValueError("url_image es NULL")

            cursor_destino.execute("""
                INSERT INTO acreditacion (id, nombre, url_image, codigo, precio, "createdAt", "updatedAt")
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (fila['id'], fila['nombre'], fila['url_image'], fila['codigo'], fila['precio'], fila['createdAt'], fila['updatedAt']))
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
