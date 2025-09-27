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

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo acreditaciones...")
    acreditaciones_df = pd.read_sql_query("""
        SELECT "IdAcreditacion", "Codigo" AS nombre
        FROM "Acreditacion"
    """, conexion_origen)

    # Crear diccionario {NOMBRE_MAYUS: ID}
    acreditaciones_dict = {
        row["nombre"].upper(): int(row["IdAcreditacion"])
        for _, row in acreditaciones_df.iterrows()
    }

    print("📤 Extrayendo datos desde la tabla 'PlantillasCertificados'...")
    df = pd.read_sql_query("""
        SELECT "id", "nombre", "json_default", "json_datos"
        FROM "PlantillasCertificados"
    """, conexion_origen)

    # ✅ Renombrar columnas
    df.rename(columns={
        "id": "id",
        "nombre": "nombre",
        "json_default": "plantilla",
        "json_datos": "datos"
    }, inplace=True)

    # ✅ Agregar timestamps
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    print(f"📄 Total de filas a procesar: {len(df)}")

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    for index, fila in df.iterrows():
        try:
            nombre_upper = fila["nombre"].upper()
            acreditacion_id = acreditaciones_dict.get(nombre_upper)

            cursor_destino.execute("""
                INSERT INTO plantilla_certificado (
                    id, nombre, plantilla, acreditacion_id, datos, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                int(fila["id"]),
                fila["nombre"],
                json.dumps(fila['plantilla']),
                acreditacion_id,
                json.dumps(fila['datos']),
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1
            print(f"✔️ Insertado id={fila['id']} con acreditacion_id={acreditacion_id}")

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
