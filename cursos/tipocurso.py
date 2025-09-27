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
    print("📤 Extrayendo datos desde la tabla 'TipoCurso'...")

    df = pd.read_sql_query("""
        SELECT "IdTipoCurso", "TipoCurso"
        FROM "TipoCurso"
    """, conexion_origen)

    # Renombrar columnas 
    df.rename(columns={
        "IdTipoCurso": "id",
        "TipoCurso": "nombre",
    }, inplace=True)

    # timestamps
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    print(f"📄 Total de filas a procesar: {len(df)}")

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    for index, fila in df.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO tipo_curso (
                    id, nombre, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["nombre"],
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1
            print(f"✔️ Insertado: id={fila['id']}, nombre={fila['nombre']}")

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
