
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
    cursor_destino = conexion_destino.cursor()
    now = datetime.now(timezone.utc)

    print("📤 Extrayendo datos desde Producto + Precio + Introducción...")
    df = pd.read_sql_query("""
       
 SELECT 
            p."IdProducto" AS id,
            p."Curso_id",
            p."TipoModalidad_id",
            pp."Precio",
            pp."PrecioAnterior"
           
        FROM "Producto" p
        LEFT JOIN "ProductoPrecio" pp ON pp."Producto_id" = p."IdProducto"
        WHERE p."Curso_id" IS NOT NULL
    """, conexion_origen)

    df["createdAt"] = now
    df["updatedAt"] = now
 

    print(f"📄 Total registros a insertar: {len(df)}")

    insertados, errores = 0, 0
    for index, fila in df.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO modalidad_curso (
                    id, curso_id, modalidad_id, precio, precio_anterior, "createdAt", "updatedAt"
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                int(fila["id"]),
                int(fila["Curso_id"]),
                int(fila["TipoModalidad_id"]) if pd.notnull(fila["TipoModalidad_id"]) else None,
                fila["Precio"],
                fila["PrecioAnterior"],
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1
            print(f"✔️ Insertado: id={fila['id']}, curso_id={fila['Curso_id']}")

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
