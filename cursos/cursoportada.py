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
            "IdProductoAdjunto" AS id,
            "Curso_id" AS curso_id,
            "Tipo1", "Tipo2", "Tipo3", "Tipo4", "NombreArchivo"
        FROM "ProductoAdjunto"
    
    """, conexion_origen)

    print(f"📄 Total de filas a procesar: {len(df)}")

    # Construcción de url_image
    df["url_image"] = df.apply(lambda row: f'{row["Tipo1"]}/{row["Tipo2"]}/{row["Tipo3"]}/{row["Tipo4"]}/{row["NombreArchivo"]}', axis=1)

    # Agregar timestamps actuales con zona horaria UTC
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    for index, fila in df.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO curso_portada (
                    id, url_image, curso_id, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["url_image"],
                fila["curso_id"],
                fila["createdAt"],
                fila["updatedAt"]
            ))
            insertados += 1

        except Exception as err:
            errores += 1
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    conexion_destino.commit()
    print(f"\n✅ Migración completada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
