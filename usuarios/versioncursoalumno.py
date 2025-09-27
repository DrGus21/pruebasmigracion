import psycopg2
import pandas as pd
from datetime import datetime, timezone, timedelta
import json
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection


# --- Conexiones principales ---
conexion_origen = get_origen_connection()

conexion_destino = get_destino_connection()

# --- Extracción inicial ---
print("📤 Extrayendo datos desde ProductoStock...")
producto_stock_df = pd.read_sql_query("""
    SELECT "IdProductoStock", "Usuario_id", "Producto_id"
    FROM "ProductoStock"
""", conexion_origen)

print("📤 Extrayendo SalaUsuario (para modalidad en vivo)...")
sala_usuario_df = pd.read_sql_query("""
    SELECT "IdSalaUsuario", "Sala_id", "Usuario_id"
    FROM "SalaUsuario"
""", conexion_origen)

now = datetime.now(timezone.utc)

# Preprocesamiento
producto_stock_df["fecha_adquisicion"] = "2025-08-12T12:21:31.147-05:00[America/Lima]"
producto_stock_df["fecha_vencimiento"] = "2025-08-12T12:21:31.147-05:00[America/Lima]"
producto_stock_df["numero_renovaciones"] = 0
producto_stock_df["origen_acceso"] = "migracion"
producto_stock_df["observaciones"] = None
producto_stock_df["membresia_usuario_id"] = None
producto_stock_df["progress"] = 0
producto_stock_df["createdAt"] = now
producto_stock_df["updatedAt"] = now

print(f"📄 Total registros a procesar: {len(producto_stock_df)}")


# --- Función de procesamiento de chunk ---
def procesar_chunk(chunk, idx):
    conexion = get_destino_connection()
    cursor = conexion.cursor()

    insertados, errores = 0, 0

    for _, fila in chunk.iterrows():
        try:
            usuario_id = fila["Usuario_id"]
            producto_id = fila["Producto_id"]

            # Mapear usuario
            cursor.execute("""
                SELECT new_id FROM usuarios_migracion WHERE old_id = %s
            """, (usuario_id,))
            res_user = cursor.fetchone()
            if not res_user:
                print(f"[Hilo {idx}] ⚠️ Usuario no migrado: {usuario_id} → omitido")
                errores += 1
                continue
            usuario_uuid = res_user[0]

            # Mapear versión de curso
            cursor.execute("""
                SELECT id FROM version_curso WHERE modalidad_curso_id = %s
            """, (producto_id,))
            res_version = cursor.fetchone()
            if not res_version:
                print(f"[Hilo {idx}] ⚠️ No se encontró version_curso para producto {producto_id}")
                errores += 1
                continue
            version_curso_id = res_version[0]

            # Resolver acreditaciones
            cursor.execute("""
                SELECT acreditacion_id FROM curso_acreditacion
                WHERE curso_id = (SELECT curso_id FROM version_curso WHERE id = %s)
            """, (version_curso_id,))
            acreditaciones = cursor.fetchall()
            if acreditaciones:
                ids_unicos = {a[0] for a in acreditaciones}
                acreditaciones_json = json.dumps(
                    [{"acreditacion_id": aid} for aid in ids_unicos]
                )
            else:
                acreditaciones_json = "[]"

            cursor.execute("""
                INSERT INTO version_curso_usuario (
                    id, version_curso_id, usuario_id, estado, fecha_adquisicion, fecha_vencimiento,
                    numero_renovaciones, origen_acceso, membresia_usuario_id, progress,
                    observaciones, acreditaciones, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                int(fila["IdProductoStock"]),
                version_curso_id,
                usuario_uuid,
                True,
                fila["fecha_vencimiento"],
                fila["numero_renovaciones"],
                fila["origen_acceso"],
                fila["membresia_usuario_id"],
                fila["progress"],
                fila["observaciones"],
                acreditaciones_json,
                fila["createdAt"],
                fila["updatedAt"]
            ))

            conexion.commit()
            insertados += 1
            print(f"[Hilo {idx}] ✔️ Insertado ProductoStock={fila['IdProductoStock']}")

        except Exception as err:
            conexion.rollback()
            errores += 1
            print(f"[Hilo {idx}] ❌ Error en ProductoStock={fila['IdProductoStock']}: {err}")

    cursor.close()
    conexion.close()
    return insertados, errores


# --- Paralelización con 5 hilos ---
n = len(producto_stock_df)
chunk_size = math.ceil(n / 5)
chunks = [producto_stock_df.iloc[i:i+chunk_size] for i in range(0, n, chunk_size)]

total_insertados, total_errores = 0, 0

print("🚀 Iniciando migración con 5 hilos...")

with ThreadPoolExecutor(max_workers=5) as executor:
    futures = {executor.submit(procesar_chunk, chunk, idx): idx for idx, chunk in enumerate(chunks, start=1)}
    for future in as_completed(futures):
        ins, err = future.result()
        total_insertados += ins
        total_errores += err

print(f"\n✅ Migración finalizada: {total_insertados} insertados | {total_errores} errores.")

# --- Cierre conexiones ---
conexion_origen.close()
conexion_destino.close()
