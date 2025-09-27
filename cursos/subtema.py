import psycopg2
import pandas as pd
from psycopg2.extras import execute_values
from datetime import datetime
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# ==== CONEXIONES ====
conexion_origen = get_origen_connection()

conexion_destino = get_destino_connection()

cursor_destino = conexion_destino.cursor()

# ==== CARGAR DATOS ORIGEN ====
print("📥 Cargando subtemas desde ProductoTemarioContenido...")
df_subtemas = pd.read_sql_query("""
    SELECT 
        ptc."IdProductoTemarioContenido" AS subtema_id,
        ptc."ProductoTemarioContenido" AS nombre,
        ptc."ProductoTemario_id" AS old_modulo_id
    FROM "ProductoTemarioContenido" ptc
    ORDER BY ptc."IdProductoTemarioContenido" ASC;
""", conexion_origen)

print(f"📊 Subtemas en origen: {len(df_subtemas)}")

print("📥 Cargando mapeo de modulos...")
df_migracion = pd.read_sql_query("""
    SELECT old_id, new_id 
    FROM modulo_migracion
""", conexion_destino)

print(f"📊 Total mappings en modulo_migracion: {len(df_migracion)}")

#duplicar subtemas
df_duplicados = df_subtemas.merge(
    df_migracion,
    left_on="old_modulo_id",
    right_on="old_id",
    how="inner"
)

print(f"📊 Subtemas tras duplicación (esperado mayor a origen): {len(df_duplicados)}")

now = datetime.now()
registros = [
    (row["nombre"], row["new_id"], now, now)
    for _, row in df_duplicados.iterrows()
]

print(f"📝 Total de registros listos para insertar: {len(registros)}")

# ==== INSERTAR EN BLOQUES ====
batch_size = 5000
insertados, errores = 0, 0

for i in range(0, len(registros), batch_size):
    batch = registros[i:i+batch_size]
    try:
        execute_values(cursor_destino, """
            INSERT INTO subtema (nombre, modulo_id, "createdAt", "updatedAt")
            VALUES %s
        """, batch)
        conexion_destino.commit()
        insertados += len(batch)
        print(f"✔️ Insertado bloque {i}–{i+len(batch)}")
    except Exception as e:
        conexion_destino.rollback()
        errores += len(batch)
        print(f"❌ Error en bloque {i}–{i+len(batch)}: {e}")

print(f"\n✅ Migración finalizada. Insertados: {insertados} | Errores: {errores}")

conexion_origen.close()
conexion_destino.close()
