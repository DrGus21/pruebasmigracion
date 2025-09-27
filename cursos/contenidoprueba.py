import psycopg2
import pandas as pd
from psycopg2.extras import execute_values
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import math
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

conexion_origen = get_origen_connection()
conexion_destino = get_destino_connection()

cursor_origen = conexion_origen.cursor()
cursor_destino = conexion_destino.cursor()


query_adjuntos = """
    SELECT 
        adj."IdProductoTemarioAdjunto" AS id,
        adj."ProductoTemario_id" AS old_modulo_id,
        adj."Sala_id" AS old_sala_id,
        adj."Orden" AS orden,
        adj."NombreFinal" AS nombre,
        adj."Tipo1" || '/' || adj."Tipo2" || '/' || adj."Tipo3" || '/' || adj."Tipo4" || '/' || adj."NombreArchivo" AS key,
        adj."guid_bunny" AS video_id,
        adj."library_id" AS library_id,
        adj."collection_id" AS collection_id
    FROM "ProductoTemarioAdjunto" adj
    ORDER BY adj."IdProductoTemarioAdjunto";
"""
cursor_origen.execute(query_adjuntos)
adjuntos = cursor_origen.fetchall()
print(f"📥 Adjuntos obtenidos desde origen: {len(adjuntos)}")


def obtener_modulos_nuevos(old_modulo_id, cursor):
    cursor.execute("""
        SELECT old_id, new_id 
        FROM modulo_migracion 
        WHERE old_id = %s
    """, (old_modulo_id,))
    return [row[1] for row in cursor.fetchall()]

def buscar_match(new_ids, old_sala_id, cursor):
    cursor.execute("""
        SELECT 
            m."id" AS modulo_id, 
            m."version_curso_id" AS version_curso_id_modulo,
            s."id" AS sala_id, 
            vc."id" AS version_curso_id,
            vc."modalidad_curso_id",
            s."nombre" AS sala_nombre
        FROM "modulo" m
        LEFT JOIN "sala" s 
            ON s."version_curso_id" = m."version_curso_id"
        LEFT JOIN "version_curso" vc
            ON vc."id" = m."version_curso_id"
        WHERE m.id = ANY(%s)
    """, (new_ids,))
    rows = cursor.fetchall()

    if old_sala_id:  # Caso en vivo
        for r in rows:
            if r[2] == old_sala_id:
                return r
    else:  # Caso asincrono
        for r in rows:
            if r[2] is None:
                return r
    return None


def procesar_chunk(chunk, idx):
    conexion = get_destino_connection()
    cursor = conexion.cursor()

    inserts_local = []
    errores_local = []

    for i, adj in enumerate(chunk, start=1):
        (id_origen, old_modulo_id, old_sala_id, orden, nombre,
         key, video_id, library_id, collection_id) = adj

        new_ids = obtener_modulos_nuevos(old_modulo_id, cursor)

        if not new_ids:
            errores_local.append({
                "id_origen": id_origen,
                "old_modulo_id": old_modulo_id,
                "old_sala_id": old_sala_id,
                "msg": "Modulo no mapeado (no existe en modulo_migracion)"
            })
            continue

        match = buscar_match(new_ids, old_sala_id, cursor)

        if not match:
            errores_local.append({
                "id_origen": id_origen,
                "old_modulo_id": old_modulo_id,
                "old_sala_id": old_sala_id,
                "new_ids": new_ids,
                "msg": "No se encontró sala destino para la version (fallo mapeo)"
            })
            continue

        (modulo_id, version_curso_id_modulo, sala_id, 
         version_curso_id, modalidad_curso_id, sala_nombre) = match

        inserts_local.append((
            id_origen, 
            nombre,        
            key,
            video_id,
            library_id,
            collection_id,
            orden,
            modulo_id,
            sala_id,
            version_curso_id,
            datetime.now(),
            datetime.now()
        ))

    cursor.close()
    conexion.close()
    print(f"✅ Hilo {idx} procesó {len(chunk)} filas → {len(inserts_local)} inserts, {len(errores_local)} errores")
    return inserts_local, errores_local

print("🚀 Iniciando migración con 5 hilos...")

n = len(adjuntos)
chunk_size = math.ceil(n / 5)
chunks = [adjuntos[i:i+chunk_size] for i in range(0, n, chunk_size)]

inserts = []
errores = []

with ThreadPoolExecutor(max_workers=5) as executor:
    futures = {executor.submit(procesar_chunk, chunk, idx): idx for idx, chunk in enumerate(chunks, start=1)}
    for future in as_completed(futures):
        ins, err = future.result()
        inserts.extend(ins)
        errores.extend(err)

if inserts:
    execute_values(cursor_destino, """
        INSERT INTO contenido (
            id, nombre, key, video_id, library_id, collection_id,
            orden, modulo_id, sala_id, version_curso_id,
            "createdAt", "updatedAt"
        )
        VALUES %s
    """, inserts)
    conexion_destino.commit()
    print(f"✅ Se insertaron {len(inserts)} registros en contenido.")
else:
    print("⚠️ No hubo registros válidos para insertar.")


if errores:
    df = pd.DataFrame(errores)
    df.to_csv("errores_contenido.csv", index=False)
    print(f"❌ Se encontraron {len(errores)} errores. Guardados en errores_contenido.csv")
else:
    print("🎉 No hubo errores en la migración.")


cursor_origen.close()
cursor_destino.close()
conexion_origen.close()
conexion_destino.close()

print("🏁 Migración de contenido finalizada.")
