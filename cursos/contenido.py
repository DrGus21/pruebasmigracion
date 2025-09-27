import pandas as pd
from sqlalchemy import text
from psycopg2.extras import execute_values
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import math

from core.db import get_origen_connection, get_destino_connection

def obtener_adjuntos():
    with get_origen_connection() as conn:
        df = pd.read_sql(text("""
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
            ORDER BY adj."IdProductoTemarioAdjunto"
        """), conn)
    print(f"📥 Adjuntos obtenidos desde origen: {len(df)}")
    return df


def obtener_modulos_nuevos(old_modulo_id, conn):
    result = conn.execute(text("""
        SELECT old_id, new_id 
        FROM modulo_migracion 
        WHERE old_id = :old_id
    """), {"old_id": old_modulo_id}).fetchall()
    return [r[1] for r in result]


def buscar_match(new_ids, old_sala_id, conn):
    result = conn.execute(text("""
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
        WHERE m.id = ANY(:new_ids)
    """), {"new_ids": new_ids}).fetchall()

    if old_sala_id:  # Caso en vivo
        for r in result:
            if r[2] == old_sala_id:
                return r
    else:  # Caso asincrono
        for r in result:
            if r[2] is None:
                return r
    return None


def procesar_chunk(chunk, idx):
    conn = get_destino_connection()
    inserts_local = []
    errores_local = []

    for adj in chunk.itertuples(index=False):
        (id_origen, old_modulo_id, old_sala_id, orden, nombre,
         key, video_id, library_id, collection_id) = adj

        new_ids = obtener_modulos_nuevos(old_modulo_id, conn)

        if not new_ids:
            errores_local.append({
                "id_origen": id_origen,
                "old_modulo_id": old_modulo_id,
                "old_sala_id": old_sala_id,
                "msg": "Modulo no mapeado (no existe en modulo_migracion)"
            })
            continue

        match = buscar_match(new_ids, old_sala_id, conn)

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

    conn.close()
    print(f"✅ Hilo {idx} procesó {len(chunk)} filas → {len(inserts_local)} inserts, {len(errores_local)} errores")
    return inserts_local, errores_local


def migrar_contenido():
    adjuntos = obtener_adjuntos()
    n = len(adjuntos)
    chunk_size = math.ceil(n / 5)
    chunks = [adjuntos.iloc[i:i+chunk_size] for i in range(0, n, chunk_size)]

    inserts = []
    errores = []

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = {executor.submit(procesar_chunk, chunk, idx): idx for idx, chunk in enumerate(chunks, start=1)}
        for future in as_completed(futures):
            ins, err = future.result()
            inserts.extend(ins)
            errores.extend(err)

    if inserts:
        with get_destino_connection() as conn:
            raw_conn = conn.connection  # psycopg2 desde SQLAlchemy
            cur = raw_conn.cursor()
            execute_values(cur, """
                INSERT INTO contenido (
                    id, nombre, key, video_id, library_id, collection_id,
                    orden, modulo_id, sala_id, version_curso_id,
                    "createdAt", "updatedAt"
                )
                VALUES %s
            """, inserts)
            raw_conn.commit()
        print(f"✅ Se insertaron {len(inserts)} registros en contenido.")
    else:
        print("⚠️ No hubo registros válidos para insertar.")

    if errores:
        pd.DataFrame(errores).to_csv("errores_contenido.csv", index=False)
        print(f"❌ Se encontraron {len(errores)} errores. Guardados en errores_contenido.csv")
    else:
        print("🎉 No hubo errores en la migración.")

    print("🏁 Migración de contenido finalizada.")
