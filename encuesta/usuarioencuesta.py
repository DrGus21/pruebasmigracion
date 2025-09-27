import psycopg2
import pandas as pd
from datetime import datetime, timezone
from psycopg2.extras import execute_values
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo datos desde 'EncuestaRespuesta' y 'EncuestaRespondida'...")

    df = pd.read_sql_query("""
        SELECT 
            en."IdEncuesta" AS encuesta_id,
            entr."EncuestaPregunta_id" AS pregunta_id,
            encres."Usuario_id" AS usuario_id,
            encres."Producto_id" AS producto_id,
            entr."Respuesta" AS respuesta
        FROM "EncuestaRespuesta" entr
        INNER JOIN "EncuestaRespondida" encres 
            ON encres."IdEncuestaRespondida" = entr."EncuestaRespondida_id"
        INNER JOIN "Encuesta" en 
            ON en."IdEncuesta" = encres."Encuesta_id"
    """, conexion_origen)

    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now

    cursor_destino = conexion_destino.cursor()

    cursor_destino.execute("""SELECT old_id, new_id FROM usuarios_migracion""")
    map_usuarios = {str(r[0]): r[1] for r in cursor_destino.fetchall()}

    cursor_destino.execute("""
        SELECT mc."id" as modalidad_curso_id, vc."id" as version_curso_id
        FROM modalidad_curso mc
        INNER JOIN version_curso vc ON vc.modalidad_curso_id = mc.id
    """)
    map_version = {str(r[0]): r[1] for r in cursor_destino.fetchall()}

    print(f"📄 Total filas a procesar: {len(df)}")

    insertados = 0
    omitidos_usuario = 0
    omitidos_version = 0
    valores = []

    for _, fila in df.iterrows():
        usuario_uuid = map_usuarios.get(str(fila["usuario_id"]))
        if not usuario_uuid:
            omitidos_usuario += 1
            continue

        version_curso_id = map_version.get(str(fila["producto_id"]))
        if not version_curso_id:
            omitidos_version += 1
            continue

        respuesta = str(fila["respuesta"]).strip() if fila["respuesta"] is not None else None
        if not respuesta or respuesta == "":
            continue
        if fila["pregunta_id"] > 13: #por alguna razon en la antigua hay 13 preguntas y en la tabla encuesta respuesta llama a id 16 o 17 XD
            fila["pregunta_id"] = 13

        valores.append((
            usuario_uuid,
            fila["pregunta_id"],
            version_curso_id,
            respuesta,
            fila["createdAt"],
            fila["updatedAt"]
        ))

    if valores:
        execute_values(cursor_destino, """
            INSERT INTO usuario_encuesta_respuesta (
                usuario_id, pregunta_id, version_curso_id, respuesta, "createdAt", "updatedAt"
            ) VALUES %s
        """, valores)
        conexion_destino.commit()
        insertados = len(valores)

    print(f"\n✅ Migración finalizada.")
    print(f"   ➤ Insertados: {insertados}")
    print(f"   ➤ Omitidos por usuario no migrado: {omitidos_usuario}")
    print(f"   ➤ Omitidos por versión no encontrada: {omitidos_version}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
