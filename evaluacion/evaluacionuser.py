import uuid
from zoneinfo import ZoneInfo
from dateutil import parser
import psycopg2
import pandas as pd
from datetime import datetime, timezone
from psycopg2.extras import execute_values
import os
import sys
# --- Conexión a la base de datos origen ---
conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()
cursor_destino = conexion_destino.cursor()

# Crear tabla puente si no existe
cursor_destino.execute("""
    CREATE TABLE IF NOT EXISTS evaluacionesuser (
        old_id INT PRIMARY KEY,
        new_id UUID UNIQUE
    )
""")
conexion_destino.commit()

def formatear_fecha_lima(fecha_origen):
    if pd.isna(fecha_origen) or fecha_origen is None:
        return None
    if isinstance(fecha_origen, str):
        try:
            fecha_origen = parser.parse(fecha_origen)
        except Exception:
            return None
    if fecha_origen.tzinfo is None:
        fecha_origen = fecha_origen.replace(tzinfo=ZoneInfo("UTC"))
    fecha_lima = fecha_origen.astimezone(ZoneInfo("America/Lima"))
    return fecha_lima.strftime("%Y-%m-%dT%H:%M:%S.%f%z")[:-3] + "[America/Lima]"



def id_to_uuid(tabla: str, id_val: int) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{tabla}-{id_val}"))

try:
    print("📤 Extrayendo datos desde 'EvaluacionNota'...")

    df = pd.read_sql_query("""
        SELECT 
            "IdEvaluacionNota" AS id,
            "Usuario_id" AS usuario_id,
            "Evaluacion_id" AS evaluacion_id,
            "Nota" AS calificacion,
            "Intento" AS intento,
            "FechaInicio" AS fecha_inicio,
            "FechaFin" AS fecha_finalizacion
        FROM "EvaluacionNota"
    """, conexion_origen)

    cursor_destino.execute("""SELECT old_id, new_id FROM usuarios_migracion""")
    map_usuarios = {str(r[0]): r[1] for r in cursor_destino.fetchall()}

    cursor_destino.execute("""SELECT id FROM evaluacion""")
    evaluaciones_validas = {str(r[0]) for r in cursor_destino.fetchall()}

    print(f"📄 Total filas a procesar: {len(df)}")

    insertados = 0
    omitidos_usuario = 0
    omitidos_evaluacion = 0
    valores_main = []
    valores_puente = []

    for _, fila in df.iterrows():
        uuid_evaluser = id_to_uuid("evaluacionesuser", fila["id"])

        usuario_uuid = map_usuarios.get(str(fila["usuario_id"]))
        if not usuario_uuid:
            omitidos_usuario += 1
            continue

        if str(fila["evaluacion_id"]) not in evaluaciones_validas:
            omitidos_evaluacion += 1
            continue

        if fila["calificacion"] is not None:
            estado_nota = "aprobado" if fila["calificacion"] >= 14 else "desaprobado"
        else:
            estado_nota = None

        valores_main.append((
            uuid_evaluser,
            usuario_uuid,
            fila["evaluacion_id"],
            fila["calificacion"],
            fila["intento"],
            formatear_fecha_lima(fila["fecha_inicio"]),
            formatear_fecha_lima(fila["fecha_finalizacion"]),
            estado_nota,
            "finalizado",
            "evaluado"
        ))

        valores_puente.append((fila["id"], uuid_evaluser))

    if valores_main:
        execute_values(cursor_destino, """
            INSERT INTO usuario_evaluaciones (
                id, usuario_id, evaluacion_id, calificacion, intento, fecha_inicio, fecha_finalizacion, 
                estado_nota, estado_usuario, estado_examen
            ) VALUES %s
        """, valores_main)

        execute_values(cursor_destino, """
            INSERT INTO evaluacionesuser (old_id, new_id)
            VALUES %s
            ON CONFLICT (old_id) DO NOTHING
        """, valores_puente)

        conexion_destino.commit()
        insertados = len(valores_main)

    print(f"\n✅ Migración finalizada.")
    print(f"   ➤ Insertados: {insertados}")
    print(f"   ➤ Omitidos por usuario no migrado: {omitidos_usuario}")
    print(f"   ➤ Omitidos por evaluación inexistente: {omitidos_evaluacion}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
