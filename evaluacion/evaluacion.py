from datetime import datetime
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# --- Conexiones centralizadas ---
conexion_origen = get_origen_connection()
conexion_destino = get_destino_connection()

cur_origen = conexion_origen.cursor()
cur_destino = conexion_destino.cursor()

# Traer evaluaciones desde la BD antigua
cur_origen.execute("""
    SELECT e."IdEvaluacion", e."Evaluacion", e."Descripcion", e."Duracion", e."IntentosR",
           e."BancoPregunta_id", e."Estado_id", e."UltimaFechMod"
    FROM "Evaluacion" e
""")
evaluaciones = cur_origen.fetchall()

for ev in evaluaciones:
    id_eval, evaluacion, descripcion, duracion, intentos, banco_pregunta_id, estado_id, fecha_mod = ev

    # Contar cantidad de preguntas de ese banco
    cur_origen.execute("""
        SELECT COUNT("IdPregunta") 
        FROM "Pregunta"
        WHERE "BancoPregunta_id" = %s
    """, (banco_pregunta_id,))
    cantidad_preguntas = cur_origen.fetchone()[0]

    # Mapear estado
    estado = "publicada" if estado_id == '1' else "no publicada"

    cur_destino.execute("""
        INSERT INTO evaluacion (id, titulo, descripcion, puntaje_total, duracion_minutos, estado, intentos,
                                cantidad_preguntas, fecha_inicio, fecha_cierre, "createdAt", "updatedAt")
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
        ON CONFLICT (id) DO NOTHING
    """, (
        id_eval,
        f"PB {evaluacion}",
        descripcion,
        20,  #puntaje fijo
        duracion,
        estado,
        intentos,
        cantidad_preguntas,
        fecha_mod,
        fecha_mod
    ))

conexion_destino.commit()
cur_origen.close()
cur_destino.close()
conexion_origen.close()
conexion_destino.close()

print("✅ Migración de evaluaciones completada.")
