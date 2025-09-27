import pandas as pd
from datetime import datetime, timezone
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

def migrar():
    now = datetime.now(timezone.utc)
    insertados, errores = 0, 0

    print("📤 Extrayendo preguntas y tags...")
    preguntas_df = pd.read_sql("SELECT id, enunciado, tags FROM pregunta", conexion_destino)
    evaluaciones_df = pd.read_sql("""
        SELECT e."IdEvaluacion" AS id, e."Evaluacion", e."Curso_id", c."Curso"
        FROM "Evaluacion" e
        JOIN "Curso" c ON e."Curso_id" = c."IdCurso"
    """, conexion_origen)

    # --- Cursor destino ---
    cursor_destino = conexion_destino.cursor()

    try:
        # --- Relacionar preguntas con evaluaciones por coincidencia de tag ---
        for _, preg_row in preguntas_df.iterrows():
            pregunta_id = int(preg_row["id"])
            tags = preg_row["tags"]
            if not tags:
                continue
            for tag in tags:
                tag = tag.lower()
                matched_evals = evaluaciones_df[evaluaciones_df["Curso"].str.lower().str.contains(tag)]
                for _, eval_row in matched_evals.iterrows():
                    eval_id = int(eval_row["id"])
                    try:
                        cursor_destino.execute("""
                            INSERT INTO evaluacion_pregunta_ep (evaluacion_id, pregunta_id, "createdAt", "updatedAt")
                            VALUES (%s, %s, %s, %s)
                      
                        """, (eval_id, pregunta_id, now, now))
                        conexion_destino.commit()
                        insertados += 1
                        print(f"✔️ Insertado evaluacion_id={eval_id} en pregunta_id={pregunta_id}")
                    except Exception as err:
                        conexion_destino.rollback()
                        errores += 1
                        print(f"❌ Error insertando evaluacion_id={eval_id} en pregunta_id={pregunta_id}: {err}")

    finally:
        cursor_destino.close()
        conexion_destino.close()

    print(f"\n✅ Migración completada. Insertados: {insertados} | Errores: {errores}")


if __name__ == "__main__":
    migrar()





