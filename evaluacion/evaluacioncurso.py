import pandas as pd
from datetime import datetime
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection


conexion_origen = get_origen_connection()


conexion_destino = get_destino_connection()
    df_eval_antigua = pd.read_sql_query("""
        SELECT "IdEvaluacion", "Curso_id", "Descripcion", "TipoEvaluacion"
        FROM "Evaluacion"
        WHERE "Curso_id" IS NOT NULL
    """, conexion_origen)

    # 2. Evaluaciones nuevas
    df_eval_nueva = pd.read_sql_query("""
        SELECT id, descripcion
        FROM evaluacion
    """, conexion_destino)

    # 3. Modalidad_curso (destino)
    df_modalidad = pd.read_sql_query("""
        SELECT id, curso_id
        FROM modalidad_curso
    """, conexion_destino)

    # 4. Versiones de curso (destino)
    df_version = pd.read_sql_query("""
        SELECT id, modalidad_curso_id
        FROM version_curso
    """, conexion_destino)

    print("Procesando asignación de evaluaciones en tabla relacional...")

    insertados, errores = 0, 0
    ahora = datetime.now()

    for _, mod in df_modalidad.iterrows():
        modalidad_curso_id = mod["id"]
        curso_id = mod["curso_id"]

        # Evaluaciones antiguas del curso 
        evals = df_eval_antigua[df_eval_antigua["Curso_id"] == curso_id]

        evaluaciones_lista = []

        if not evals.empty:
            # Evaluación media/parcial  porque por alguna razon son dos nombres diferentes xd(Tipo 1)
            eval_media = evals[evals["TipoEvaluacion"].astype(str) == "1"]
            if not eval_media.empty:
                eval_media_new = df_eval_nueva[df_eval_nueva["descripcion"] == eval_media.iloc[0]["Descripcion"]]
                if not eval_media_new.empty:
                    evaluaciones_lista.append({
                        "evaluacion_id": int(eval_media_new.iloc[0]["id"]),
                        "tipo_evaluacion": "media"
                    })

            # Evaluación final (Tipo 2)
            eval_final = evals[evals["TipoEvaluacion"].astype(str) == "2"]
            if not eval_final.empty:
                eval_final_new = df_eval_nueva[df_eval_nueva["descripcion"] == eval_final.iloc[0]["Descripcion"]]
                if not eval_final_new.empty:
                    evaluaciones_lista.append({
                        "evaluacion_id": int(eval_final_new.iloc[0]["id"]),
                        "tipo_evaluacion": "final"
                    })

        # Buscar versiones vinculadas a esa modalidad
        versiones = df_version[df_version["modalidad_curso_id"] == modalidad_curso_id]

        for _, version in versiones.iterrows():
            for ev in evaluaciones_lista:
                try:
                    cursor_destino.execute("""
                        INSERT INTO "Evaluacion_Curso" (versioncurso_id, evaluacion_id, tipo_evaluacion, estado, "createdAt", "updatedAt")
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (
                        int(version["id"]),       
                        ev["evaluacion_id"],      
                        ev["tipo_evaluacion"],    
                        True,                     
                        ahora,
                        ahora
                    ))
                    insertados += 1
                    print(f"✔️ Insertado evaluacion_id={ev['evaluacion_id']} ({ev['tipo_evaluacion']}) en version_curso.id={version['id']}")
                except Exception as err:
                    errores += 1
                    print(f"❌ Error en version_curso.id={version['id']}: {err}")

    conexion_destino.commit()
    print(f"\n✅ Proceso finalizado. Registros insertados: {insertados} | Errores: {errores}")

except Exception as e:
    print("❌ Error general:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
