import psycopg2
import pandas as pd
from datetime import datetime
import json
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

#la misma vaina que preguntaconnombre solo que este da codigo curso lo dejo por siaca pero es lo mismo
def convertir_respuesta_correcta(opciones, orden_correcto):
    """ Devuelve las respuestas correctas según los índices (1-based) como JSON """
    if not isinstance(opciones, list) or not opciones or not orden_correcto:
        return json.dumps([])

    try:
        indices = [int(x.strip()) - 1 for x in str(orden_correcto).split(",") if x.strip().isdigit()]
        correctas = [opciones[i] for i in indices if 0 <= i < len(opciones)]
        return json.dumps(correctas, ensure_ascii=False)
    except:
        return json.dumps([])

def determinar_tipo(orden_correcto):
    """ Devuelve 'unica' o 'multiple' según la cantidad de respuestas """
    if not orden_correcto:
        return "unica"
    return "multiple" if "," in str(orden_correcto) else "unica"

# --- Conexión origen ---
conexion_origen = get_origen_connection()

# --- Conexión destino ---
conexion_destino = get_destino_connection()

try:
    print("📤 Extrayendo preguntas con respuestas y curso...")

    df = pd.read_sql_query("""
        SELECT 
            p."IdPregunta" AS id, 
            p."Pregunta" AS enunciado, 
            p."TipoPregunta" AS tipo_raw,
            p."RespuestaCorrecta" AS orden_correcto,
            bp."Curso_id",
            c."CodigoCurso",
            json_agg(r."Respuesta" ORDER BY r."Orden") AS opciones
        FROM "Respuesta" r
        JOIN "Pregunta" p ON r."Pregunta_id" = p."IdPregunta"
        JOIN "BancoPregunta" bp ON p."BancoPregunta_id" = bp."IdBancoPregunta"
        JOIN "Curso" c ON bp."Curso_id" = c."IdCurso"
        GROUP BY p."IdPregunta", p."Pregunta", p."TipoPregunta", p."RespuestaCorrecta", bp."Curso_id", c."CodigoCurso"
    """, conexion_origen)

    print(f"📄 Total de preguntas: {len(df)}")

    now = datetime.utcnow()
    df["createdAt"] = now
    df["updatedAt"] = now

    cursor_destino = conexion_destino.cursor()
    insertados = errores = 0

    for index, fila in df.iterrows():
        try:
            opciones_json = json.dumps(fila["opciones"], ensure_ascii=False)
            respuestas_json = convertir_respuesta_correcta(fila["opciones"], fila["orden_correcto"])
            tipo_final = determinar_tipo(fila["orden_correcto"])
            tags_json = json.dumps([fila["CodigoCurso"]], ensure_ascii=False)

            cursor_destino.execute("""
                INSERT INTO pregunta (
                    id, enunciado, tipo, imagen, opciones, respuestas_correctas, tags, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, (
                fila["id"],
                fila["enunciado"],
                tipo_final,
                None,  # Imagen siempre null
                opciones_json,
                respuestas_json,
                tags_json,
                fila["createdAt"],
                fila["updatedAt"]
            ))

            conexion_destino.commit()
            insertados += 1
            print(f"✅ Insertado ID {fila['id']}: {fila['enunciado'][:50]}...")

        except Exception as err:
            conexion_destino.rollback()
            errores += 1
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    print(f"\n✅ Migración finalizada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()
