import psycopg2
import pandas as pd
from datetime import datetime, timezone
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

def norm(txt):
    if txt is None:
        return None
    return " ".join(str(txt).strip().lower().split())

# --- Conexión a la base de datos origen ---
conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()

try:
    cur_dest = conexion_destino.cursor()

    # 1) Traer todas las versiones (destino) y construir índice por (modalidad_curso_id, nombre)
    versiones_df = pd.read_sql_query("""
        SELECT id, modalidad_curso_id, nombre
        FROM version_curso
    """, conexion_destino)

    idx_vc = {}
    for _, r in versiones_df.iterrows():
        key = (int(r["modalidad_curso_id"]) if pd.notna(r["modalidad_curso_id"]) else None,
               norm(r["nombre"]))
        if key[0] is not None and key[1] is not None:
            idx_vc[key] = int(r["id"])

    print(f"🔎 Versiones indexadas: {len(idx_vc)}")

    # 2) Traer salas desde el origen
    salas_df = pd.read_sql_query("""
        SELECT
            "IdSala"          AS id,
            "Sala"            AS nombre,
            "Producto_id"     AS producto_id,
            "ClaveReunion"    AS password,
            "LinkZoom"        AS zoom_meeting
        FROM "Sala"
    """, conexion_origen)

    ahora = datetime.now(timezone.utc)
    insertados, errores, sin_match = 0, 0, 0

    for i, fila in salas_df.iterrows():
        try:
            producto_id = int(fila["producto_id"]) if pd.notna(fila["producto_id"]) else None
            nombre_norm = norm(fila["nombre"])

            if producto_id is None or not nombre_norm:
                raise Exception(f"Datos insuficientes para mapear version_curso (Producto_id={producto_id}, nombre='{fila['nombre']}')")

            # 3) Buscar el version_curso.id correcto por (modalidad_curso_id, nombre)
            vc_id = idx_vc.get((producto_id, nombre_norm))

            if vc_id is None:
                candidatos = versiones_df[versiones_df["modalidad_curso_id"] == producto_id]
                candidatos = candidatos[candidatos["nombre"].apply(lambda x: norm(x) == nombre_norm)]
                if not candidatos.empty:
                    vc_id = int(candidatos.iloc[0]["id"])

            if vc_id is None:
                sin_match += 1
                print(f"⚠️ Sin match version_curso para Producto_id={producto_id}, nombre='{fila['nombre']}'")
                continue

            # 4) Evitar duplicados
            cur_dest.execute("""
                SELECT id FROM sala
                WHERE version_curso_id = %s AND nombre = %s
                LIMIT 1
            """, (vc_id, fila["nombre"]))
            ya = cur_dest.fetchone()
            if ya:
                print(f"↩️ Ya existía sala '{fila['nombre']}' vinculada a version_curso_id={vc_id} (id={ya[0]}). Omitida.")
                continue

            # 5) Insertar sala (manteniendo id original para evitarme vainas con las relaciones de las demas tablas) 
            cur_dest.execute("""
                INSERT INTO sala (
                    id, version_curso_id, nombre, zoom_meeting, password, "createdAt", "updatedAt"
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                int(fila["id"]),   # mismo id q sala
                vc_id,             # version_curso_id correcto o eso creo :u
                fila["nombre"],    # nombre de sala
                fila["zoom_meeting"] if pd.notna(fila["zoom_meeting"]) and str(fila["zoom_meeting"]).strip() != "" else None,
                fila["password"] if pd.notna(fila["password"]) and str(fila["password"]).strip() != "" else None,
                ahora,
                ahora
            ))

            conexion_destino.commit()
            insertados += 1
            print(f"✅ Sala '{fila['nombre']}' → version_curso_id={vc_id}")

        except Exception as e:
            conexion_destino.rollback()
            errores += 1
            print(f"❌ Error con Sala origen id={fila.get('id')}: {e}")

    print(f"\n🏁 Listo. Insertados: {insertados} | Errores: {errores} | Sin match version_curso: {sin_match}")

except Exception as e:
    print(f"❗ Error general: {e}")

finally:
    conexion_origen.close()
    conexion_destino.close()
