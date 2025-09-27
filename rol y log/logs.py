from zoneinfo import ZoneInfo
from dateutil import parser
import psycopg2
import pandas as pd
from datetime import datetime
from psycopg2.extras import execute_values
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection


# --- Conexión origen ---
conexion_origen = get_origen_connection()

# --- Conexión destino ---
conexion_destino = get_destino_connection()


def formatear_fecha(fecha_origen):
    """Convierte fecha a formato TIMESTAMPTZ en Lima"""
    if pd.isna(fecha_origen) or fecha_origen is None:
        return None
    if isinstance(fecha_origen, str):
        try:
            fecha_origen = parser.parse(fecha_origen)
        except Exception:
            return None
    if fecha_origen.tzinfo is None:
        fecha_origen = fecha_origen.replace(tzinfo=ZoneInfo("UTC"))
    return fecha_origen.astimezone(ZoneInfo("America/Lima"))


def migrar_logs(batch_size=5000):
    cursor_destino = conexion_destino.cursor()
    insertados = 0
    errores = 0

    try:
        print("📤 Iniciando migración de logs_sistema en bloques...")

        for chunk in pd.read_sql_query(
            """
            SELECT 
                "id" AS id, 
                "usuario_id" AS usuario_id,
                "nombre_usuario" AS nombre_usuario,
                "rol_usuario" AS rol,
                "accion" AS accion,
                "descripcion" AS descripcion,
                "ip_origen" AS ip_origen,
                "user_agent" AS user_agent,
                "url_afectada" AS url_afectada,
                "metodo_http" AS metodo_http,
                "exitoso" AS exito,
                "fecha_hora" AS fecha                                        
            FROM "logs_sistema"
            ORDER BY "id"
            """,
            conexion_origen,
            chunksize=batch_size
        ):
            print(f"🔄 Procesando bloque de {len(chunk)} registros...")

            now = datetime.utcnow()
            chunk["createdAt"] = now
            chunk["updatedAt"] = now
            chunk["fecha"] = chunk["fecha"].apply(formatear_fecha)

            values = list(
                chunk[[
                    "id", "usuario_id", "nombre_usuario", "rol", "accion", "descripcion",
                    "ip_origen", "user_agent", "url_afectada", "metodo_http", "exito",
                    "fecha", "createdAt", "updatedAt"
                ]].itertuples(index=False, name=None)
            )

            try:
                execute_values(
                    cursor_destino,
                    """
                    INSERT INTO logs (
                        id, usuario_id, nombre_usuario, rol, accion, descripcion, ip_origen,
                        user_agent, url_afectada, metodo_http, exito, fecha, "createdAt", "updatedAt"
                    ) VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    values
                )
                conexion_destino.commit()
                insertados += len(values)
                print(f"✔️ Insertados {len(values)} registros en este bloque")

            except Exception as e:
                conexion_destino.rollback()
                errores += len(values)
                print(f"❌ Error en bloque: {e}")

        print(f"\n✅ Migración completada. Insertados: {insertados} | Errores: {errores}")

    except Exception as e:
        print("❌ Error global:", e)
        conexion_destino.rollback()

    finally:
        cursor_destino.close()
        conexion_origen.close()
        conexion_destino.close()


if __name__ == "__main__":
    migrar_logs(batch_size=2000)
