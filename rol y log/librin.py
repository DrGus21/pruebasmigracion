import psycopg2
import pandas as pd
import json
from dateutil import parser
from zoneinfo import ZoneInfo
from datetime import datetime
from psycopg2.extras import execute_values
import os
import sys


# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# 🔗 Conexiones centralizadas
conexion_origen = get_origen_connection()

# --- Conexión a la base de datos destino ---
conexion_destino = get_destino_connection()


def formatear_fecha(fecha_origen):
    """Convierte fecha a formato compatible con TIMESTAMPTZ en Lima"""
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
    return fecha_lima


def convertir_a_json(valor):
    """Convierte valores a JSON válido"""
    if valor is None:
        return "[]"
    if isinstance(valor, list):
        return json.dumps(valor)
    if isinstance(valor, str):
        try:
            return json.dumps(json.loads(valor))
        except:
            return json.dumps([valor])
    return json.dumps(valor)


def migrar_libro_reclamaciones(batch_size=5000):
    cursor_destino = conexion_destino.cursor()

    try:
        print("📤 Iniciando migración de libro_reclamaciones...")
        insertados = 0
        errores = 0

        for chunk in pd.read_sql(
            """
            SELECT 
                "id", "nombres", "apellidos", "dni", "departamento", "provincia", "distrito", 
                "domicilio", "telefono", "email", "tipo_bien", "tipo_registro", "motivo", 
                "descripcion", "solicitud", "evidencias", "respuesta_instituto", "estado", 
                "fecha_creacion", "fecha_actualizacion", "acepto_terminos", "codigo_reclamo", 
                "evidencias_ccd"
            FROM "libro_reclamaciones"
            """,
            conexion_origen,
            chunksize=batch_size
        ):
            try:
                print(f"🔄 Procesando chunk de {len(chunk)} registros...")

                # Formatear fechas
                chunk["fecha_creacion"] = chunk["fecha_creacion"].apply(formatear_fecha)
                chunk["fecha_actualizacion"] = chunk["fecha_actualizacion"].apply(formatear_fecha)

                # Convertir campos JSON
                chunk["evidencias"] = chunk["evidencias"].apply(convertir_a_json)
                chunk["evidencias_ccd"] = chunk["evidencias_ccd"].apply(convertir_a_json)

                # Preparar datos
                values = list(
                    chunk[[
                        "id", "nombres", "apellidos", "dni", "departamento", "provincia", 
                        "distrito", "domicilio", "telefono", "email", "tipo_bien", 
                        "tipo_registro", "motivo", "descripcion", "solicitud", "evidencias", 
                        "respuesta_instituto", "estado", "fecha_creacion", "fecha_actualizacion", 
                        "acepto_terminos", "codigo_reclamo", "evidencias_ccd"
                    ]].itertuples(index=False, name=None)
                )

                # Bulk insert
                execute_values(
                    cursor_destino,
                    """
                    INSERT INTO libro_reclamaciones (
                        id, nombres, apellidos, dni, departamento, provincia, distrito, domicilio,
                        telefono, email, tipo_bien, tipo_registro, motivo, descripcion, solicitud,
                        evidencias, respuesta_instituto, estado, fecha_creacion, fecha_actualizacion,
                        acepto_terminos, codigo_reclamo, evidencias_ccd
                    ) VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    values
                )

                insertados += len(values)
                print(f"✔️ Chunk procesado: {len(values)} insertados")

            except Exception as e:
                conexion_destino.rollback()
                errores += len(chunk)
                print(f"❌ Error en chunk ({len(chunk)} registros): {e}")

            conexion_destino.commit()

        print(f"\n✅ Migración completada. Insertados: {insertados} | Errores: {errores}")

    except Exception as e:
        print(f"❌ Error global: {e}")
        conexion_destino.rollback()

    finally:
        cursor_destino.close()
        conexion_origen.close()
        conexion_destino.close()


if __name__ == "__main__":
    migrar_libro_reclamaciones(batch_size=2000)
