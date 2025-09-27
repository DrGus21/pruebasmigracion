from email import parser
from zoneinfo import ZoneInfo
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

# --- Conexión origen ---
conexion_origen = get_origen_connection()

# --- Conexión destino ---
conexion_destino = get_destino_connection()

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

try:
    
    cursor_destino = conexion_destino.cursor()
 
    #Extraer cursos EN VIVO desde Sala
    print("📤 Extrayendo cursos EN VIVO desde 'Sala'...")
    salas_df = pd.read_sql_query("""
        SELECT s."Sala" AS nombre,
               s."Producto_id" AS modalidad_curso_id,
               s."FechaInicio" AS fecha_inicio,
               s."FechaFin" AS fecha_fin,
               s."Horario" AS horario,
               s."MaximoAlumnos" AS maximo_alumnos,
               s."Frecuencia" AS frecuencia,
               s."NumeroWhatsapp" AS link_whatsapp,
               s."Estado_id" AS estado_id
        FROM "Sala" s
    """, conexion_origen)

    if not salas_df.empty:
        salas_df["estado"] = True
        salas_df["nombre"] = salas_df["nombre"].fillna("CURSO EN VIVO")
        salas_df["key_introduccion"] = "Multimedia/Video/Cursos/PresentacionesCursos/VIDEO INSTITUCIONAL.mp4"
    else:
        salas_df = pd.DataFrame()

    #Extraer cursos ASINCRÓNICOS
    print("📤 Extrayendo cursos ASINCRÓNICOS desde 'Producto'...")
    asin_df = pd.read_sql_query("""
    		     SELECT 
			 p."IdProducto" AS modalidad_curso_id
        FROM "Producto" p
					 where p."TipoModalidad_id" = 2
    """, conexion_origen)

    if not asin_df.empty:
        asin_df["nombre"] = "ASINCRONICO"
        asin_df["fecha_inicio"] = None
        asin_df["fecha_fin"] = None
        asin_df["horario"] = None
        asin_df["maximo_alumnos"] = None
        asin_df["frecuencia"] = None
        asin_df["link_whatsapp"] = None
        asin_df["estado"] = True  
        asin_df["key_introduccion"] = "Multimedia/Video/Cursos/PresentacionesCursos/VIDEO INSTITUCIONAL.mp4"
    else:
        asin_df = pd.DataFrame()

    df = pd.concat([salas_df, asin_df], ignore_index=True, sort=False)

    #timestamps
    now = datetime.now(timezone.utc)
    df["createdAt"] = now
    df["updatedAt"] = now
    df["evaluaciones"] = "[]"  # valor fijo para evitar wbds


    print(f"📄 Total de filas a procesar: {len(df)}")

    insertados, errores = 0, 0

    for index, fila in df.iterrows():
        try:
            cursor_destino.execute("""
                INSERT INTO version_curso (
                    modalidad_curso_id, nombre, key_introduccion,
                    frecuencia, fecha_inicio, fecha_fin, horario, maximo_alumnos,
                    estado, link_whatsapp, "createdAt", "updatedAt", evaluaciones
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                fila.get("modalidad_curso_id"),
                fila.get("nombre"),
                fila.get("key_introduccion"),
                fila.get("frecuencia"),
                formatear_fecha_lima(fila.get("fecha_inicio")),
                formatear_fecha_lima(fila.get("fecha_fin")),
                fila.get("horario"),
                fila.get("maximo_alumnos"),
                fila.get("estado"),
                fila.get("link_whatsapp"),
                fila.get("createdAt"),
                fila.get("updatedAt"),
                fila.get("evaluaciones")
            ))
            conexion_destino.commit()
            insertados += 1
            print(f"✔️ Insertado: id={fila['modalidad_curso_id']}, nombre={fila['nombre']}")

        except Exception as err:
            conexion_destino.rollback()
            errores += 1
            print(f"❌ Error en fila {index}: {err}")
            print(f"   ➤ Datos omitidos: {fila.to_dict()}")

    print(f"\n✅ Migración finalizada: {insertados} insertados | {errores} con error.")

except Exception as e:
    print(f"❗ Error general: {e}")

finally:
    conexion_origen.close()
    conexion_destino.close()
