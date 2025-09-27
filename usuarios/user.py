import pandas as pd
import uuid
import datetime
import bcrypt
from psycopg2.extras import execute_values
from zoneinfo import ZoneInfo
from datetime import datetime, date
from dateutil import parser
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import sys
# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

# ==== CONEXIONES ====

conexion_origen = get_origen_connection()
conexion_destino = get_destino_connection()

# ==== TABLA PUENTE ====

with conexion_destino.cursor() as cur:
    cur.execute("""
        CREATE TABLE IF NOT EXISTS usuarios_migracion (
            old_id INT PRIMARY KEY,
            new_id UUID UNIQUE
        );
    """)
conexion_destino.commit()

# ==== HELPERS ====

def limpiar_valor(valor):
    if pd.isna(valor):
        return None


def formatear_fecha_lima(fecha_origen):
    """Convierte valores a datetime con zona horaria Lima para TIMESTAMPTZ."""
    if pd.isna(fecha_origen) or fecha_origen is None:
        return None

    # Si es string
    if isinstance(fecha_origen, str):
        try:
            fecha_origen = parser.parse(fecha_origen)
        except Exception:
            return None

    # Si es pandas.Timestamp
    if hasattr(fecha_origen, "to_pydatetime"):
        fecha_origen = fecha_origen.to_pydatetime()

    # Si es solo fecha (sin hora)
    if isinstance(fecha_origen, date) and not isinstance(fecha_origen, datetime):
        fecha_origen = datetime.combine(fecha_origen, datetime.min.time())

    if fecha_origen.tzinfo is None:
        fecha_origen = fecha_origen.replace(tzinfo=ZoneInfo("UTC"))
    return fecha_origen.astimezone(ZoneInfo("America/Lima"))



def id_to_uuid(tabla: str, id_val: int) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{tabla}-{id_val}"))

def normalizar_dni(dni):
    if pd.isna(dni) or dni is None:
        return None
    dni_str = str(dni).strip()
    if len(dni_str) > 8:
        dni_str = dni_str[-8:]
    elif len(dni_str) < 8:
        dni_str = dni_str.zfill(8)
    return dni_str

def hashear_password(password: str) -> str:
    if password is None or pd.isna(password):
        return None
    password_bytes = str(password).encode("utf-8")
    hashed = bcrypt.hashpw(password_bytes, bcrypt.gensalt(rounds=12))
    return hashed.decode("utf-8")

# ==== FUNCIÓN DE MIGRACIÓN POR BLOQUES ====
def procesar_bloque(df_chunk):
    registros_usuarios = []
    registros_migracion = []
    registros_perfiles = []

    for _, fila in df_chunk.iterrows():
        try:
            uuid_usuario = id_to_uuid("usuario", fila["id"])

            dni_final = fila["dni"]
            if dni_final is None:
                dni_final = normalizar_dni(fila["clave"])

            registros_usuarios.append((
                uuid_usuario,
                limpiar_valor(fila["usuario"]),
                hashear_password(fila["clave"]),
                limpiar_valor(fila["nombres"]),
                limpiar_valor(fila["apellidos"]),
                limpiar_valor(dni_final),
                formatear_fecha_lima(fila["fecha_nacimiento"]),
                limpiar_valor(fila["num_celular"]),
                limpiar_valor(fila["correo"]),
                "Peru",
                limpiar_valor(fila["ubigeo"]),
                limpiar_valor(fila["genero"]),
                limpiar_valor(fila["direccion"]),
                formatear_fecha_lima(fila["fecha_ingreso"]),
                formatear_fecha_lima(fila["fecha_caducidad"]),
                int(fila["rol"]) if not pd.isna(fila["rol"]) else None
            ))

            registros_migracion.append((int(fila["id"]), uuid_usuario))
            registros_perfiles.append((uuid_usuario,))

        except Exception as e:
            print(f"❌ Error preparando fila {fila['id']}: {e}")

    try:
        with conexion_destino.cursor() as cur:
            execute_values(cur, """
                INSERT INTO usuarios (
                    id, usuario, clave, nombres, apellidos, dni, fecha_nacimiento, num_celular,
                    correo, pais, ubigeo, genero, direccion, fecha_ingreso, fecha_caducidad, rol
                )
                VALUES %s
                ON CONFLICT (id) DO NOTHING;
            """, registros_usuarios)

            execute_values(cur, """
                INSERT INTO usuarios_migracion (old_id, new_id)
                VALUES %s
                ON CONFLICT (old_id) DO NOTHING;
            """, registros_migracion)

            execute_values(cur, """
                INSERT INTO usuario_perfil (usuario_id)
                VALUES %s
                ON CONFLICT DO NOTHING;
            """, registros_perfiles)

        conexion_destino.commit()
        return len(registros_usuarios), 0

    except Exception as e:
        conexion_destino.rollback()
        print(f"❌ Error bloque: {e}")
        return 0, len(registros_usuarios)

# ==== MIGRACIÓN PRINCIPAL ====
try:
    print("📤 Extrayendo datos desde Usuario + Entidad...")
    df = pd.read_sql_query("""
        SELECT 
            u."IdUsuario" AS id,
            u."Usuario" AS usuario,
            u."Clave" AS clave,
            e."Nombres" AS nombres,
            e."Apellidos" AS apellidos,
            e."NroDocumento" AS dni,
            e."FcNacimiento" AS fecha_nacimiento,
            e."Telefono" AS num_celular,
            e."Correo" AS correo,
            e."Pais_id" AS pais,
            e."Ubigeo" AS ubigeo,
            e."Genero" AS genero,
            e."Direccion" AS direccion,
            u."FcIngreso" AS fecha_ingreso,
            u."FcBaja" AS fecha_caducidad,
            u."Premium" AS rol
        FROM "Usuario" u
        JOIN "Entidad" e ON u."Entidad_id" = e."IdEntidad"
    """, conexion_origen)

    df["dni"] = df["dni"].apply(normalizar_dni)
    total_registros = len(df)
    print(f"📄 Total registros a insertar: {total_registros}")

    # Configuración de bloques
    bloque = 5000
    chunks = [df.iloc[i:i+bloque] for i in range(0, total_registros, bloque)]

    insertados, errores = 0, 0

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(procesar_bloque, chunk) for chunk in chunks]
        for future in as_completed(futures):
            ok, fail = future.result()
            insertados += ok
            errores += fail
            print(f"   ➤ Bloque procesado: {ok} insertados, {fail} errores")

    print(f"\n✅ Migración finalizada. Insertados: {insertados} | Fallidos: {errores}")

except Exception as e:
    print("❌ Error global:", e)

finally:
    conexion_origen.close()
    conexion_destino.close()

