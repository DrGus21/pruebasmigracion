import psycopg2
import pandas as pd
import uuid
import bcrypt
from zoneinfo import ZoneInfo
from dateutil import parser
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
    return valor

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
# ==== MIGRACIÓN ====
try:
    cursor_destino = conexion_destino.cursor()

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
            e."FcIngreso" AS fecha_ingreso,
            e."FcBaja" AS fecha_caducidad,
            u."Premium" AS rol
        FROM "Usuario" u
        JOIN "Entidad" e ON u."Entidad_id" = e."IdEntidad"
    """, conexion_origen)

    # Normalizar DNI en dataframe
    df["dni"] = df["dni"].apply(normalizar_dni)

    print(f"📄 Total registros a insertar: {len(df)}")

    insertados, errores = 0, 0
    for index, fila in df.iterrows():
        try:
            uuid_usuario = id_to_uuid("usuario", fila["id"])

            # Si no hay dni, intentar con clave
            if fila["dni"] is None:
                fila["dni"] = normalizar_dni(fila["clave"])

            datos_usuario = (
                uuid_usuario,
                limpiar_valor(fila["usuario"]),
                hashear_password(fila["clave"]),  
                limpiar_valor(fila["nombres"]),
                limpiar_valor(fila["apellidos"]),
                limpiar_valor(fila["dni"]),
                (fila["fecha_nacimiento"]),
                limpiar_valor(fila["num_celular"]),
                limpiar_valor(fila["correo"]),
                limpiar_valor(fila["pais"]),
                limpiar_valor(fila["ubigeo"]),
                limpiar_valor(fila["genero"]),
                limpiar_valor(fila["direccion"]),
                formatear_fecha_lima(fila["fecha_ingreso"]),
                formatear_fecha_lima(fila["fecha_caducidad"]),
                int(fila["rol"]) if not pd.isna(fila["rol"]) else None
            )

            # === Insertar en usuarios ===
            cursor_destino.execute("""
                INSERT INTO usuarios (
                    id, usuario, clave, nombres, apellidos, dni, fecha_nacimiento, num_celular, 
                    correo, pais, ubigeo, genero, direccion, fecha_ingreso, fecha_caducidad, rol
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO NOTHING;
            """, datos_usuario)
#aca ojo cambie en la tabla de la bd para el uuid pk que se autogenere puesto que me daba error y no estaba activado
#ALTER TABLE usuario_perfil 
#ALTER COLUMN id SET DEFAULT uuid_generate_v4(); por si se borra o algo :u
            cursor_destino.execute("""
                INSERT INTO usuarios_migracion (old_id, new_id)
                VALUES (%s, %s)
                ON CONFLICT (old_id) DO NOTHING;
            """, (int(fila["id"]), uuid_usuario))

            cursor_destino.execute("""
                INSERT INTO usuario_perfil (usuario_id)                             
                VALUES (%s)
                ON CONFLICT DO NOTHING;
            """, (uuid_usuario,))  

            conexion_destino.commit()
            insertados += 1
            print(f"✔️ Insertado: old_id={fila['id']} → new_id={uuid_usuario}, usuario={fila['usuario']}")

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
