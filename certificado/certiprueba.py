import uuid
import pandas as pd
from datetime import datetime, timezone
from psycopg2.extras import execute_values
import psycopg2
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

conexion_origen_conn = get_origen_connection()

conexion_destino_conn = get_destino_connection()


def migrar_certificado(batch_size: int = 5000):
    conexion_origen = conexion_origen_conn
    conexion_destino = conexion_destino_conn
    cursor_destino = conexion_destino.cursor()

    try:
        now = datetime.now(timezone.utc)

        version_curso_data = pd.read_sql("""
            SELECT c.id AS curso_id, mc.modalidad_id, vc.id AS version_curso_id, vc.nombre 
            FROM curso c 
            INNER JOIN modalidad_curso mc ON mc.curso_id = c.id
            INNER JOIN version_curso vc ON vc.modalidad_curso_id = mc.id
        """, conexion_destino)

        productos = pd.read_sql("""
            SELECT "IdProducto" AS producto_id, "Curso_id" AS curso_id, "TipoModalidad_id" AS tipo_modalidad_id 
            FROM "Producto"
        """, conexion_origen)

        # 🔹 SalaUsuarios (ORIGEN)
        sala_usuarios = pd.read_sql("""
            SELECT su."Usuario_id", su."Sala_id", s."Producto_id", s."Sala"
            FROM "SalaUsuario" su
            INNER JOIN "Sala" s ON s."IdSala" = su."Sala_id"
        """, conexion_origen)

        # 🔹 Usuarios migrados
        map_ids_usuarios = pd.read_sql("""SELECT old_id, new_id FROM usuarios_migracion""", conexion_destino)
        map_ids_usuarios_dict = pd.Series(map_ids_usuarios.new_id.values, index=map_ids_usuarios.old_id).to_dict()

        map_plantilla = {
            1: (1, 1),
            6: (1, 10),   #esta vaina antes era 10 y eso daba error xd
            11: (1, 11),
            13: (1, 1),
            14: (1, 12),
            2: (2, 13),
            5: (5, 2),
            12: (5, 14),
        }

        insertados, errores, omitidos_usuario = 0, 0, 0

        for chunk in pd.read_sql("""
            SELECT c."CodigoCertificado", c."Usuario_id", c."Producto_id",
                   c.plantillacertificado_id, c.link_url
            FROM "Certificado" c 
            WHERE c.link_url IS NOT NULL AND c.plantillacertificado_id IS NOT NULL
        """, conexion_origen, chunksize=batch_size):

            try:
                chunk["createdAt"] = now
                chunk["updatedAt"] = now

                # Mapear acreditacion/plantilla
                mapped = chunk["plantillacertificado_id"].map(map_plantilla)
                chunk[["acreditacion_id", "plantilla_certificado_id"]] = pd.DataFrame(
                    mapped.tolist(), index=chunk.index
                )
                chunk.fillna({"acreditacion_id": 1, "plantilla_certificado_id": 1}, inplace=True)

                # Merge con productos
                chunk = chunk.merge(productos, left_on="Producto_id", right_on="producto_id", how="left")

                modalidad_vivo = chunk[chunk["tipo_modalidad_id"] == 1].copy()
                if not modalidad_vivo.empty:
                    modalidad_vivo = modalidad_vivo.merge(
                        sala_usuarios,
                        on=["Usuario_id", "Producto_id"],
                        how="left"
                    ).merge(
                        version_curso_data,
                        left_on=["curso_id", "tipo_modalidad_id", "Sala"],
                        right_on=["curso_id", "modalidad_id", "nombre"],
                        how="left"
                    )

                modalidad_asincrona = chunk[chunk["tipo_modalidad_id"] == 2].copy()
                if not modalidad_asincrona.empty:
                    modalidad_asincrona = modalidad_asincrona.merge(
                        version_curso_data.drop_duplicates(subset=["curso_id", "modalidad_id"], keep="first"),
                        left_on=["curso_id", "tipo_modalidad_id"],
                        right_on=["curso_id", "modalidad_id"],
                        how="left"
                    )

                chunk_procesado = pd.concat([modalidad_vivo, modalidad_asincrona], ignore_index=True)

                if chunk_procesado.empty:
                    errores += len(chunk)
                    continue

                chunk_procesado["key_certificado"] = chunk_procesado["link_url"].str.replace(
                    "https://r2.ccdcapacitacion.edu.pe/", "", regex=False
                )
                chunk_procesado["usuario_id"] = chunk_procesado["Usuario_id"].apply(
                    lambda x: map_ids_usuarios_dict.get(int(x), None)
                )
                chunk_procesado["tipo"] = "PDF"
                chunk_procesado["estado"] = "APROBADO"

                chunk_valido = chunk_procesado.dropna(subset=["version_curso_id", "usuario_id"])

                if chunk_valido.empty:
                    omitidos_usuario += len(chunk)
                    continue

                values = list(
                    chunk_valido[[
                        "CodigoCertificado", "usuario_id", "version_curso_id", "tipo",
                        "plantilla_certificado_id", "createdAt", "updatedAt",
                        "key_certificado", "acreditacion_id", "estado"
                    ]].itertuples(index=False, name=None)
                )

                try:
                    execute_values(cursor_destino, """
                        INSERT INTO public.certificado 
                        (codigo, usuario_id, version_curso_id, tipo, plantilla_certificado_id, 
                         "createdAt", "updatedAt", key_certificado, acreditacion_id, estado)
                        VALUES %s
                    """, values)
                    conexion_destino.commit()
                    insertados += len(values)
                    print(f"✔️ Chunk procesado: {len(values)} certificados insertados")

                except Exception as e:
                    conexion_destino.rollback()
                    print(f"⚠️ Error en inserción masiva ({len(values)} filas). Reintentando fila por fila...")
                    for row in values:
                        try:
                            cursor_destino.execute("""
                                INSERT INTO public.certificado 
                                (codigo, usuario_id, version_curso_id, tipo, plantilla_certificado_id, 
                                 "createdAt", "updatedAt", key_certificado, acreditacion_id, estado)
                                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                            """, row)
                            insertados += 1
                        except Exception as e2:
                            errores += 1
                            print("   ❌ Fila fallida:", row, "| Error:", e2)
                    conexion_destino.commit()

            except Exception as e:
                conexion_destino.rollback()
                print(f"❌ Error procesando chunk: {e}")
                errores += len(chunk)

        print(f"\n✅ Migración finalizada")
        print(f"   Insertados: {insertados}")
        print(f"   Fallidos: {errores}")
        print(f"   Omitidos por usuario no migrado: {omitidos_usuario}")

    except Exception as e:
        print(f"❌ Error global: {e}")

    finally:
        conexion_origen.close()
        conexion_destino.close()


if __name__ == "__main__":
    migrar_certificado()
