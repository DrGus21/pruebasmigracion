import psycopg2
import pandas as pd
from datetime import datetime, timezone
import re
from psycopg2.extras import execute_values
import os
import sys

# Asegurar import del paquete al ejecutar desde subdirectorios
ROOT_DIR = os.path.dirname(os.path.dirname(__file__))
if ROOT_DIR not in sys.path:
    sys.path.append(ROOT_DIR)

from cursos.core.db import get_origen_connection, get_destino_connection

conexion_origen = get_origen_connection()

conexion_destino = get_destino_connection()

def extraer_numero(texto):
    """Extrae el primer número de un string (ejemplo: 'Módulo 3' → 3)."""
    if pd.notnull(texto):
        match = re.search(r'\d+', str(texto))
        return int(match.group()) if match else None
    return None


def migrar_modulo(batch_size: int = 500):
    cursor_destino = conexion_destino.cursor()
    now = datetime.now(timezone.utc)

    try:
        cursor_destino.execute("""
        TRUNCATE TABLE modulo_migracion RESTART IDENTITY CASCADE;
        """)
        conexion_destino.commit()

        print("📥 Extrayendo ProductoTemario + Producto (origen)...")
        df_temarios = pd.read_sql_query("""
            SELECT pt."IdProductoTemario",
                   pt."ProductoTemario",
                   pt."Numeracion",
                   pt."Curso_id",
                   p."IdProducto"
            FROM "ProductoTemario" pt
            JOIN "Producto" p ON p."Curso_id" = pt."Curso_id"
        """, conexion_origen)

        print("📥 Extrayendo modalidad_curso (destino)...")
        df_modalidad_curso = pd.read_sql_query("""
            SELECT id AS modalidad_curso_id, curso_id
            FROM modalidad_curso
        """, conexion_destino)

        print("📥 Extrayendo version_curso (destino)...")
        df_version_curso = pd.read_sql_query("""
            SELECT id AS version_curso_id,
                   modalidad_curso_id
            FROM version_curso
        """, conexion_destino)

        df_merge = df_temarios.merge(
            df_modalidad_curso, left_on="IdProducto", right_on="modalidad_curso_id", how="inner"
        )
        df_final = df_merge.merge(
            df_version_curso, on="modalidad_curso_id", how="inner"
        )

        print("Total ProductoTemario (origen):", len(df_temarios))
        print("Después de merge con modalidad_curso:", len(df_merge))
        print("Después de merge con version_curso:", len(df_final))

        df_final.rename(columns={
            "IdProductoTemario": "old_id",
            "ProductoTemario": "nombre",
            "Numeracion": "titulo"
        }, inplace=True)

        df_final["orden"] = df_final["titulo"].apply(extraer_numero)
        df_final["titulo"] = df_final["titulo"].apply(lambda t: f"Módulo {t}" if pd.notnull(t) else None)
        df_final["createdAt"] = now
        df_final["updatedAt"] = now

        print(f"📝 Total de módulos listos para migrar: {len(df_final)}")

        insertados, errores = 0, 0

        for i in range(0, len(df_final), batch_size):
            chunk = df_final.iloc[i:i + batch_size]
            try:
                insert_query = """
                    INSERT INTO modulo (nombre, titulo, orden, version_curso_id, "createdAt", "updatedAt")
                    VALUES %s
                    RETURNING id
                """
                values = list(
                    chunk[["nombre", "titulo", "orden", "version_curso_id", "createdAt", "updatedAt"]]
                    .itertuples(index=False, name=None)
                )
                new_ids = execute_values(cursor_destino, insert_query, values, fetch=True)
                new_ids = [row[0] for row in new_ids]

                migracion_values = list(zip(chunk["old_id"].astype(int), new_ids))
                execute_values(
                    cursor_destino,
                    "INSERT INTO modulo_migracion (old_id, new_id) VALUES %s",
                    migracion_values
                )

                conexion_destino.commit()
                insertados += len(chunk)
                print(f"✔️ Chunk insertado: {len(chunk)} módulos")

            except Exception as err:
                conexion_destino.rollback()
                errores += len(chunk)
                print(f"❌ Error insertando chunk ({len(chunk)} filas): {err}")

        print(f"\n✅ Migración finalizada. Insertados: {insertados} | Errores: {errores}")

    except Exception as e:
        print("❌ Error global:", e)

    finally:
        cursor_destino.close()
        conexion_origen.close()
        conexion_destino.close()


if __name__ == "__main__":
    migrar_modulo()
