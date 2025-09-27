import psycopg2
import os

# Configuración centralizada de conexiones
DB_ORIGEN = {
    'host': os.getenv('DB_ORIGEN_HOST', 'direccion del host'),
    'port': os.getenv('DB_ORIGEN_PORT', puerto),
    'user': os.getenv('DB_ORIGEN_USER', 'usuario'),
    'password': os.getenv('DB_ORIGEN_PASSWORD', 'contraseña'),
    'sslmode': os.getenv('DB_ORIGEN_SSLMODE', 'require')
}

 DB_DESTINO = {
     'host': os.getenv('DB_DESTINO_HOST', 'direccion del host'),
    'database': os.getenv('DB_DESTINO_NAME', 'nombre de la base de datos'),
    'user': os.getenv('DB_DESTINO_USER', 'usuario'),
    'password': os.getenv('DB_DESTINO_PASSWORD', 'contraseña'),
    'sslmode': os.getenv('DB_DESTINO_SSLMODE', 'require')
}

def get_origen_connection():
    return psycopg2.connect(**DB_ORIGEN)

def get_destino_connection():
    return psycopg2.connect(**DB_DESTINO)
