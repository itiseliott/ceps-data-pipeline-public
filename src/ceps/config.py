"""
config.py — Configuration partagee (connexion PostgreSQL) pour le projet CEPS
================================================================================
Charge le fichier .env et expose les parametres de connexion a la base
PostgreSQL, utilises par init_db.py, injectionBDD.py et backup_db.py.
"""

import os
from psycopg.conninfo import make_conninfo
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# Chargement du .env explicite (PAS find_dotenv) pour couvrir les deux emplacements
# sans qu'un scripts/ceps/.env VIDE — créé par Docker comme point de montage quand on
# monte le .env racine sur /workspace/.env — ne masque la config racine :
#   1) BASE_DIR/.env  : cas Docker (le vrai .env y est monté) ;
#   2) racine du dépôt : cas exécution locale.
# override=False (défaut) => la 1re valeur définie gagne, et un fichier vide ne définit rien.
load_dotenv(os.path.join(BASE_DIR, '.env'))
load_dotenv(os.path.join(BASE_DIR, os.pardir, os.pardir, '.env'))

SERVER = os.getenv('DB_SERVER', 'localhost')
PORT = os.getenv('DB_PORT', '5432')
DATABASE = os.getenv('DB_NAME', 'postgres')
USER = os.getenv('DB_USER', 'postgres')
PASSWORD = os.getenv('DB_PASSWORD', 'postgres')


def conninfo(dbname=None):
    """Construit la chaine de connexion psycopg vers la base donnee (DATABASE par defaut)."""
    return make_conninfo(host=SERVER, port=PORT, dbname=dbname or DATABASE, user=USER, password=PASSWORD)
