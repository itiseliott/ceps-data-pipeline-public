"""
init_db.py — Initialisation de la structure de la base de données CEPS
================================================================================
Ce script crée (si nécessaire) la base de données PostgreSQL configurée dans le
fichier .env, puis y applique la structure définie dans schema_ceps_clean.sql
(schémas, tables, partitions, vues, fonctions, procédures, index, contraintes).

Usage (via Docker — image task runner « ceps-pipeline:latest », même contexte
que le flow Kestra ceps/init_db). À lancer depuis la racine du dépôt :

    PowerShell :
        docker run --rm --network livrable_default `
          -v "${PWD}/src/ceps:/workspace" `
          -v "${PWD}/sql/schema_ceps_clean.sql:/workspace/schema_ceps_clean.sql:ro" `
          -w /workspace `
          -e DB_SERVER=postgres-ceps -e DB_PORT=5432 -e DB_NAME=<base> `
          -e DB_USER=<user> -e DB_PASSWORD=<mot_de_passe> `
          ceps-pipeline:latest python init_db.py [--force]

    Bash (une ligne) :
        docker run --rm --network livrable_default -v "${PWD}/src/ceps:/workspace" -v "${PWD}/sql/schema_ceps_clean.sql:/workspace/schema_ceps_clean.sql:ro" -w /workspace -e DB_SERVER=postgres-ceps -e DB_PORT=5432 -e DB_NAME=<base> -e DB_USER=<user> -e DB_PASSWORD=<mot_de_passe> ceps-pipeline:latest python init_db.py [--force]

Le schéma (sql/schema_ceps_clean.sql) est monté À CÔTÉ du script dans /workspace,
car init_db.py le lit depuis son propre dossier (cf. SCHEMA_FILE).

    --force : si le schéma 'ceps' existe déjà dans la base cible, le supprime
              (DROP SCHEMA ceps CASCADE) avant de réappliquer la structure.
"""

import os
import sys
import psycopg
from config import BASE_DIR, DATABASE, conninfo

SCHEMA_FILE = os.path.join(BASE_DIR, "schema_ceps_clean.sql")


def create_database_if_missing():
    """Crée la base DATABASE si elle n'existe pas encore (via la base 'template1')."""
    with psycopg.connect(conninfo("template1"), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,))
            if cur.fetchone() is None:
                print(f"Création de la base '{DATABASE}'...")
                cur.execute(f'CREATE DATABASE "{DATABASE}"')
            else:
                print(f"La base '{DATABASE}' existe déjà.")


def apply_schema(force=False):
    """Applique le contenu de schema_ceps_clean.sql sur la base DATABASE."""
    with open(SCHEMA_FILE, "r", encoding="utf-8") as f:
        sql_script = f.read()

    # pg_dump 18+ insère des méta-commandes psql \restrict / \unrestrict en tête et
    # pied du dump (garde contre l'injection via psql). psycopg n'est pas psql et ne
    # sait pas les interpréter : on retire ces lignes avant d'appliquer le script.
    sql_script = "\n".join(
        ligne for ligne in sql_script.splitlines()
        if not (ligne.startswith("\\restrict") or ligne.startswith("\\unrestrict"))
    )

    with psycopg.connect(conninfo(DATABASE)) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = 'ceps'")
            schema_exists = cur.fetchone() is not None

            if schema_exists and not force:
                print("Le schéma 'ceps' existe déjà dans cette base : structure non réappliquée.")
                print("Relancez avec --force pour supprimer puis recréer le schéma 'ceps'.")
                return

            if schema_exists and force:
                print("Suppression du schéma 'ceps' existant (--force)...")
                cur.execute("DROP SCHEMA ceps CASCADE")

            print(f"Application de la structure depuis {os.path.basename(SCHEMA_FILE)}...")
            cur.execute(sql_script)
        conn.commit()
    print("Structure de la base de données créée avec succès.")


def main():
    force = "--force" in sys.argv
    create_database_if_missing()
    apply_schema(force=force)


if __name__ == "__main__":
    main()
