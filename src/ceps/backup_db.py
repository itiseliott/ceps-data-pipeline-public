"""
backup_db.py — Sauvegarde de l'état actuel de la base de données CEPS
================================================================================
Ce script effectue une sauvegarde complète (pg_dump) de la base PostgreSQL
configurée dans le fichier .env, l'enregistre localement dans le dossier
backups/ avec un nom horodaté, puis — si un conteneur Azure est configuré —
la dépose dans Azure Blob Storage (persistance hors-site).

Le dépôt Azure est indispensable en orchestration Kestra : le flow backup
exécute ce script dans un conteneur éphémère, donc le fichier local écrit
disparaît avec le conteneur. Sans AZURE_BACKUP_CONTAINER, la sauvegarde n'est
donc PAS persistée dans ce contexte (un avertissement est émis).

Usage :
    python backup_db.py [--plain]

    --plain : génère un fichier .sql en texte clair (lisible, restaurable avec
              psql) au lieu du format binaire compressé par défaut (.dump,
              restaurable avec pg_restore).

Variables d'environnement (en plus de DB_* lues par config.py) :
    AZURE_STORAGE_CONNECTION_STRING : chaîne de connexion Azure Storage.
    AZURE_BACKUP_CONTAINER          : conteneur Blob où déposer le dump
                                      (vide = pas d'envoi, dump local seulement).
    AZURE_BACKUP_PREFIX             : préfixe optionnel dans le conteneur
                                      (ex. "ceps/" ; vide = racine).
"""

import os
import sys
import shutil
import subprocess
from datetime import datetime
from azure.storage.blob import BlobServiceClient
from config import BASE_DIR, SERVER, PORT, DATABASE, USER, PASSWORD

BACKUP_DIR = os.path.join(BASE_DIR, "backups")

AZURE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
AZURE_BACKUP_CONTAINER  = os.getenv("AZURE_BACKUP_CONTAINER", "").strip()
AZURE_BACKUP_PREFIX     = os.getenv("AZURE_BACKUP_PREFIX", "").split("#", 1)[0].strip()


def trouver_pg_dump():
    """Localise l'exécutable pg_dump (PATH, puis installations PostgreSQL standard)."""
    chemin = shutil.which("pg_dump")
    if chemin:
        return chemin

    base = r"C:\Program Files\PostgreSQL"
    if os.path.isdir(base):
        for version in sorted(os.listdir(base), reverse=True):
            candidat = os.path.join(base, version, "bin", "pg_dump.exe")
            if os.path.isfile(candidat):
                return candidat

    sys.exit("Erreur : pg_dump introuvable. Vérifiez votre installation PostgreSQL.")


def deposer_sur_azure(chemin_fichier):
    """Dépose le fichier de sauvegarde dans Azure Blob Storage.

    Si AZURE_BACKUP_CONTAINER n'est pas défini, ne fait rien (le dump reste
    local uniquement) et émet un avertissement — en contexte Kestra, cela
    signifie que la sauvegarde n'est PAS persistée.
    """
    if not AZURE_BACKUP_CONTAINER:
        print(
            "AVERTISSEMENT : AZURE_BACKUP_CONTAINER non défini — sauvegarde conservée "
            "en local uniquement (non persistée si exécutée dans un conteneur éphémère)."
        )
        return None

    if not AZURE_CONNECTION_STRING:
        sys.exit("Erreur : AZURE_STORAGE_CONNECTION_STRING requis pour déposer la sauvegarde sur Azure.")

    nom_fichier = os.path.basename(chemin_fichier)
    nom_blob = f"{AZURE_BACKUP_PREFIX}{nom_fichier}" if AZURE_BACKUP_PREFIX else nom_fichier

    service = BlobServiceClient.from_connection_string(AZURE_CONNECTION_STRING)
    container = service.get_container_client(AZURE_BACKUP_CONTAINER)
    with open(chemin_fichier, "rb") as f:
        container.get_blob_client(nom_blob).upload_blob(f, overwrite=True)

    print(f"Sauvegarde déposée dans Azure : conteneur '{AZURE_BACKUP_CONTAINER}', blob '{nom_blob}'")
    return nom_blob


def sauvegarder(plain=False):
    os.makedirs(BACKUP_DIR, exist_ok=True)

    horodatage = datetime.now().strftime("%Y%m%d_%H%M%S")
    extension = "sql" if plain else "dump"
    fichier_sortie = os.path.join(BACKUP_DIR, f"{DATABASE}_{horodatage}.{extension}")

    pg_dump = trouver_pg_dump()

    commande = [
        pg_dump,
        "--host", SERVER,
        "--port", PORT,
        "--username", USER,
        "--dbname", DATABASE,
        "--file", fichier_sortie,
    ]

    if plain:
        commande += ["--format", "plain"]
    else:
        commande += ["--format", "custom"]

    environnement = os.environ.copy()
    environnement["PGPASSWORD"] = PASSWORD

    print(f"Sauvegarde de la base '{DATABASE}' en cours...")
    resultat = subprocess.run(commande, env=environnement)

    if resultat.returncode != 0:
        sys.exit("Échec de la sauvegarde (voir les messages de pg_dump ci-dessus).")

    print(f"Sauvegarde locale terminée : {fichier_sortie}")
    deposer_sur_azure(fichier_sortie)


def main():
    plain = "--plain" in sys.argv
    sauvegarder(plain=plain)


if __name__ == "__main__":
    main()
