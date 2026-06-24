"""
injectionBDD.py — Pipeline ELT CEPS (Comité Économique des Produits de Santé)
================================================================================
Ce script constitue le pipeline complet de synchronisation des données CEPS dans
une base PostgreSQL. Il suit l'architecture ELT en trois phases :

  1. EXTRACTION  — Lecture en streaming des fichiers XML CEPS déposés dans le
                   dossier source (évite de charger l'arbre entier en mémoire).
  2. VALIDATION  — Contrôle de chaque enregistrement via des schémas Pydantic ;
                   les données invalides sont redirigées vers une table de rejets
                   (Dead Letter Queue) sans bloquer le traitement du reste.
  3. CHARGEMENT  — Injection en masse dans des tables de staging PostgreSQL via
                   COPY binaire, puis réconciliation via
                   procédures stockées SQL.

Orchestration : Prefect (DAG avec retries automatiques sur chaque tâche).
Supervision   : Prometheus Pushgateway (métriques de durée, statut, compteurs).
Configuration : Variables d'environnement chargées depuis un fichier .env local.
"""

# =============================================================================
# IMPORTS — Bibliothèques utilisées dans le pipeline ELT CEPS
# =============================================================================

import psycopg
from lxml import etree
import os
import csv
import json
import time
import zipfile
import functools
from io import BytesIO
from datetime import datetime, date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional
from pydantic import BaseModel, Field, field_validator, ValidationError
from prometheus_client import CollectorRegistry, Gauge, Counter, push_to_gateway
from prefect import flow, task, get_run_logger
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import ResourceNotFoundError
import paramiko
from config import BASE_DIR, conninfo

# =============================================================================
# AXE 1 — CONFIGURATION
# =============================================================================
DOSSIER_SOURCE = os.path.normpath(os.getenv('DB_SOURCE_DIR', BASE_DIR))

PUSHGATEWAY_URL = os.getenv('PUSHGATEWAY_URL', None)
JOB_NAME = 'ceps_integration_batch'


AZURE_CONNECTION_STRING = os.getenv('AZURE_STORAGE_CONNECTION_STRING', '').strip()
AZURE_CONTAINER      = os.getenv('AZURE_CONTAINER_NAME', 'fichiers_ceps').strip()
AZURE_SOURCE_PREFIX  = os.getenv('AZURE_SOURCE_PREFIX', '').split('#', 1)[0].strip()

# Source SFTP : les fichiers CEPS quotidiens sont d'abord récupérés sur le serveur
# source (port SSH) puis déposés dans Azure Blob Storage, avant le traitement Azure
# → PostgreSQL. Si CEPS_FTP_HOST est vide, l'étape de récupération est ignorée
# (le pipeline travaille alors sur les fichiers déjà présents dans Azure).
CEPS_FTP_HOST       = os.getenv('CEPS_FTP_HOST', '').strip()
CEPS_FTP_PORT       = int(os.getenv('CEPS_FTP_PORT', '2222'))
CEPS_FTP_USER       = os.getenv('CEPS_FTP_USER', '').strip()
# Authentification : par clé privée si CEPS_FTP_KEY_PATH est renseigné (au format
# OpenSSH — paramiko ne lit PAS le format PuTTY .ppk), sinon par mot de passe.
CEPS_FTP_KEY_PATH       = os.getenv('CEPS_FTP_KEY_PATH', '').strip()
CEPS_FTP_KEY_PASSPHRASE = os.getenv('CEPS_FTP_KEY_PASSPHRASE', '')
CEPS_FTP_PASSPHRASE     = os.getenv('CEPS_FTP_PASSPHRASE', '')
# Répertoire distant (relatif au home SFTP) et préfixe de nom des fichiers à récupérer.
CEPS_FTP_REMOTE_DIR = os.getenv('CEPS_FTP_REMOTE_DIR', '../fichier-prix-medicament/quotidien/').strip()
CEPS_FTP_PATTERN    = os.getenv('CEPS_FTP_PATTERN', 'CEPS_QUOTIDIEN_').strip()

# Export CEPS (Ceps.csv consolidé) : désactivé si EXPORT_FORMAT est vide. Quand il est
# activé ('csv'), le Ceps.csv est généré, compressé en ZIP, conservé en local
# (EXPORT_LOCAL_DIR) ET déposé dans le conteneur Azure dédié aux exports
# (AZURE_EXPORT_CONTAINER, sous AZURE_EXPORT_PREFIX). Si AZURE_EXPORT_CONTAINER est
# vide, le ZIP reste uniquement en local.
EXPORT_FORMAT    = os.getenv('EXPORT_FORMAT', '').strip().lower()
EXPORT_LOCAL_DIR = os.path.normpath(os.getenv('EXPORT_LOCAL_DIR', os.path.join(BASE_DIR, 'exports')))
AZURE_EXPORT_CONTAINER = os.getenv('AZURE_EXPORT_CONTAINER', '').strip()
AZURE_EXPORT_PREFIX    = os.getenv('AZURE_EXPORT_PREFIX', '').split('#', 1)[0].strip()

# Seed-import (migration depuis l'ancien ETL) : chemin d'un Ceps.csv de RÉFÉRENCE servant
# de socle historique. Quand il est défini, l'export émet ce socle À L'IDENTIQUE (verbatim)
# puis y ajoute UNIQUEMENT les lignes du pipeline dont la clé (codecip13, type, date) est
# ABSENTE du socle (= changements postérieurs à la référence). Cela garantit l'identité
# parfaite avec la référence sur tout l'historique, sans rejouer des années de fichiers.
# Vide = comportement normal (export 100 % calculé par le pipeline).
CEPS_SEED_CSV = os.getenv('CEPS_SEED_CSV', '').strip()

# Export DROM (territoires d'outre-mer) : si défini à 'csv', en plus du Ceps.csv métropole,
# génère un fichier par territoire (Ceps_<code>.csv) en appliquant le coefficient de
# majoration et la règle de date DROM (cf. ceps.drom_reglementation). Dérivé du Ceps.csv
# métropole → même historique. Vide = pas d'export DROM.
EXPORT_DROM = os.getenv('EXPORT_DROM', '').strip().lower()

# =============================================================================
# AXE 2 — SUPERVISION & TÉLÉMÉTRIE (Prometheus)
# =============================================================================
registry = CollectorRegistry()
metrics_duration = Gauge('ceps_job_duration_seconds', 'Durée totale du job', registry=registry)
metrics_status  = Gauge('ceps_job_status', 'Statut (1=Succès, 0=Échec)', registry=registry)
metrics_files   = Counter('ceps_files_processed_total', 'Fichiers XML traités', registry=registry)
metrics_ftp_uploads = Counter('ceps_ftp_files_uploaded_total', 'Fichiers récupérés du SFTP et déposés dans Azure', registry=registry)
metrics_records = Counter('ceps_records_prepared_total', 'Records préparés', ['type'], registry=registry)
metrics_rejects = Counter('ceps_records_rejected_total', 'Records rejetés', ['code_erreur'], registry=registry)

# =============================================================================
# AXE 3 — VALIDATION DES DONNÉES (Schémas Pydantic)
# =============================================================================

class ProduitSchema(BaseModel):
    codecip13: str = Field(min_length=7, max_length=13)
    conditionnement: bool
    specifique: bool
    statut_exception: bool
    ref_jo: Optional[str] = None

class TarifSchema(BaseModel):
    cip: str = Field(min_length=7, max_length=13)
    filename: str
    ppf: Optional[float] = Field(default=None, ge=0)
    ppttc: Optional[float] = Field(default=None, ge=0)
    date_deb: Optional[str] = None
    date_effet_ppttc: Optional[str] = None
    date_opposabilite_ppttc: Optional[str] = None
    date_effet_taux: Optional[str] = None
    date_effet_tfr: Optional[str] = None
    date_opposabilite_tfr: Optional[str] = None
    date_effet_tarif_ajuste: Optional[str] = None
    taux: Optional[float] = Field(default=None, ge=0, le=100)
    tfr: Optional[float] = Field(default=None, ge=0)
    tarif_ajuste: Optional[float] = Field(default=None, ge=0)
    honoraire: Optional[float] = Field(default=None, ge=0)
    motif: Optional[str] = None
    ref_jo: Optional[str] = None
    # Attributs « point-in-time » figés sur la ligne de tarif (et non repris de l'état
    # courant du produit) : conditionnement trimestriel et médicament spécifique tels
    # qu'ils étaient au moment de la décision / de l'état en_vigueur qui a créé la ligne.
    conditionnement: Optional[bool] = None
    specifique: Optional[bool] = None

    @field_validator('ppf', 'ppttc', 'taux', 'tfr', 'tarif_ajuste', 'honoraire', mode='before')
    @classmethod
    def parse_empty(cls, v):
        return None if v == "" or v is None else v

# =============================================================================
# AXE 4 — FONCTIONS UTILITAIRES
# =============================================================================

def texte_vers_bool(valeur):
    if not valeur: return False
    return str(valeur).strip().lower() in ['1', '01', 'oui', 'true', 'vrai', 'y', 'yes']

def _tag_local_min(tag):
    return tag.rsplit('}', 1)[-1].lower() if isinstance(tag, str) else ""

def extraire_valeurs(noeud_parent, noms_cibles):
    cibles = {n.lower() for n in noms_cibles}
    valeurs = {}
    for elem in noeud_parent.iter():
        tag = _tag_local_min(elem.tag)
        if tag in cibles and tag not in valeurs:
            valeurs[tag] = elem.text
            if len(valeurs) == len(cibles): break
    return valeurs

def _lister_colonnes_table(cur, schema: str, table: str) -> set[str]:
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        """,
        (schema, table),
    )
    return {row[0] for row in cur.fetchall()}


def _construire_ligne_tarif(tarif: dict, idintegration: int) -> dict:
    # ppttc est conservé brut : l'honoraire de dispensation n'est plus fusionné dans
    # le prix (il est stocké à part), afin que l'export reproduise fidèlement le format
    # source (PrixTtc = ppttc, honoraire en colonne dédiée).
    return {
        'codecip13': tarif['cip'],
        'idintegration': idintegration,
        'pfht': tarif['ppf'],
        'ppf': tarif['ppf'],
        'ppttc': tarif['ppttc'],
        'date_effet_pfht': tarif['date_deb'],
        'date_effet_ppttc': tarif.get('date_effet_ppttc'),
        # Règle ETL source : DateOpposabilite = dateOpposabilite si présente, sinon repli
        # sur dateEffet (ppttc et TFR). On l'applique ici, à l'ingestion, exactement comme
        # le job C# d'origine la calcule avant de stocker la ligne brute.
        'date_opposabilite_ppttc': tarif.get('date_opposabilite_ppttc') or tarif.get('date_effet_ppttc'),
        'date_effet_taux': tarif.get('date_effet_taux'),
        'date_effet_tfr': tarif.get('date_effet_tfr'),
        'date_opposabilite_tfr': tarif.get('date_opposabilite_tfr') or tarif.get('date_effet_tfr'),
        'date_effet_tarif_ajuste': tarif.get('date_effet_tarif_ajuste'),
        'tauxpriseencharge': tarif['taux'],
        'tfr': tarif['tfr'],
        'tarifajuste': tarif['tarif_ajuste'],
        'honoraire': tarif.get('honoraire'),
        'motif': tarif.get('motif'),
        'ref_jo': tarif.get('ref_jo'),
        'conditionnement': tarif.get('conditionnement'),
        'specifique': tarif.get('specifique'),
    }


# Export au format CEPS (fichier Ceps.csv) : représentation « longue » historisée,
# une ligne par (CIP13, type de prix, date d'opposabilité). 11 colonnes séparées par
# ';', émises sans en-tête, en UTF-8 sans BOM, avec des fins de ligne CRLF.
# Colonnes (positions et sémantique identiques au fichier source) :
#   1  codecip13
#   2  type            : PrixTtc | BaseRemboursement | TarifAjuste
#   3  date opposabilité (PrixTtc -> ppttc ; BaseRemb. -> tfr si TFR sinon ppttc ;
#                         TarifAjuste -> dateEffet du tarif ajusté)
#   4  valeur(4 déc.)  : ppttc | tfr|ppttc | tarifajuste
#   5  honoraire(4 déc.)
#   6  conditionnement trimestriel : Non->1, Oui->2  (vide pour TarifAjuste)
#   7  taux remboursement(4 déc.)
#   8  motif (natureDecision)       (vide pour TarifAjuste)
#   9  ref_jo (NORAvis)             (vide pour TarifAjuste)
#   10 IsTFR : 1 si la valeur de la ligne est un TFR, sinon 0
#   11 medicamentSpecifique : 00 / 01   (vide pour TarifAjuste)
#
# Convention de nommage des exports (horodatés, pour identifier le fichier) :
#   - Métropole : export_ceps_AAAA-MM-JJ.csv
#   - DROM       : export_ceps_<code>_AAAA-MM-JJ.csv  (code = 971, 972, 973, 974, 976)
EXPORT_CEPS_PREFIXE = 'export_ceps'


def _horodatage_export() -> str:
    """Horodatage AAAA-MM-JJ utilisé dans les noms de fichiers d'export."""
    return datetime.now().strftime('%Y-%m-%d')


def _nom_csv_metropole(stamp: str) -> str:
    return f"{EXPORT_CEPS_PREFIXE}_{stamp}.csv"


def _nom_csv_drom(code: str, stamp: str) -> str:
    return f"{EXPORT_CEPS_PREFIXE}_{code}_{stamp}.csv"

# Trois séries de prix produites à partir de ceps.tarif. L'ordre (ord) reproduit
# l'ordre type-majeur du fichier source : tous les PrixTtc, puis BaseRemboursement,
# puis TarifAjuste. Les attributs produit (conditionnement, specifique) viennent de
# ceps.produit. Pour TarifAjuste, la source ne porte ni conditionnement, ni motif,
# ni ref_jo, ni specifique : ces champs sont émis NULL.
def _requete_export_ceps(par_fichier: bool = False, depuis_staging: bool = False) -> str:
    # par_fichier=True : restreint aux tarifs d'une intégration donnée (param %(idint)s).
    # depuis_staging=True : lit le contenu COMPLET du fichier dans les tables de staging
    #   (avant réconciliation) plutôt que l'état réconcilié de ceps.tarif. Permet
    #   d'exporter toutes les présentations du fichier, pas seulement le delta modifié.
    filtre = "AND t.idintegration = %(idint)s" if par_fichier else ""
    tbl_t = "ceps.stg_tarif" if depuis_staging else "ceps.tarif"
    # conditionnement / specifique sont désormais figés sur la ligne de tarif
    # (point-in-time), donc lus depuis t et non plus joints depuis le produit courant.
    return f"""
    SELECT codecip13, type_prix, date_effet, valeur, honoraire,
           conditionnement, taux, motif, ref_jo, istfr, specifique
    FROM (
        SELECT t.codecip13,
               'PrixTtc'                 AS type_prix,
               t.date_opposabilite_ppttc AS date_effet,
               t.ppttc                   AS valeur,
               t.honoraire               AS honoraire,
               t.conditionnement         AS conditionnement,
               t.tauxpriseencharge       AS taux,
               t.motif                   AS motif,
               t.ref_jo                  AS ref_jo,
               0                         AS istfr,
               t.specifique              AS specifique,
               1                         AS ord
        FROM {tbl_t} t
        WHERE t.ppttc IS NOT NULL {filtre}
        UNION ALL
        SELECT t.codecip13,
               'BaseRemboursement',
               COALESCE(CASE WHEN t.tfr IS NOT NULL THEN t.date_opposabilite_tfr END,
                        t.date_opposabilite_ppttc),
               COALESCE(t.tfr, t.ppttc),
               t.honoraire,
               t.conditionnement,
               t.tauxpriseencharge,
               t.motif,
               t.ref_jo,
               CASE WHEN t.tfr IS NOT NULL THEN 1 ELSE 0 END,
               t.specifique,
               2
        FROM {tbl_t} t
        WHERE COALESCE(t.tfr, t.ppttc) IS NOT NULL {filtre}
        UNION ALL
        SELECT t.codecip13,
               'TarifAjuste',
               t.date_effet_tarif_ajuste,
               t.tarifajuste,
               t.honoraire,
               t.conditionnement,  -- conditionnement figé sur la ligne (comme le fichier source)
               t.tauxpriseencharge,
               NULL,        -- motif : vide
               NULL,        -- ref_jo : vide
               0,           -- istfr
               NULL,        -- specifique : vide pour TarifAjuste
               3
        FROM {tbl_t} t
        WHERE t.tarifajuste IS NOT NULL {filtre}
    ) s
    ORDER BY ord, codecip13, date_effet DESC NULLS LAST
"""


# Export global consolidé : état réconcilié complet de la base.
EXPORT_CEPS_REQUETE = _requete_export_ceps(par_fichier=False, depuis_staging=False)


# Export « historique » (livrable par fichier) : snapshot de l'historique de la base
# au format CEPS, croisant plusieurs tables et borné à 37 mois sur la date d'intégration.
#   - ÉTAT COURANT  : ceps.tarif (toutes les dates d'effet, colonnes complètes :
#     honoraire, motif, ref_jo, dates TFR / tarif ajusté), borné via la date
#     d'intégration du fichier (ceps.integrationfichier.dateintegration).
#   - ANCIENNES VALEURS : ceps.tarif_historique, restreint à action_type = 'UPDATE'
#     (= valeurs réellement remplacées, sans doublonner l'état courant), borné via
#     date_modification. Cette table ne porte ni honoraire, ni motif, ni ref_jo, ni
#     dates d'opposabilité TFR / d'effet du tarif ajusté : ces colonnes sortent NULL.
# Les deux sources sont jointes à ceps.produit (conditionnement, specifique).
_FENETRE_HISTORIQUE = "CURRENT_DATE - INTERVAL '37 months'"


def _requete_export_historique() -> str:
    return f"""
    SELECT codecip13, type_prix, date_effet, valeur,
           max(honoraire) AS honoraire,
           conditionnement, taux,
           max(motif)  AS motif,
           max(ref_jo) AS ref_jo,
           istfr, specifique
    FROM (
        -- ===== ÉTAT COURANT (ceps.tarif) — colonnes complètes =====
        SELECT t.codecip13,
               'PrixTtc'                 AS type_prix,
               t.date_opposabilite_ppttc AS date_effet,
               t.ppttc                   AS valeur,
               t.honoraire               AS honoraire,
               t.conditionnement         AS conditionnement,
               t.tauxpriseencharge       AS taux,
               t.motif                   AS motif,
               t.ref_jo                  AS ref_jo,
               0                         AS istfr,
               t.specifique              AS specifique,
               1                         AS ord
        FROM ceps.tarif t
        JOIN ceps.integrationfichier i ON i.idintegration = t.idintegration
        WHERE t.ppttc IS NOT NULL
          AND i.dateintegration >= ({_FENETRE_HISTORIQUE})
        UNION ALL
        SELECT t.codecip13,
               'BaseRemboursement',
               COALESCE(CASE WHEN t.tfr IS NOT NULL THEN t.date_opposabilite_tfr END,
                        t.date_opposabilite_ppttc),
               COALESCE(t.tfr, t.ppttc),
               t.honoraire,
               t.conditionnement,
               t.tauxpriseencharge,
               t.motif,
               t.ref_jo,
               CASE WHEN t.tfr IS NOT NULL THEN 1 ELSE 0 END,
               t.specifique,
               2
        FROM ceps.tarif t
        JOIN ceps.integrationfichier i ON i.idintegration = t.idintegration
        WHERE COALESCE(t.tfr, t.ppttc) IS NOT NULL
          AND i.dateintegration >= ({_FENETRE_HISTORIQUE})
        UNION ALL
        SELECT t.codecip13,
               'TarifAjuste',
               t.date_effet_tarif_ajuste,
               t.tarifajuste,
               t.honoraire,
               t.conditionnement,  -- conditionnement figé sur la ligne (comme le fichier source)
               t.tauxpriseencharge,
               NULL,        -- motif : vide
               NULL,        -- ref_jo : vide
               0,           -- istfr
               NULL,        -- specifique : vide pour TarifAjuste
               3
        FROM ceps.tarif t
        JOIN ceps.integrationfichier i ON i.idintegration = t.idintegration
        WHERE t.tarifajuste IS NOT NULL
          AND i.dateintegration >= ({_FENETRE_HISTORIQUE})
        -- ===== ANCIENNES VALEURS REMPLACÉES (ceps.tarif_historique, action UPDATE) =====
        -- L'historique porte désormais honoraire/motif/ref_jo/conditionnement/specifique
        -- et les dates d'opposabilité TFR / d'effet du tarif ajusté (mêmes colonnes que
        -- l'état courant) : ces lignes remplacées sont donc complètes, comme la référence.
        UNION ALL
        SELECT th.codecip13,
               'PrixTtc',
               th.date_opposabilite_ppttc,
               th.ppttc,
               th.honoraire,
               th.conditionnement,
               th.tauxpriseencharge,
               th.motif,
               th.ref_jo,
               0,
               th.specifique,
               1
        FROM ceps.tarif_historique th
        WHERE th.action_type = 'UPDATE'
          AND th.ppttc IS NOT NULL
          AND th.date_modification >= ({_FENETRE_HISTORIQUE})
        UNION ALL
        SELECT th.codecip13,
               'BaseRemboursement',
               COALESCE(CASE WHEN th.tfr IS NOT NULL THEN th.date_opposabilite_tfr END,
                        th.date_opposabilite_ppttc),
               COALESCE(th.tfr, th.ppttc),
               th.honoraire,
               th.conditionnement,
               th.tauxpriseencharge,
               th.motif,
               th.ref_jo,
               CASE WHEN th.tfr IS NOT NULL THEN 1 ELSE 0 END,
               th.specifique,
               2
        FROM ceps.tarif_historique th
        WHERE th.action_type = 'UPDATE'
          AND COALESCE(th.tfr, th.ppttc) IS NOT NULL
          AND th.date_modification >= ({_FENETRE_HISTORIQUE})
        UNION ALL
        SELECT th.codecip13,
               'TarifAjuste',
               th.date_effet_tarif_ajuste,
               th.tarifajuste,
               th.honoraire,
               th.conditionnement,
               th.tauxpriseencharge,
               NULL,        -- motif : vide pour TarifAjuste
               NULL,        -- ref_jo : vide pour TarifAjuste
               0,
               NULL,        -- specifique : vide pour TarifAjuste
               3
        FROM ceps.tarif_historique th
        WHERE th.action_type = 'UPDATE'
          AND th.tarifajuste IS NOT NULL
          AND th.date_modification >= ({_FENETRE_HISTORIQUE})
    ) s
    -- Dédoublonnage : l'UNION (état courant + historique) peut produire deux lignes
    -- identiques sur (cip, type, date, valeur) ne différant que par honoraire/motif/
    -- ref_jo (NULL côté historique). On regroupe et on garde la valeur renseignée
    -- (max() ignore les NULL) pour n'émettre qu'une seule ligne.
    GROUP BY ord, codecip13, type_prix, date_effet, valeur, conditionnement, taux, istfr, specifique
    ORDER BY ord, codecip13, date_effet DESC NULLS LAST
"""


# Export par fichier : snapshot de l'historique de la base (37 mois), identique pour
# chaque fichier du run mais capturé APRÈS la réconciliation de ce fichier (donc
# progressivement plus complet à mesure que les fichiers du run sont intégrés).
EXPORT_HISTORIQUE_REQUETE = _requete_export_historique()


def _choisir_colonne_pfht(colonnes: set[str]) -> str | None:
    if 'pfht' in colonnes:
        return 'pfht'
    if 'ppf' in colonnes:
        return 'ppf'
    return None

def _chemin_blob_ceps(nom_fichier: str) -> str | None:
    """Dérive le chemin blob 'YYYY/MM/<nom>' d'un fichier CEPS quotidien.

    Le nom attendu est 'CEPS_QUOTIDIEN_YYYYMMDD.XML' : l'année et le mois sont
    extraits de la date du nom (mêmes règles que le job source). Retourne None si
    la date est invalide — le fichier est alors ignoré (pas d'upload).
    """
    base = os.path.basename(nom_fichier)
    date_str = base.upper().replace(CEPS_FTP_PATTERN.upper(), '').replace('.XML', '')
    try:
        datetime.strptime(date_str, '%Y%m%d')
    except ValueError:
        return None
    return f"{date_str[0:4]}/{date_str[4:6]}/{base}"


@functools.lru_cache(maxsize=None)
def _get_container_client_for(nom_conteneur: str):
    if not AZURE_CONNECTION_STRING:
        raise ValueError("AZURE_STORAGE_CONNECTION_STRING doit être défini pour accéder à Azure Blob Storage")
    if not nom_conteneur:
        raise ValueError("Nom de conteneur Azure vide.")

    blob_service_client = BlobServiceClient.from_connection_string(AZURE_CONNECTION_STRING)
    candidats = [nom_conteneur]
    variante = nom_conteneur.replace('-', '_') if '-' in nom_conteneur else nom_conteneur.replace('_', '-')
    if variante not in candidats:
        candidats.append(variante)

    for nom in candidats:
        container_client = blob_service_client.get_container_client(nom)
        try:
            if container_client.exists():
                return container_client
        except ResourceNotFoundError:
            pass

    raise ValueError(
        f"Le conteneur Azure '{nom_conteneur}' est introuvable. "
        f"Vérifiez son nom et la chaîne de connexion Azure."
    )


def _get_container_client():
    return _get_container_client_for(AZURE_CONTAINER)

# =============================================================================
# AXE 5 — TÂCHES DU PIPELINE ETL (DAG Prefect)
# =============================================================================

def _charger_cle_privee(chemin: str, passphrase: str | None):
    """Charge une clé privée OpenSSH pour l'authentification SFTP.

    paramiko ne sait pas lire le format PuTTY (.ppk) : convertir au préalable via
    `puttygen cle.ppk -O private-openssh -o cle`. Le type de clé (Ed25519, RSA,
    ECDSA, DSS) est détecté automatiquement.
    """
    if chemin.lower().endswith('.ppk'):
        raise ValueError(
            f"Clé PuTTY (.ppk) non supportée par paramiko : {chemin}. Convertissez-la en "
            f"OpenSSH (puttygen {os.path.basename(chemin)} -O private-openssh -o cle) puis "
            f"pointez CEPS_FTP_KEY_PATH sur la clé convertie."
        )
    erreurs = []
    for klass in (paramiko.Ed25519Key, paramiko.RSAKey, paramiko.ECDSAKey, paramiko.DSSKey):
        try:
            return klass.from_private_key_file(chemin, password=passphrase)
        except paramiko.SSHException as e:
            erreurs.append(f"{klass.__name__}: {e}")
    raise ValueError(f"Format de clé privée non reconnu ({chemin}) : {'; '.join(erreurs)}")


@task(name="Recuperation_SFTP_vers_Azure", retries=2, retry_delay_seconds=[30, 120])
def task_recuperer_ftp_vers_azure() -> int:
    """Récupère les fichiers CEPS quotidiens sur le serveur SFTP et les dépose dans Azure.

    Étape d'ingestion en amont du traitement Azure → PostgreSQL. Les fichiers ne
    sont PAS supprimés du SFTP. Dédup par nom : un fichier n'est (ré)uploadé que
    s'il est absent du conteneur, ou si sa taille y diffère de la source. Retourne
    le nombre de fichiers déposés dans Azure.
    """
    logger = get_run_logger()
    if not CEPS_FTP_HOST:
        logger.info("CEPS_FTP_HOST non défini : étape de récupération SFTP ignorée.")
        return 0

    container_client = _get_container_client()
    prefixe = CEPS_FTP_PATTERN.lower()
    nb_uploades = 0

    # Repli automatique : l'étape SFTP est « best-effort ». Tout échec (serveur
    # injoignable, auth, répertoire absent…) est journalisé en avertissement et le
    # pipeline POURSUIT avec les fichiers déjà présents dans Azure, au lieu d'échouer.
    try:
        transport = paramiko.Transport((CEPS_FTP_HOST, CEPS_FTP_PORT))
        try:
            if CEPS_FTP_KEY_PATH:
                pkey = _charger_cle_privee(CEPS_FTP_KEY_PATH, CEPS_FTP_KEY_PASSPHRASE or None)
                transport.connect(username=CEPS_FTP_USER, pkey=pkey)
            else:
                transport.connect(username=CEPS_FTP_USER, password=CEPS_FTP_PASSPHRASE)
            sftp = paramiko.SFTPClient.from_transport(transport)

            try:
                entrees = sftp.listdir_attr(CEPS_FTP_REMOTE_DIR)
            except IOError as e:
                raise RuntimeError(f"Répertoire SFTP introuvable '{CEPS_FTP_REMOTE_DIR}' : {e}")

            # Fichiers CEPS non vides, des plus récents aux plus anciens (comme le job source).
            candidats = sorted(
                [a for a in entrees
                 if a.filename.lower().startswith(prefixe)
                 and a.filename.lower().endswith('.xml')
                 and (a.st_size or 0) > 0],
                key=lambda a: a.filename,
                reverse=True,
            )
            logger.info(f"{len(candidats)} fichier(s) CEPS détecté(s) sur le SFTP.")

            for attr in candidats:
                nom = attr.filename
                chemin_blob = _chemin_blob_ceps(nom)
                if chemin_blob is None:
                    logger.error(f"Nom de fichier à date invalide, ignoré : {nom}")
                    continue

                blob_client = container_client.get_blob_client(chemin_blob)
                try:
                    props = blob_client.get_blob_properties()
                    if props.size == attr.st_size:
                        continue  # déjà présent et identique : rien à faire
                    logger.info(
                        f"Taille différente pour {chemin_blob} ({props.size} ≠ {attr.st_size}) : ré-upload."
                    )
                except ResourceNotFoundError:
                    pass  # absent du conteneur : à uploader

                chemin_distant = CEPS_FTP_REMOTE_DIR.rstrip('/') + '/' + nom
                with sftp.open(chemin_distant, 'rb') as f:
                    f.prefetch()
                    data = f.read()
                blob_client.upload_blob(data, overwrite=True)
                metrics_ftp_uploads.inc()
                nb_uploades += 1
                logger.info(f"Uploadé : {nom} → blob {chemin_blob} ({len(data)} octets)")
        finally:
            transport.close()
    except Exception as e:
        logger.warning(
            f"SFTP indisponible ({CEPS_FTP_HOST}:{CEPS_FTP_PORT}) : {e}. "
            f"Repli automatique : poursuite avec les fichiers déjà présents dans le "
            f"conteneur Azure '{AZURE_CONTAINER}'."
        )
        return nb_uploades

    logger.info(f"Récupération SFTP terminée : {nb_uploades} fichier(s) déposé(s) dans Azure.")
    return nb_uploades


@task(name="Maintenance_Partitions_SQL", retries=1)
def task_maintenance_partitions(conninfo: str):
    logger = get_run_logger()
    with psycopg.connect(conninfo, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute("CALL ceps.prc_maintenance_partitions();")
            logger.info("Maintenance des partitions exécutée avec succès")

@task(name="Extraction_Streaming_XML", persist_result=False)
def task_extraire_et_valider(fichiers: list):
    logger = get_run_logger()
    fichiers_ok, fichiers_en_erreur, all_rejets, all_produits, all_tarifs = [], [], [], {}, {}
    # Supersessions : (cip, ancienne date d'effet) issues des décisions « Rectification ».
    # Une rectification corrige les DATES d'une décision antérieure → la ligne créée à
    # l'ancienne date devient orpheline et doit être supprimée (la version corrigée
    # arrive via la rectification elle-même ou via l'état en_vigueur ultérieur).
    all_supersessions = set()
    total = len(fichiers)

    for idx, nom_fichier in enumerate(fichiers, start=1):
        logger.info(f"[{idx}/{total}] Traitement : {nom_fichier}")
        file_rejets, file_produits, file_tarifs = [], {}, {}
        file_supersessions = set()
        try:
            blob_data = _get_container_client().get_blob_client(nom_fichier).download_blob().readall()
            context = etree.iterparse(BytesIO(blob_data), events=('end',))
            for event, elem in context:
                if _tag_local_min(elem.tag) == 'presentation':
                    valeurs = extraire_valeurs(elem, ['cip_actuel', 'pfht', 'ppttc', 'tauxpriseencharge', 'NORAvis', 'honoraire'])
                    date_effet_pfht = elem.findtext('.//info_pfht/dateEffet')
                    date_effet_ppttc = elem.findtext('.//info_ppttc/dateEffet')
                    date_opposabilite_ppttc = elem.findtext('.//info_ppttc/dateOpposabilite')
                    date_effet_taux = elem.findtext('.//info_taux_priseEnCharge/dateEffet')
                    valeur_tfr = elem.findtext('.//info_tfr/tfr')
                    date_effet_tfr = elem.findtext('.//info_tfr/dateEffet')
                    date_opposabilite_tfr = elem.findtext('.//info_tfr/dateOpposabilite')
                    # info_tarif_ajuste est un enfant DIRECT de <en_vigueur> (frère de info_ppf),
                    # pas un enfant de info_ppf. On cible donc en_vigueur/info_tarif_ajuste pour
                    # ne pas capter les tarifs ajustés portés par les blocs <decisions>.
                    valeur_tarif_ajuste = elem.findtext('.//en_vigueur/info_tarif_ajuste/tarif_ajuste')
                    date_effet_tarif_ajuste = elem.findtext('.//en_vigueur/info_tarif_ajuste/dateEffet')
                    cip = valeurs.get('cip_actuel')
                    payload_dlq = json.dumps({"xml": etree.tostring(elem, encoding='unicode').strip()})
                    
                    if not cip:
                        file_rejets.append((nom_fichier, "ERR_CIP_MISSING", "CIP absent", payload_dlq))
                    else:
                        try:
                            p = ProduitSchema(
                                codecip13=cip,
                                conditionnement=texte_vers_bool(elem.findtext('.//conditionnementTrimestriel')),
                                specifique=texte_vers_bool(elem.findtext('.//medicamentSpecifique')),
                                statut_exception=texte_vers_bool(elem.findtext('.//statutException')),
                                ref_jo=valeurs.get('noravis') or None
                            )
                            t = TarifSchema(
                                cip=cip, filename=nom_fichier, ppf=valeurs.get('pfht'), ppttc=valeurs.get('ppttc'),
                                date_deb=date_effet_pfht, taux=valeurs.get('tauxpriseencharge'),
                                date_effet_ppttc=date_effet_ppttc,
                                date_opposabilite_ppttc=date_opposabilite_ppttc,
                                date_effet_taux=date_effet_taux,
                                date_effet_tfr=date_effet_tfr,
                                date_opposabilite_tfr=date_opposabilite_tfr,
                                date_effet_tarif_ajuste=date_effet_tarif_ajuste,
                                tfr=valeur_tfr,
                                tarif_ajuste=valeur_tarif_ajuste,
                                honoraire=valeurs.get('honoraire'),
                                conditionnement=p.conditionnement,
                                specifique=p.specifique,
                            )
                            file_produits[p.codecip13] = (p.conditionnement, p.specifique, p.statut_exception, p.ref_jo)
                            file_tarifs[(t.cip, t.date_deb)] = t.model_dump()

                            # Traitement des blocs <decisions> : seules les décisions de
                            # modification de PRIX (avec pfht + date d'effet) créent un nouveau
                            # tarif futur, comme une ligne distincte clé sur sa date d'effet.
                            for dec in elem.findall('decisions/decision'):
                                # Rectification : enregistre la supersession de la ligne à l'ANCIENNE
                                # date (avantRectification/dateEffet). La décision est ensuite traitée
                                # normalement ci-dessous : si elle porte une nouvelle valeur (pfht/tfr),
                                # elle crée la ligne corrigée ; sinon la version corrigée viendra de
                                # l'état en_vigueur d'un fichier ultérieur.
                                if dec.findtext('natureDecision') == 'Rectification':
                                    date_avant = dec.findtext('avantRectification/dateEffet')
                                    if date_avant:
                                        file_supersessions.add((cip, date_avant))
                                pfht_dec = dec.findtext('info_pfht/pfht')
                                date_pfht_dec = dec.findtext('info_pfht/dateEffet')
                                if pfht_dec and date_pfht_dec:
                                    # Décision de modification de prix → nouveau tarif avec date future
                                    try:
                                        honoraire_dec = dec.findtext('info_ppf/honoraire')
                                        motif_dec = dec.findtext('natureDecision') or None
                                        date_opp_ppttc_dec = dec.findtext('info_ppttc/dateOpposabilite')
                                        # Cas Primo-inscription : la base de remboursement (ppttc) est
                                        # opposable à sa date d'effet, même si une dateOpposabilite
                                        # distincte est présente (règle ETL source). On annule donc
                                        # l'opposabilité brute → le repli sur dateEffet s'applique.
                                        if motif_dec == 'Primo-inscription':
                                            date_opp_ppttc_dec = None
                                        # Conditionnement / spécifique « point-in-time » : ceux portés par
                                        # la décision si présents, sinon repli sur l'état en_vigueur (p).
                                        cond_dec = dec.findtext('conditionnementTrimestriel')
                                        specif_dec = dec.findtext('medicamentSpecifique')
                                        t_dec = TarifSchema(
                                            cip=cip, filename=nom_fichier,
                                            ppf=pfht_dec,
                                            ppttc=dec.findtext('info_ppttc/ppttc'),
                                            date_deb=date_pfht_dec,
                                            date_effet_ppttc=dec.findtext('info_ppttc/dateEffet'),
                                            date_opposabilite_ppttc=date_opp_ppttc_dec,
                                            taux=t.taux,
                                            date_effet_taux=t.date_effet_taux,
                                            tfr=dec.findtext('info_tfr/tfr'),
                                            date_effet_tfr=dec.findtext('info_tfr/dateEffet'),
                                            date_opposabilite_tfr=dec.findtext('info_tfr/dateOpposabilite'),
                                            tarif_ajuste=dec.findtext('.//info_tarif_ajuste/tarif_ajuste'),
                                            date_effet_tarif_ajuste=dec.findtext('.//info_tarif_ajuste/dateEffet'),
                                            honoraire=honoraire_dec if honoraire_dec else t.honoraire,
                                            # motif (natureDecision) et référence JO (NORAvis) portés par la décision
                                            motif=motif_dec,
                                            ref_jo=dec.findtext('NORAvis') or None,
                                            conditionnement=texte_vers_bool(cond_dec) if cond_dec is not None else p.conditionnement,
                                            specifique=texte_vers_bool(specif_dec) if specif_dec is not None else p.specifique,
                                        )
                                        file_tarifs[(t_dec.cip, t_dec.date_deb)] = t_dec.model_dump()
                                    except ValidationError as ve_dec:
                                        file_rejets.append((nom_fichier, "ERR_PYDANTIC", str(ve_dec)[:255], payload_dlq))
                                else:
                                    # Décision de TFR SEULE (sans pfht) : Création / Modification de TFR.
                                    # On la matérialise comme une ligne DISTINCTE, clé sur la date d'effet
                                    # du TFR (et non celle du pfht courant), avec ppttc/pfht NULL. Ainsi
                                    # elle ne « greffe » aucun prix périmé : elle ne produit qu'une ligne
                                    # BaseRemboursement (datée sur dateOpposabilite du TFR), porteuse du
                                    # motif (natureDecision) et de la référence JO (NORAvis) — ce que le
                                    # bloc <en_vigueur>, lui, ne transporte pas. Quand le TFR passera « en
                                    # vigueur » dans un fichier ultérieur, la ligne en_vigueur produira la
                                    # même valeur sans motif : le dédoublonnage de l'export historique
                                    # (GROUP BY … + max(motif)) les fusionne en conservant le motif.
                                    tfr_dec = dec.findtext('info_tfr/tfr')
                                    date_effet_tfr_dec = dec.findtext('info_tfr/dateEffet')
                                    if tfr_dec and date_effet_tfr_dec:
                                        try:
                                            t_tfr = TarifSchema(
                                                cip=cip, filename=nom_fichier,
                                                ppf=None, ppttc=None,
                                                date_deb=date_effet_tfr_dec,
                                                taux=t.taux,
                                                date_effet_taux=t.date_effet_taux,
                                                tfr=tfr_dec,
                                                date_effet_tfr=date_effet_tfr_dec,
                                                date_opposabilite_tfr=dec.findtext('info_tfr/dateOpposabilite'),
                                                honoraire=t.honoraire,
                                                motif=dec.findtext('natureDecision') or None,
                                                ref_jo=dec.findtext('NORAvis') or None,
                                                conditionnement=p.conditionnement,
                                                specifique=p.specifique,
                                            )
                                            file_tarifs[(t_tfr.cip, t_tfr.date_deb)] = t_tfr.model_dump()
                                        except ValidationError as ve_tfr:
                                            file_rejets.append((nom_fichier, "ERR_PYDANTIC", str(ve_tfr)[:255], payload_dlq))
                                    # Les décisions de tarif ajusté SEULES ne sont pas matérialisées ici :
                                    # le tarif ajusté courant est repris du bloc <en_vigueur>
                                    # (en_vigueur/info_tarif_ajuste) lorsqu'il passe en vigueur, et la
                                    # référence n'y attache pas de motif.

                        except ValidationError as ve:
                            file_rejets.append((nom_fichier, "ERR_PYDANTIC", str(ve)[:255], payload_dlq))
                    
                    elem.clear()
                    while elem.getprevious() is not None: del elem.getparent()[0]
            del context
            fichiers_ok.append(nom_fichier)
            all_rejets.extend(file_rejets)
            all_produits.update(file_produits)
            all_tarifs.update(file_tarifs)
            all_supersessions.update(file_supersessions)
            metrics_files.inc()
            logger.info(f"[{idx}/{total}] OK — {nom_fichier} ({len(all_tarifs)} tarifs cumulés uniques, {len(all_rejets)} rejets)")
        except Exception as e: 
            fichiers_en_erreur.append(nom_fichier)
            metrics_rejects.labels(code_erreur="ERR_FILE_PARSE").inc()
            logger.error(f"Erreur parsing {nom_fichier}: {e}")

    metrics_records.labels(type='produit').inc(len(all_produits))
    metrics_records.labels(type='tarif').inc(len(all_tarifs))
    for r in all_rejets: metrics_rejects.labels(code_erreur=r[1]).inc()
    return fichiers_ok, fichiers_en_erreur, all_rejets, all_produits, all_tarifs, all_supersessions

@task(name="Chargement_Staging", retries=3, retry_delay_seconds=[10, 60, 300])
def task_charger_staging(conninfo: str, files: list, rejets: list, produits: dict, tarifs: dict):
    """Charge le contenu d'un fichier dans les tables de staging (sans réconcilier).

    Le staging reste peuplé après commit : il contient le contenu COMPLET du
    fichier, ce qui permet d'en produire l'export avant la réconciliation
    (qui, elle, tronque le staging). Retourne le mapping fichier -> idintegration.
    """
    logger = get_run_logger()
    with psycopg.connect(conninfo, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            colonnes_stg_tarif = _lister_colonnes_table(cur, 'ceps', 'stg_tarif')
            colonne_pfht = _choisir_colonne_pfht(colonnes_stg_tarif)

            # Étape 1 : Enregistrement de chaque fichier traité pour la traçabilité
            f_ids = {}
            debut = datetime.now()
            for f in files:
                cur.execute(
                    "INSERT INTO ceps.integrationfichier (referencefichier, debut_traitement) VALUES (%s, %s) RETURNING idintegration",
                    (f, debut)
                )
                f_ids[f] = cur.fetchone()[0]

            # Étape 2 : Insertion des rejets en Dead Letter Queue (DLQ)
            if rejets:
                cur.executemany(
                    "INSERT INTO ceps.rejetintegration (idintegration, nomfichier, code_erreur, motif, payload_brut) VALUES (%s,%s,%s,%s,%s::jsonb)",
                    [(f_ids[r[0]], r[0], r[1], r[2], r[3]) for r in rejets]
                )

            # Étape 3 : Nettoyage des tables de staging avant rechargement
            cur.execute("TRUNCATE ceps.stg_produit, ceps.stg_tarif")

            # Étape 3a : Suppression des index
            cur.execute("DROP INDEX IF EXISTS ceps.idx_stg_produit_cip")
            cur.execute("DROP INDEX IF EXISTS ceps.idx_stg_tarif_cip_date")

            # Chargement en masse via COPY
            with cur.copy("COPY ceps.stg_produit (codecip13, conditionnement, specifique, statut_exception, ref_jo) FROM STDIN") as cp:
                for k, v in produits.items(): cp.write_row((k, *v))

            if colonne_pfht is None:
                raise RuntimeError("La table ceps.stg_tarif ne contient ni pfht ni ppf ; impossible de charger les tarifs.")

            colonnes_tarif = [
                'codecip13',
                'idintegration',
                colonne_pfht,
                'ppttc',
                'date_effet_pfht',
                'date_effet_ppttc',
                'date_opposabilite_ppttc',
                'date_effet_taux',
                'date_effet_tfr',
                'date_opposabilite_tfr',
                'date_effet_tarif_ajuste',
                'tauxpriseencharge',
                'tfr',
                'tarifajuste',
                'honoraire',
                'motif',
                'ref_jo',
                'conditionnement',
                'specifique',
            ]
            colonnes_tarif = [col for col in colonnes_tarif if col in colonnes_stg_tarif]
            requete_copy_tarif = (
                f"COPY ceps.stg_tarif ({', '.join(colonnes_tarif)}) FROM STDIN"
            )
            with cur.copy(requete_copy_tarif) as cp:
                for t in tarifs.values():
                    ligne = _construire_ligne_tarif(t, f_ids[t['filename']])
                    cp.write_row(tuple(ligne[col] for col in colonnes_tarif))

            # Étape 3b : Création des index
            cur.execute("CREATE INDEX idx_stg_produit_cip ON ceps.stg_produit (codecip13)")
            cur.execute("CREATE INDEX idx_stg_tarif_cip_date ON ceps.stg_tarif (codecip13, date_effet_pfht)")

        conn.commit()

    # Mapping fichier source -> idintegration (staging reste peuplé pour l'export).
    return f_ids


@task(name="Reconciliation_SQL_ELT", retries=3, retry_delay_seconds=[10, 60, 300])
def task_reconcilier(conninfo: str, f_ids: dict, supersessions=None):
    """Réconcilie le staging vers les tables métier, purge, puis clôt les fichiers.

    La procédure de réconciliation tronque le staging en fin de traitement ;
    l'export par fichier doit donc avoir été produit AVANT cet appel.

    `supersessions` : itérable de (cip, ancienne date d'effet) issues des décisions
    « Rectification ». Les lignes orphelines correspondantes sont supprimées AVANT la
    réconciliation, de sorte que si la date corrigée coïncide avec l'état en_vigueur,
    la procédure recrée proprement la ligne courante.
    """
    logger = get_run_logger()
    with psycopg.connect(conninfo, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            # Étape 3c : Supersessions (rectifications) — purge des lignes à l'ancienne date
            if supersessions:
                params = list({(c, d) for c, d in supersessions})
                cur.executemany(
                    "DELETE FROM ceps.tarif WHERE codecip13 = %s AND date_effet_pfht = %s",
                    params,
                )
                cur.executemany(
                    "DELETE FROM ceps.tarif_historique WHERE codecip13 = %s AND date_effet_pfht = %s",
                    params,
                )
                logger.info(f"{len(params)} ligne(s) supersédée(s) (rectifications) supprimée(s).")

            # Étape 4 : Réconciliation staging → tables métier
            cur.execute("CALL ceps.prc_reconcilier_staging()")

            # Étape 5 : Purge des données anciennes
            try:
                cur.execute("CALL ceps.purgedonneesanciennes()")
            except Exception as e_purge:
                logger.warning(f"Purge des données anciennes échouée (non bloquant) : {e_purge}")

            # Mise à jour de fin_traitement
            fin = datetime.now()
            cur.executemany(
                "UPDATE ceps.integrationfichier SET fin_traitement = %s WHERE idintegration = %s",
                [(fin, fid) for fid in f_ids.values()]
            )

        conn.commit()

def _fmt_montant(valeur) -> str:
    """Formate un montant numérique avec 4 décimales (ex. 51.0300), vide si None."""
    return f"{valeur:.4f}" if valeur is not None else ""


def _fmt_date(valeur) -> str:
    """Formate une date au format ISO YYYY-MM-DD, vide si None."""
    return valeur.isoformat() if valeur is not None else ""


def _fmt_specifique(valeur) -> str:
    """medicamentSpecifique : True -> '01', False -> '00', None -> '' (vide)."""
    if valeur is None:
        return ""
    return "01" if valeur else "00"


def _fmt_conditionnement(valeur) -> str:
    """conditionnement trimestriel : False (Non) -> '1', True (Oui) -> '2', None -> ''."""
    if valeur is None:
        return ""
    return "2" if valeur else "1"


def _charger_seed(seed_path: str):
    """Charge le socle de référence (seed-import).

    Retourne (lignes_brutes, cles, valeurs, date_max) :
      - `lignes_brutes` : lignes du CSV de référence (sans fin de ligne) à réémettre VERBATIM ;
      - `cles`     : ensemble des (codecip13, type, date) présents — anti-doublon exact ;
      - `valeurs`  : ensemble des (codecip13, type, valeur) présents — sert à éliminer les
        doublons « à date décalée » (ex. Primo-inscription : le pipeline date à la
        dateOpposabilite, l'ancien ETL à la dateEffet → même valeur, date différente) ;
      - `date_max` : date (ISO) la plus récente du socle = date de coupe de la référence.
    """
    lignes, cles, valeurs = [], set(), set()
    date_max = ""
    with open(seed_path, encoding='utf-8') as f:
        for ligne in f:
            s = ligne.rstrip('\r\n')
            if not s:
                continue
            parts = s.split(';')
            if len(parts) < 4:
                continue
            lignes.append(s)
            cles.add((parts[0], parts[1], parts[2]))
            valeurs.add((parts[0], parts[1], parts[3]))
            if parts[2] > date_max:
                date_max = parts[2]
    return lignes, cles, valeurs, date_max


def _ecrire_export_csv(cur, chemin: str, seed_path: str | None = None) -> int:
    """Écrit les lignes d'un curseur déjà exécuté dans un CSV au format CEPS.

    Retourne le nombre de lignes écrites.
    newline='' + lineterminator CRLF : fins de ligne identiques au fichier source.
    encoding utf-8 (sans -sig) : pas de BOM, comme le fichier CEPS d'origine.

    Si `seed_path` est fourni (seed-import / migration), le socle de référence est émis
    À L'IDENTIQUE en tête, puis on n'ajoute une ligne du pipeline que si :
      - sa clé (codecip13, type, date) est ABSENTE du socle, ET
      - ce n'est PAS un doublon « à date décalée » d'un événement historique : pour une
        ligne datée AVANT la coupe de la référence, si le socle contient déjà la même
        (codecip13, type, valeur), on la considère comme une re-datation d'un événement
        déjà présent (cas Primo-inscription) et on l'écarte.
    Les vrais nouveaux événements (date > coupe de la référence) sont toujours conservés.
    """
    seed_lignes, seed_cles, seed_vals, seed_date_max = ([], set(), set(), "")
    if seed_path:
        seed_lignes, seed_cles, seed_vals, seed_date_max = _charger_seed(seed_path)

    with open(chemin, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f, delimiter=';', lineterminator='\r\n')
        nb_lignes = 0
        # 1) Socle de référence émis verbatim (identité garantie sur l'historique).
        for s in seed_lignes:
            f.write(s + '\r\n')
            nb_lignes += 1
        # 2) Lignes du pipeline, uniquement pour les clés absentes du socle.
        for (codecip13, type_prix, date_effet, valeur, honoraire,
             conditionnement, taux, motif, ref_jo, istfr, specifique) in cur:
            cip = str(codecip13)
            d = _fmt_date(date_effet)
            if seed_cles:
                if (cip, type_prix, d) in seed_cles:
                    continue  # déjà dans le socle (clé exacte)
                # Doublon à date décalée d'un événement historique (ex. Primo) : même
                # (cip, type, valeur) déjà au socle et ligne datée avant la coupe -> écartée.
                if d and d <= seed_date_max and (cip, type_prix, _fmt_montant(valeur)) in seed_vals:
                    continue
            writer.writerow([
                codecip13,                           # 1  codecip13
                type_prix,                           # 2  type
                _fmt_date(date_effet),               # 3  date d'opposabilité
                _fmt_montant(valeur),                # 4  valeur du prix
                _fmt_montant(honoraire),             # 5  honoraire de dispensation
                _fmt_conditionnement(conditionnement),  # 6  conditionnement trimestriel
                _fmt_montant(taux),                  # 7  taux de remboursement
                motif or "",                         # 8  motif (natureDecision)
                ref_jo or "",                        # 9  référence JO (NORAvis)
                str(istfr),                          # 10 IsTFR (0/1)
                _fmt_specifique(specifique),         # 11 medicamentSpecifique (00/01)
            ])
            nb_lignes += 1
    return nb_lignes


def _charger_territoires_drom(cur) -> list:
    """Liste des territoires DROM : (code, coefficient_majoration, decalage_total_jo_jours)."""
    cur.execute(
        "SELECT code_departement, coefficient_majoration, decalage_total_jo_jours "
        "FROM ceps.drom_reglementation ORDER BY code_departement"
    )
    return [(r[0], r[1], r[2]) for r in cur.fetchall()]


def _exporter_drom(metropole_csv: str, export_dir: str, territoires: list, stamp: str) -> list:
    """Dérive un Ceps_<code>.csv par territoire DROM à partir du Ceps.csv métropole.

    Règles métier (cf. vue ceps.v_referentiel_produit_drom) :
      - valeur DROM (col. 4) = round(valeur_métropole × coefficient_majoration, 2) ;
      - date (col. 3) : si le prix BAISSE par rapport à la valeur précédente du même
        (CIP, type), la date métropole est décalée de `decalage_total_jo_jours` jours
        (le DROM applique la baisse après le délai chaîne logistique) ; sinon inchangée ;
      - honoraire, taux, conditionnement, spécifique, motif, ref_jo, IsTFR : inchangés.
    Remarque : la baisse est détectée sur la valeur MÉTROPOLE (série chronologique par
    CIP+type). Format de sortie identique au fichier métropole (11 colonnes, ';', CRLF).
    """
    from collections import defaultdict
    groupes = defaultdict(list)
    with open(metropole_csv, encoding='utf-8') as f:
        for ligne in f:
            s = ligne.rstrip('\r\n')
            if not s:
                continue
            p = s.split(';')
            if len(p) < 11:
                continue
            groupes[(p[0], p[1])].append(p)
    # Tri chronologique par date (col. 3) pour détecter les baisses de prix successives.
    for cle in groupes:
        groupes[cle].sort(key=lambda p: p[2])

    chemins = []
    for code, coef, decalage in territoires:
        coef_d = Decimal(str(coef))
        dec = int(decalage)
        chemin = os.path.join(export_dir, _nom_csv_drom(code, stamp))
        with open(chemin, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f, delimiter=';', lineterminator='\r\n')
            for rows in groupes.values():
                prec = None
                for p in rows:
                    sval = p[3]
                    try:
                        vm = Decimal(sval) if sval else None
                    except Exception:
                        vm = None
                    if vm is not None:
                        vdrom = (vm * coef_d).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
                        val_out = f"{vdrom:.4f}"
                    else:
                        val_out = sval
                    date_out = p[2]
                    if vm is not None and prec is not None and vm < prec and p[2]:
                        try:
                            date_out = (date.fromisoformat(p[2]) + timedelta(days=dec)).isoformat()
                        except ValueError:
                            pass
                    if vm is not None:
                        prec = vm
                    writer.writerow([p[0], p[1], date_out, val_out,
                                     p[4], p[5], p[6], p[7], p[8], p[9], p[10]])
        chemins.append(chemin)
    return chemins


@task(name="Export_CEPS", persist_result=False)
def task_export_ceps(conninfo: str, export_dir: str) -> str:
    """Export consolidé : un seul CSV reflétant l'intégralité de la base."""
    logger = get_run_logger()
    os.makedirs(export_dir, exist_ok=True)
    chemin = os.path.join(export_dir, _nom_csv_metropole(_horodatage_export()))

    with psycopg.connect(conninfo, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute(EXPORT_CEPS_REQUETE)
            nb_lignes = _ecrire_export_csv(cur, chemin, CEPS_SEED_CSV or None)

    logger.info(f"Export CEPS généré localement : {chemin} ({nb_lignes} lignes)")
    return chemin


@task(name="Export_CEPS_ZIP_Azure", persist_result=False)
def task_export_ceps_zip_azure(conninfo: str, export_dir: str) -> str | None:
    """Génère le Ceps.csv consolidé, le compresse en ZIP et le dépose dans Azure.

    Le CSV est un snapshot de l'historique de la base au format CEPS (état courant
    ceps.tarif + anciennes valeurs remplacées ceps.tarif_historique), borné à
    37 mois — la « notion de purge ». Produit APRÈS l'intégration de tous les
    fichiers du run. Le ZIP (contenant Ceps.csv) est conservé en local et déposé
    dans le conteneur Azure dédié (AZURE_EXPORT_CONTAINER, sous AZURE_EXPORT_PREFIX).
    Retourne le nom du blob déposé, ou None si aucun conteneur d'export n'est configuré.
    """
    logger = get_run_logger()
    os.makedirs(export_dir, exist_ok=True)
    stamp = _horodatage_export()
    nom_csv = _nom_csv_metropole(stamp)
    chemin_csv = os.path.join(export_dir, nom_csv)

    with psycopg.connect(conninfo, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute(EXPORT_HISTORIQUE_REQUETE)
            nb_lignes = _ecrire_export_csv(cur, chemin_csv, CEPS_SEED_CSV or None)
            territoires = _charger_territoires_drom(cur) if EXPORT_DROM == 'csv' else []
    logger.info(f"Export métropole généré : {chemin_csv} ({nb_lignes} lignes, fenêtre 37 mois)")

    nom_zip = f"{EXPORT_CEPS_PREFIXE}_{stamp}.zip"
    chemin_zip = os.path.join(export_dir, nom_zip)
    with zipfile.ZipFile(chemin_zip, 'w', zipfile.ZIP_DEFLATED) as zf:
        zf.write(chemin_csv, nom_csv)
    logger.info(f"Export compressé : {chemin_zip}")

    # Export DROM (optionnel) : un export_ceps_<code>_<date>.csv par territoire, dérivé du métropole.
    fichiers_drom = []
    if territoires:
        fichiers_drom = _exporter_drom(chemin_csv, export_dir, territoires, stamp)
        logger.info(
            f"Export DROM : {len(fichiers_drom)} fichier(s) — "
            f"{[os.path.basename(c) for c in fichiers_drom]}"
        )

    if not AZURE_EXPORT_CONTAINER:
        logger.warning("AZURE_EXPORT_CONTAINER non défini : ZIP conservé en local, pas d'envoi vers Azure.")
        return None

    container = _get_container_client_for(AZURE_EXPORT_CONTAINER)
    blob_name = f"{AZURE_EXPORT_PREFIX}{nom_zip}" if AZURE_EXPORT_PREFIX else nom_zip
    with open(chemin_zip, 'rb') as f:
        container.get_blob_client(blob_name).upload_blob(f, overwrite=True)
    logger.info(f"Export déposé dans Azure : conteneur '{AZURE_EXPORT_CONTAINER}', blob '{blob_name}'")

    # Dépôt des fichiers DROM (chacun zippé) dans le même conteneur d'export.
    for chemin_drom in fichiers_drom:
        base = os.path.splitext(os.path.basename(chemin_drom))[0]  # ex. export_ceps_971_2026-06-22
        nom_zip_drom = f"{base}.zip"
        chemin_zip_drom = os.path.join(export_dir, nom_zip_drom)
        with zipfile.ZipFile(chemin_zip_drom, 'w', zipfile.ZIP_DEFLATED) as zf:
            zf.write(chemin_drom, os.path.basename(chemin_drom))
        blob_drom = f"{AZURE_EXPORT_PREFIX}{nom_zip_drom}" if AZURE_EXPORT_PREFIX else nom_zip_drom
        with open(chemin_zip_drom, 'rb') as f:
            container.get_blob_client(blob_drom).upload_blob(f, overwrite=True)
        logger.info(f"Export DROM déposé dans Azure : blob '{blob_drom}'")
    return blob_name

# =============================================================================
# AXE 6 — FLOW PRINCIPAL (Orchestration DAG Prefect)
# =============================================================================
# Les notifications d'échec sont gérées au niveau Kestra (bloc `errors:` des
# flows, via une Adaptive Card Teams). Cela garantit exactement UNE alerte par
# exécution échouée — y compris pour les échecs hors Python (image, staging,
# timeout) — sans la multiplication qu'entraînerait une notification par tentative
# de retry depuis le script.

@flow(name="CEPS_Synchronisation_Pipeline")
def executer_pipeline_synchronisation():
    start_time = time.time()
    metrics_status.set(0)
    logger = get_run_logger()
    conn_info = conninfo()
    fichiers_en_erreur = []   # défini d'emblée pour rester disponible dans le bloc except
    etape = "Initialisation"

    try:
        # Ingestion : récupération des fichiers sur le SFTP source vers Azure Blob.
        # Le reste du pipeline (listing, staging, réconciliation, export) travaille
        # ensuite sur le conteneur Azure, exactement comme avant.
        etape = "Récupération SFTP → Azure"
        task_recuperer_ftp_vers_azure()

        etape = "Connexion Azure & listing des fichiers"
        container_client = _get_container_client()
        blobs = list(container_client.list_blobs(name_starts_with=AZURE_SOURCE_PREFIX or None))
        fichiers = sorted([
            b.name for b in blobs
            if b.name.lower().endswith('.xml')
        ])
        if not fichiers:
            echantillon = [b.name for b in blobs[:10]]
            logger.info(
                f"Aucun fichier détecté dans Azure (blobs vus={len(blobs)}, prefix='{AZURE_SOURCE_PREFIX}', exemple={echantillon})."
            )
            metrics_status.set(1)
            return

        with psycopg.connect(conn_info, connect_timeout=10) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT referencefichier FROM ceps.integrationfichier WHERE fin_traitement IS NOT NULL")
                deja_traites = {row[0] for row in cur.fetchall()}

        ignores = [f for f in fichiers if f in deja_traites]
        fichiers = [f for f in fichiers if f not in deja_traites]

        if ignores:
            logger.info(f"{len(ignores)} fichier(s) déjà traité(s) ignoré(s) : {ignores}")
        if not fichiers:
            logger.info("Tous les fichiers détectés ont déjà été traités (aucun export à produire).")
            metrics_status.set(1); return

        etape = "Maintenance des partitions"
        task_maintenance_partitions(conn_info)

        # Traitement fichier par fichier : chaque fichier est extrait, chargé en
        # staging, puis réconcilié vers les tables métier.
        nb_traites = 0
        for nom_fichier in fichiers:
            etape = f"Extraction & validation : {nom_fichier}"
            f_ok, f_err, rej, prods, tars, sups = task_extraire_et_valider([nom_fichier])
            fichiers_en_erreur.extend(f_err)
            if not f_ok:
                continue  # fichier illisible/invalide : on passe au suivant

            # 1) Chargement du fichier en staging (contenu complet, non encore réconcilié)
            etape = f"Chargement staging : {nom_fichier}"
            f_ids = task_charger_staging(conn_info, f_ok, rej, prods, tars)

            # 2) Réconciliation staging → tables métier (tronque le staging)
            etape = f"Réconciliation : {nom_fichier}"
            task_reconcilier(conn_info, f_ids, sups)

            nb_traites += 1

        if nb_traites == 0:
            raise RuntimeError(f"Aucun fichier traité correctement. Fichiers en erreur : {fichiers_en_erreur}")

        # Export consolidé du run : un seul Ceps.csv (snapshot historique de la base
        # borné à 37 mois), compressé en ZIP et déposé dans le conteneur Azure dédié.
        # Produit APRÈS l'intégration de TOUS les fichiers du run.
        if EXPORT_FORMAT == 'csv':
            etape = "Export CSV consolidé → Azure"
            task_export_ceps_zip_azure(conn_info, EXPORT_LOCAL_DIR)

        if fichiers_en_erreur:
            raise RuntimeError(f"Traitement partiel : fichiers en erreur : {fichiers_en_erreur}")
        metrics_status.set(1)

    except Exception as e:
        # L'alerte Teams est émise par le bloc `errors:` du flow Kestra (1 par
        # exécution échouée). Ici on se contente de journaliser et de propager.
        logger.error(f"Échec critique du Flow [{etape}] : {e}"); metrics_status.set(0)
        raise
    finally:
        metrics_duration.set(time.time() - start_time)
        if PUSHGATEWAY_URL:
            try: push_to_gateway(PUSHGATEWAY_URL, job=JOB_NAME, registry=registry)
            except Exception: pass

if __name__ == "__main__":
    executer_pipeline_synchronisation()