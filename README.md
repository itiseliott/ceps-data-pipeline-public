# Pipeline ETL CEPS — Synchronisation PostgreSQL + Kestra

Pipeline ELT dockerisé pour intégrer les fichiers XML CEPS depuis le serveur SFTP source vers PostgreSQL, en transitant par Azure Blob Storage. Orchestration via **Kestra**, infrastructure via **Docker Compose**.

> **Conventions de ce document**
> - `<KESTRA_URL>` désigne l'URL de votre instance Kestra (ex. `https://kestra.votre-domaine.fr`).
> - Les commandes utilisent les **noms de services** Docker Compose (`kestra`, `postgres-ceps`, `postgres`) via `docker compose exec <service>` : elles sont ainsi indépendantes de l'hôte et du nom des conteneurs.
> - Les valeurs sensibles (mots de passe, connection strings, webhooks) sont des **placeholders** `<...>` à renseigner selon votre environnement (idéalement via un gestionnaire de secrets).

## Architecture

```
┌─ docker-compose.yml ─────────────────────────────────────────┐
│  postgres        (métadonnées Kestra + KV store)             │
│  postgres-ceps   (base CEPS opérationnelle)                  │
│  kestra          (orchestration + task runners)             │
└──────────────────────────────────────────────────────────────┘
     ↓ volumes : ./flows, ./src, ./sql, ./exports

┌─ flows/ ──────────────────────────────────────────────────────┐
│  main_ceps.init_db.yml      (init schéma + tables)            │
│  main_ceps.injection.yml    (ELT : extract → load → export)  │
│  main_ceps.backup.yml       (pg_dump quotidien)              │
└──────────────────────────────────────────────────────────────┘

┌─ src/ceps/ ───────────────────────────────────────────────┐
│  injectionBDD.py     (DAG Prefect : extraction/validation)    │
│  init_db.py          (création du schéma CEPS)               │
│  backup_db.py        (pg_dump 18)                            │
│  config.py           (charge DB_* et AZURE_* depuis l'env)  │
└──────────────────────────────────────────────────────────────┘

┌─ sql/ ────────────────────────────────────────────────────────┐
│  schema_ceps_clean.sql (schéma : tables, partitions, vues)   │
└──────────────────────────────────────────────────────────────┘

┌─ config/ ─────────────────────────────────────────────────────┐
│  application.yaml    (configuration Kestra)                   │
└──────────────────────────────────────────────────────────────┘
```

Les **services** s'exécutent en continu (voir [Exploitation](#exploitation--disponibilité)). Les **task runners** (image `ceps-pipeline:latest`) sont des conteneurs éphémères créés à chaque exécution de flow, puis détruits.

## Contenu

**Infrastructure :**
- `docker-compose.yml` : 3 services (PostgreSQL Kestra, PostgreSQL CEPS, Kestra)
- `Dockerfile` : image d'environnement des task runners (dépendances Python + `pg_dump` 18)
- `config/application.yaml` : configuration Kestra (KV store, authentification, surveillance des flows)

**Flows d'orchestration :**
- `flows/main_ceps.init_db.yml` : initialisation de la base (déclenchement manuel)
- `flows/main_ceps.injection.yml` : ELT principal (schedule quotidien, Europe/Paris)
- `flows/main_ceps.backup.yml` : sauvegarde `pg_dump` (schedule quotidien, Europe/Paris)

**Scripts Python :**
- `src/ceps/injectionBDD.py` : pipeline Prefect (ELT complet)
- `src/ceps/init_db.py` : création du schéma CEPS
- `src/ceps/backup_db.py` : sauvegarde PostgreSQL
- `src/ceps/config.py` : chargement de la configuration depuis l'environnement
- `sql/schema_ceps_clean.sql` : schéma, partitions, vues, procédures

**Configuration :**
- `requirements.txt` : dépendances Python (prefect, pydantic, lxml, psycopg, azure-storage-blob, etc.)

**Qualité & contribution :**
- `CONTRIBUTING.md` : conventions de branches, de commits et d'hygiène du dépôt (à lire avant toute modification)
- `.pre-commit-config.yaml` : hooks de qualité (Ruff format/lint, détection de clés privées)
- `.editorconfig` : règles d'édition partagées entre IDE
- `CHANGELOG.md` : journal des évolutions notables
- `ops/` : scripts d'exploitation (ex. `importer_test.ps1` — import de test ciblé, hors Kestra)
- `tests/` : tests automatisés (`pytest`)
- `docs/` : documentation technique détaillée

## Prérequis

- **Docker Engine** + **Docker Compose v2**
- **Accès Azure Storage** : lecture du conteneur Blob Storage CEPS (connection string + SAS token)
- Un client SQL (DBeaver, psql…) pour l'administration de la base, *optionnel*

## Déploiement

> **Deux niveaux de configuration distincts :**
> - **`.env`** (fichier, **non versionné**) — secrets d'**infrastructure** lus par `docker-compose.yml` et `application.yaml` au démarrage des services : mots de passe des bases, identifiants de l'UI Kestra. Requis **avant** `docker compose up`.
> - **KV Store Kestra** (étape 4) — paramètres du **pipeline** lus par les flows à l'exécution : base CEPS cible, accès Azure, export, alertes.

### 1. Configurer les secrets d'infrastructure (`.env`)

Copier le modèle et renseigner des valeurs fortes :

```bash
cd <repertoire-de-deploiement>
cp .env.example .env
# éditer .env : POSTGRES_CEPS_*, KESTRA_DB_*, KESTRA_BASIC_AUTH_*
```

`.env` est ignoré par Git (cf. `.gitignore`) : les secrets ne sont jamais versionnés.

### 2. Démarrer les services

```bash
docker compose up -d
```

Services démarrés (images **pinnées** pour la reproductibilité : Kestra par digest, PostgreSQL par version) :
- **postgres** — métadonnées Kestra + KV store
- **postgres-ceps** — base opérationnelle CEPS
- **kestra** — orchestrateur (UI + API)

Vérifier l'état (les 3 doivent passer `healthy`) :
```bash
docker compose ps
docker compose logs kestra | tail -50   # attendre "Application ready"
```

L'accès à l'UI/API se fait via `<KESTRA_URL>`, authentifié par les identifiants `KESTRA_BASIC_AUTH_*` du `.env`. En production, exposez Kestra derrière un reverse proxy (TLS) ; les ports internes des services ne doivent pas être exposés publiquement.

### 3. Construire l'image des task runners

Les flows exécutent leurs scripts Python dans l'image `ceps-pipeline:latest`, qui contient les dépendances pré-installées (Python + `pg_dump` 18). Cela évite de réinstaller les paquets à chaque exécution (démarrage réduit de ~25-30 s à quelques secondes).

```bash
docker build -t ceps-pipeline:latest .
```

> **Déploiement mono-hôte** : Kestra exécute ses task runners via le socket Docker de l'hôte ; l'image construite localement est immédiatement disponible — aucun registry requis (les flows utilisent `pullPolicy: IF_NOT_PRESENT`).
>
> **Déploiement multi-nœuds / cluster** : publier l'image sur un registry (Azure Container Registry, Docker Hub, GitLab Registry…), puis remplacer `ceps-pipeline:latest` par l'URL du registry (ex. `<registry>/ceps-pipeline:<tag>`) dans les flows, avec `pullPolicy: ALWAYS`.
>
> À reconstruire **uniquement** si `requirements.txt` ou le `Dockerfile` change — voir [Maintenance](#image-vs-scripts--quand-reconstruire-).

### 4. Configurer les variables du pipeline (KV Store Kestra)

Les paramètres du pipeline résident dans le **KV Store** Kestra (UI → Settings → KV Store, ou via l'API). Les flows les lisent via `{{ kv('...') }}`. À distinguer du `.env` (étape 1), qui porte les secrets d'infrastructure.

**Obligatoires :**
```
DB_SERVER                        = postgres-ceps          # nom de service réseau de la base CEPS
DB_PORT                          = 5432                   # port interne PostgreSQL
DB_NAME                          = <nom_base>
DB_USER                          = <utilisateur>
DB_PASSWORD                      = <mot_de_passe>
AZURE_STORAGE_CONNECTION_STRING  = <connection_string_azure>
AZURE_CONTAINER_NAME             = <nom_conteneur_blob>
CEPS_FTP_HOST                    = <hote_sftp_source>     # serveur SFTP des fichiers CEPS quotidiens
CEPS_FTP_PORT                    = 2222                   # port SSH du serveur source
CEPS_FTP_USER                    = <utilisateur_sftp>
```

**Authentification SFTP — au choix** (clé recommandée) :
```
# Par CLÉ privée : coller le CONTENU de la clé OpenSSH (convertie depuis le .ppk, voir note).
# Le flow l'écrit dans le runner via inputFiles et pose CEPS_FTP_KEY_PATH automatiquement.
CEPS_FTP_KEY            = <contenu de la clé OpenSSH, -----BEGIN OPENSSH PRIVATE KEY----- …>
CEPS_FTP_KEY_PASSPHRASE = <passphrase_de_la_cle>   # vide si la clé n'en a pas
# — OU — par mot de passe (utilisé seulement si aucune clé n'est fournie)
CEPS_FTP_PASSPHRASE     = <mot_de_passe_sftp>
```

**Optionnels :**
```
CEPS_FTP_REMOTE_DIR  = ../fichier-prix-medicament/quotidien/   # répertoire distant (relatif au home SFTP)
CEPS_FTP_PATTERN     = CEPS_QUOTIDIEN_                          # préfixe des fichiers à récupérer (.xml exigé)
AZURE_SOURCE_PREFIX  = (vide = tout le conteneur ; ou un préfixe, ex. "2026/06/" pour un mois,
                        ou un chemin complet pour un seul fichier)
EXPORT_FORMAT          = csv          # vide = export désactivé
EXPORT_LOCAL_DIR       = /exports     # chemin de sortie dans le conteneur du task runner
AZURE_EXPORT_CONTAINER = <conteneur>  # conteneur Azure DÉDIÉ où déposer le ZIP d'export
AZURE_EXPORT_PREFIX    = (vide ou préfixe dans le conteneur d'export, ex. "exports/")
AZURE_BACKUP_CONTAINER = <conteneur>  # conteneur Azure où déposer les dumps pg_dump (flow backup)
AZURE_BACKUP_PREFIX    = (vide ou préfixe dans le conteneur de backup, ex. "ceps/")
TEAMS_WEBHOOK_URL    = <webhook>    # webhook Teams Workflows / Power Automate (alertes d'échec)
KESTRA_BASE_URL      = <KESTRA_URL> # base des liens « Voir l'exécution » dans les alertes Teams
PUSHGATEWAY_URL      = <url>        # endpoint Prometheus Pushgateway (métriques)
```

> **Source SFTP** : le conteneur du task runner doit pouvoir joindre `CEPS_FTP_HOST` sur le port `CEPS_FTP_PORT` (sortie SSH). Si `CEPS_FTP_HOST` est laissé vide, l'étape de récupération est ignorée et le pipeline traite les fichiers déjà présents dans Azure.
>
> **Clé SFTP** : `paramiko` ne lit pas le format PuTTY `.ppk`. Convertir la clé en OpenSSH une fois (`puttygen cle.ppk -O private-openssh -o cle`), puis coller son **contenu** dans la clé KV `CEPS_FTP_KEY`. Le flow `ceps/injection` écrit ce contenu dans un fichier `cp_isipharm.key` du runner (via `inputFiles`) et pointe `CEPS_FTP_KEY_PATH` dessus automatiquement — ne pas définir `CEPS_FTP_KEY_PATH` dans le KV. Ne jamais committer la clé dans le dépôt.
>
> **`KESTRA_BASE_URL`** sert uniquement à construire le lien cliquable des alertes Teams. Il doit valoir l'URL par laquelle les **destinataires** ouvrent Kestra dans leur navigateur (`<KESTRA_URL>`), et non une adresse locale au serveur.
>
> **Webhook Teams** : utiliser une URL **Power Automate / Workflows** (les connecteurs Office 365 / `MessageCard` sont en fin de vie chez Microsoft). Les alertes sont envoyées au format **Adaptive Card**.

### 5. Initialiser le schéma CEPS

Voir [Initialisation du schéma](#initialisation-du-schéma-ceps).

### 6. Vérifier avec une exécution de test

UI Kestra → Flows → `ceps/injection` → **Execute**. Les CSV apparaissent dans `./exports/` une fois le flow terminé.

## Initialisation du schéma CEPS

### Via Kestra (recommandé)

1. Vérifier que les services sont démarrés : `docker compose ps`
2. UI Kestra (`<KESTRA_URL>`) → Flows → `ceps/init_db` → **Execute**
3. *(optionnel)* régler l'input **`force`** sur **`oui`** dans le formulaire d'exécution pour **recréer le schéma de zéro** (`DROP SCHEMA ceps CASCADE` puis réapplication). ⚠️ **Destructif** — efface toutes les données du schéma `ceps`.
4. Attendre la fin (quelques secondes)

Le flow est **idempotent par sécurité** : avec `force` sur `non` (défaut), si le schéma `ceps` existe déjà, il n'est pas réappliqué.

> **Note (Docker Desktop / Windows)** : Kestra ne détecte pas automatiquement les modifications des fichiers de `./flows` (les événements inotify ne traversent pas le montage Windows). Après avoir édité un flow, recharger via `docker compose restart kestra`.

### Via ligne de commande

```bash
docker compose exec -T postgres-ceps \
  psql -U <utilisateur> -d <nom_base> < sql/schema_ceps_clean.sql
```

### Via un client SQL (DBeaver, etc.)

1. Se connecter à la base CEPS (hôte/port selon l'exposition configurée dans `docker-compose.yml`, identifiants des KV)
2. Exécuter le contenu de `sql/schema_ceps_clean.sql`

**Objets créés :**
- Tables métier : `ceps.produit`, `ceps.tarif`
- Staging : `ceps.stg_produit`, `ceps.stg_tarif`
- Historique (partitionné par année) : `ceps.produit_historique`, `ceps.tarif_historique`
- Rejets (DLQ) : `ceps.rejetintegration`
- Quarantaine : `ceps.quarantaine_cip`
- Procédures : `prc_maintenance_partitions()`, `prc_reconcilier_staging()`, `purgedonneesanciennes()`
- Vues : `v_tarifs_actuels`, `v_etat_pipeline_global`, etc.

## Exécution du pipeline

### Via Kestra (recommandé)

1. UI Kestra (`<KESTRA_URL>`) → Flows → `ceps/injection` → **Execute**
2. Suivre l'exécution en temps réel
3. Les CSV générés apparaissent dans `./exports/` après l'étape d'export

Le flow s'exécute aussi **automatiquement** selon son schedule (quotidien, Europe/Paris).

### Via ligne de commande

```bash
docker compose exec kestra python /app/src/ceps/injectionBDD.py
```

### Backfill historique (réimport complet)

Pour réintégrer tout l'historique CEPS (ex. depuis 2018) :

1. **`AZURE_SOURCE_PREFIX`** (KV) : le **vider** (= tout le conteneur source) ou le réduire à un préfixe large (ex. `2018/`). Réglé sur un seul fichier, le run ne traite que celui-ci.
2. La tâche `run_injection` a un `timeout` de **`PT12H`** dimensionné pour ce volume (les runs quotidiens, eux, finissent en minutes).
3. Le conteneur Azure d'export (`AZURE_EXPORT_CONTAINER`) doit **exister** au préalable, sinon l'export final échoue.
4. Recharger Kestra après toute modification d'un flow : `docker compose restart kestra`.

Le traitement est **idempotent** (fichiers déjà intégrés ignorés) et **chronologique** (tri par nom de fichier) : on peut relancer sans risque et procéder **par lots** (`AZURE_SOURCE_PREFIX=2018/`, puis `2019/`…) pour de très gros volumes. Après un premier lot ancien, vérifier les rejets éventuels :

```sql
SELECT code_erreur, count(*) FROM ceps.rejetintegration GROUP BY 1 ORDER BY 2 DESC;
```

## Sauvegarde de la base

### Via Kestra (schedule quotidien)

Le flow `ceps/backup` s'exécute automatiquement **chaque jour (Europe/Paris)**. Déclenchement manuel : UI Kestra → Flows → `ceps/backup` → **Execute**.

Le flow exécute `pg_dump` dans un **conteneur éphémère**, puis dépose le dump compressé dans **Azure Blob Storage** — conteneur `AZURE_BACKUP_CONTAINER` (sous `AZURE_BACKUP_PREFIX`), cf. [étape 4](#4-configurer-les-variables-du-pipeline-kv-store-kestra). C'est la persistance de référence : le système de fichiers du conteneur est détruit en fin de tâche.

> **Important :** si `AZURE_BACKUP_CONTAINER` n'est pas défini, le dump est écrit en local dans le conteneur éphémère puis **perdu** (un avertissement est logué). Toujours configurer un conteneur Azure pour le backup orchestré.

### Commande manuelle

```bash
docker compose exec -T postgres-ceps pg_dump \
  -U <utilisateur> -d <nom_base> --format=custom --compress=9 \
  > ./backups/ceps_$(date +%Y%m%d_%H%M%S).dump
```

### Restauration

```bash
# Depuis un dump custom (.dump)
docker compose exec -T postgres-ceps pg_restore \
  -U <utilisateur> -d <nom_base> --clean < ./backups/<fichier>.dump

# Depuis un export SQL (.sql)
docker compose exec -T postgres-ceps \
  psql -U <utilisateur> -d <nom_base> < ./backups/<fichier>.sql
```

Le dossier `./backups/` n'est pas versionné (cf. `.gitignore`). En production, externalisez les sauvegardes (stockage objet, rétention).

## Flows Kestra

Le dossier `flows/` contient 3 flows orchestrant les scripts Python. Chaque flow stage les scripts (`stage_scripts`), puis les exécute dans un conteneur `ceps-pipeline:latest`.

### `ceps/init_db`
- **Rôle :** initialiser le schéma `ceps`.
- **Déclenchement :** manuel.
- **Paramètre (input) :** `force` (`non`/`oui`, défaut `non`) — `oui` recrée le schéma de zéro (`init_db.py --force` = `DROP SCHEMA ceps CASCADE`). ⚠️ destructif.
- **Concurrence :** une seule exécution à la fois (`CANCEL`).

### `ceps/injection`
- **Rôle :** ELT complet (récupération SFTP → Azure → validation → chargement staging → réconciliation → export CSV consolidé déposé dans le conteneur Azure d'export).
- **Déclenchement :** schedule quotidien (Europe/Paris) + manuel.
- **Paramètres (KV) :** `AZURE_SOURCE_PREFIX`, `EXPORT_FORMAT`, `EXPORT_LOCAL_DIR`, `AZURE_EXPORT_CONTAINER`.
- **Concurrence :** une seule exécution à la fois (`CANCEL`) — évite qu'un backfill encore en cours soit percuté par le schedule de 3h (aucune perte : fichiers SFTP non supprimés).

### `ceps/backup`
- **Rôle :** sauvegarde complète via `pg_dump`, déposée dans Azure Blob Storage (persistance hors-site).
- **Déclenchement :** schedule quotidien (Europe/Paris) + manuel.
- **Paramètres (KV) :** `AZURE_BACKUP_CONTAINER`, `AZURE_BACKUP_PREFIX`.

### Mise à jour des flows

Les flows sont chargés depuis le dossier `/flows` (monté depuis `./flows`) au démarrage de Kestra.

> **Docker Desktop / Windows** : la détection automatique des modifications de fichiers **ne fonctionne pas** (les événements inotify ne traversent pas le montage Windows → VM). Après avoir édité un `.yml`, recharger Kestra :
>
> ```bash
> docker compose restart kestra
> ```
>
> Sur un hôte **Linux**, la surveillance de `/flows` recharge les modifications automatiquement.

## Architecture ELT — Détails

Architecture **ELT** (Extract → Load → Transform), traitée **fichier par fichier**.

### 0. Ingestion SFTP → Azure (Prefect)

```
Serveur SFTP source (../fichier-prix-medicament/quotidien/, port 2222)
    ↓ (listdir → filtre CEPS_QUOTIDIEN_*.xml → download en mémoire)
Azure Blob Storage (dépôt sous YYYY/MM/<nom>, dédup par nom + taille)
```

- Récupération des fichiers CEPS quotidiens sur le SFTP (`paramiko`), sans suppression côté source
- Dépôt dans le conteneur Azure uniquement si le blob est absent ou de taille différente
- Étape ignorée si `CEPS_FTP_HOST` est vide (le pipeline travaille alors sur l'existant Azure)

### 1. Extraction & Validation (Prefect)

```
Azure Blob Storage
    ↓ (list_blobs → download → lxml.iterparse)
Extraction en streaming (empreinte mémoire constante)
    ↓
Validation Pydantic (ProduitSchema, TarifSchema)
    ├─ Valides   → accumulation en mémoire
    └─ Invalides → Dead Letter Queue (ceps.rejetintegration)
```

- Lecture en streaming du XML (pas de chargement de l'arborescence complète)
- Extraction : CIP, prix (ppf, ppttc), taux, TFR, tarif ajusté, honoraire, motif, ref_jo
- Parsing des blocs `<decisions>` pour les tarifs futurs
- Validation par enregistrement (erreurs non bloquantes → DLQ)

### 2. Chargement en Staging (PostgreSQL)

```
Dictionnaires en mémoire
    ↓ (COPY binaire)
ceps.stg_produit, ceps.stg_tarif (tables UNLOGGED)
    ↓
Création des index de staging
```

- `COPY` binaire PostgreSQL (haut débit)
- Tables de staging non loggées (volatiles, recréées à chaque run)
- Traçabilité du fichier dans `ceps.integrationfichier` (`idintegration`)

### 3. Réconciliation & Export (PostgreSQL + Prefect)

```
prc_reconcilier_staging()
    ├─ Historisation (produit/tarif_historique)
    ├─ MERGE → ceps.produit, ceps.tarif
    └─ TRUNCATE staging
         ↓
Export CSV du snapshot historique (37 mois)
    ├─ État courant  (ceps.tarif, colonnes complètes)
    ├─ Anciennes valeurs (ceps.tarif_historique, action_type='UPDATE')
    └─ Croisement avec ceps.produit (conditionnement, specifique)
         ↓
purgedonneesanciennes()  → purge > 37 mois (ceps.tarif_historique)
```

### Flux complet d'une exécution

```
0. task_recuperer_ftp_vers_azure()          → SFTP source → Azure Blob (YYYY/MM/)
   Pour chaque fichier Azure non encore intégré :
     1. task_extraire_et_valider(fichier)
     2. task_charger_staging(données validées) → INSERT integrationfichier, COPY staging
     3. task_reconcilier(f_ids)                → réconciliation + purge + fin_traitement
   Une fois TOUS les fichiers intégrés :
     4. task_export_ceps_zip_azure()           → Ceps.csv consolidé → ZIP → conteneur Azure
                                                  d'export   [si EXPORT_FORMAT='csv']
```

**Points clés :**
- L'export se fait **après** réconciliation de tous les fichiers (données présentes dans `tarif`/`tarif_historique`)
- Un **seul** `Ceps.csv` consolidé par exécution, compressé en `Ceps_AAAAMMJJ.zip`
- Le ZIP est **conservé en local** (`EXPORT_LOCAL_DIR`) **et déposé dans le conteneur Azure dédié** (`AZURE_EXPORT_CONTAINER`)
- Le CSV est un **snapshot de l'historique complet** borné à 37 mois, pas un delta du jour
- La purge s'exécute une fois par exécution (dans `task_reconcilier`)

## Export CSV — Format CEPS

Le CSV exporte le **snapshot de l'historique de la base** au format CEPS officiel, borné à **37 mois**.

**11 colonnes (séparées par `;`, fins de ligne CRLF, UTF-8 sans BOM) :**

| # | Nom | Source | Description |
|---|-----|--------|-------------|
| 1 | codecip13 | tarif/tarif_historique | Code CIP du médicament |
| 2 | type | (calculé) | PrixTtc \| BaseRemboursement \| TarifAjuste |
| 3 | date_opposabilité | tarif.date_opposabilite_ppttc ou date_effet_tarif_ajuste | Date d'opposabilité |
| 4 | valeur | tarif.ppttc/tfr/tarifajuste | Montant (4 décimales) |
| 5 | honoraire | tarif.honoraire | Honoraire de dispensation (4 déc., vide pour l'historique) |
| 6 | conditionnement | produit.conditionnement | 1=Non / 2=Oui / vide |
| 7 | taux | tarif.tauxpriseencharge | Taux de remboursement (4 décimales) |
| 8 | motif | tarif.motif | Nature de la décision (vide pour l'historique) |
| 9 | ref_jo | tarif.ref_jo | Référence JO (vide pour l'historique) |
| 10 | istfr | (calculé) | 1 si TFR, 0 sinon |
| 11 | specifique | produit.specifique | 00=Non / 01=Oui / vide |

### Contenu — État courant + Historique

Le CSV **cumule** :

1. **État courant** (`ceps.tarif`) — colonnes complètes ; borné via `integrationfichier.dateintegration >= CURRENT_DATE - 37 months`.
2. **Anciennes valeurs remplacées** (`ceps.tarif_historique`, `action_type='UPDATE'`) — `honoraire`/`motif`/`ref_jo` à NULL (non historisés) ; borné via `date_modification >= CURRENT_DATE - 37 months`.

### Exemple

Un CIP modifié deux fois produit, dans un export, l'historique de ses valeurs :
```
3400933494186;PrixTtc;2025-01-15;10.5000;...  (ancienne, historique)
3400933494186;PrixTtc;2025-06-01;11.0000;...  (ancienne, historique)
3400933494186;PrixTtc;2026-06-16;11.5000;...  (courant)
```

## Gestion des erreurs

| Type d'erreur | Comportement | Récupération |
|---|---|---|
| **Parsing XML** | Fichier en erreur, non intégré → retenté au prochain run | Corriger le XML en amont |
| **Validation Pydantic** | Enregistrement rejeté → `ceps.rejetintegration` | Consulter les rejets, corriger la source |
| **Parsing `<decisions>`** | Enregistrement rejeté (non bloquant) | Consulter `ceps.rejetintegration` |
| **Chargement staging** | `COPY` échoue (rollback) → fichier non marqué | Vérifier contraintes, relancer |
| **Réconciliation SQL** | MERGE échoue (rollback) → `fin_traitement` non définie | Consulter les logs, relancer |
| **Purge données anciennes** | Avertissement logué (non bloquant) | Continue vers l'export |
| **Export CSV** | Fichier non généré (visible dans les logs) | Vérifier `EXPORT_FORMAT` / le dossier d'export |
| **Prometheus Pushgateway** | Non bloquant | Vérifier `PUSHGATEWAY_URL` |

**Statut d'intégration d'un fichier :**
- ✅ Succès : `integrationfichier.fin_traitement IS NOT NULL`
- ⏳ En cours : `fin_traitement IS NULL` et `debut_traitement IS NOT NULL`
- ❌ Échec : `debut_traitement IS NULL` ou absence de ligne

## Observabilité

### Alertes Teams (échecs)

Les échecs de flow déclenchent une **alerte Teams**, gérée au **niveau Kestra** via le bloc `errors:` présent dans les 3 flows (tâche `io.kestra.plugin.core.http.Request`).

- **1 alerte par exécution échouée** (pas de multiplication par les retries)
- Couvre **tous** les types d'échec, y compris hors Python (image, `stage_scripts`, timeout)
- Couvre les **3 flows**
- Format **Adaptive Card** (compatible webhook Power Automate / Workflows)
- **Bouton « 🔍 Voir l'exécution dans Kestra »** → logs complets + détail de l'erreur

**Configuration (KV) :** `TEAMS_WEBHOOK_URL` et `KESTRA_BASE_URL` (cf. [étape 4](#4-configurer-les-variables-du-pipeline-kv-store-kestra)). Si `TEAMS_WEBHOOK_URL` est absent, la tâche d'alerte ne poste rien (non bloquant).

**Obtenir le détail d'une erreur** depuis une alerte :
1. Cliquer sur **« 🔍 Voir l'exécution dans Kestra »**
2. Repérer la **tâche en rouge** (ex. `run_injection`)
3. Onglet **Logs** → stacktrace / erreur SQL complète

### Métriques Prometheus (optionnel)

Si `PUSHGATEWAY_URL` est défini, le pipeline expose :

```
ceps_job_duration_seconds    → durée totale du pipeline
ceps_job_status              → 1 = succès, 0 = échec
ceps_files_processed_total   → nombre de fichiers traités
ceps_records_prepared_total  → enregistrements extraits par type (produit, tarif)
ceps_records_rejected_total  → rejets par code d'erreur
```

Absent → métriques désactivées (non bloquant).

### Logs

```bash
docker compose logs -f kestra
```

Ou via l'UI Kestra : Flows → exécution → onglet **Logs**.

### Inspection des tables

```sql
SELECT * FROM ceps.v_etat_pipeline_global;   -- état global du pipeline
SELECT * FROM ceps.v_integrationfichier;     -- historique des intégrations
SELECT * FROM ceps.v_tarifs_actuels;         -- tarifs en vigueur (par CIP)
SELECT * FROM ceps.v_quarantaine_active;     -- CIP en quarantaine
SELECT idintegration, nomfichier, code_erreur, motif
  FROM ceps.rejetintegration LIMIT 20;       -- rejets (DLQ)
```

## Exploitation & disponibilité

Kestra est un **service permanent** : il doit rester disponible pour honorer les schedules (déclenchements quotidiens) et servir l'UI/API.

- **Redémarrage automatique** : les services déclarent une politique `restart` dans `docker-compose.yml` (redémarrage après crash ou reboot de l'hôte).
- **Arrêt gracieux** : Kestra laisse aux exécutions en cours le temps de se terminer avant l'arrêt.
- **Persistance** : l'historique, les schedules et le KV store sont stockés en base (PostgreSQL) → un redémarrage ne perd rien.
- **Conteneurs de tâches** : créés uniquement pendant une exécution, puis détruits (pas de consommation au repos).

En production, superviser la disponibilité de Kestra (et de la base) et, si nécessaire, configurer le rattrapage des schedules manqués en cas d'indisponibilité prolongée.

## Maintenance

### Image vs scripts : quand reconstruire ?

Deux composants évoluent à des rythmes différents :

```
┌─────────────────────────────────────┐
│  IMAGE  (ceps-pipeline:latest)       │   environnement — change RAREMENT
│  • Python • prefect/lxml/psycopg…    │
│  • pg_dump 18                        │
└─────────────────────────────────────┘
┌─────────────────────────────────────┐
│  SCRIPTS  (src/ceps/*.py)            │   code — change SOUVENT
│  • injectionBDD.py / init_db.py …    │
└─────────────────────────────────────┘
```

À chaque exécution, Kestra démarre un conteneur depuis l'image puis y **copie les scripts au dernier moment** (`stage_scripts`). Les scripts ne sont **pas** dans l'image → on les modifie sans la reconstruire.

| Modification | Reconstruire l'image ? |
|---|---|
| Un script `.py` (logique d'injection, export, SQL…) | ❌ Non — pris en compte au prochain run |
| `requirements.txt` (ajout/version d'une lib Python) | ✅ Oui |
| `Dockerfile` (ex. version de `pg_dump`) | ✅ Oui |

Reconstruction (cas ✅ uniquement) :
```bash
docker build -t ceps-pipeline:latest .
```

### Mettre à jour les images pinnées

Les images Kestra (par digest) et PostgreSQL (par version) sont **figées** dans `docker-compose.yml` pour la reproductibilité. Pour monter de version volontairement :

```bash
# Kestra : récupérer le tag voulu puis relever son digest
docker pull kestra/kestra:<tag>
docker image inspect kestra/kestra:<tag> --format '{{index .RepoDigests 0}}'
# reporter le digest obtenu dans docker-compose.yml (image: kestra/kestra@sha256:...)

# PostgreSQL : remplacer la version dans docker-compose.yml (image: postgres:<version>)

docker compose up -d   # applique la nouvelle version
```

> Tester une montée de version hors production d'abord. Pour PostgreSQL, un changement de **version majeure** nécessite une migration des données (pg_upgrade / dump-restore) — un simple changement de tag ne suffit pas.

### Opérations courantes (SQL)

```sql
-- Mettre un CIP en quarantaine
INSERT INTO ceps.quarantaine_cip (codecip13, motif)
VALUES ('<codecip13>', '<motif>');

-- Lever une quarantaine
UPDATE ceps.quarantaine_cip
SET date_fin = CURRENT_TIMESTAMP
WHERE codecip13 = '<codecip13>';

-- Nettoyer les rejets anciens
DELETE FROM ceps.rejetintegration
WHERE date_modification < CURRENT_DATE - INTERVAL '30 days';

-- Recréer les partitions d'historique (si besoin)
CALL ceps.prc_maintenance_partitions();
```

## Points d'attention

1. **Honoraire** : intégré au `ppttc` lors de la construction de la ligne tarif (la colonne `honoraire` en base est auxiliaire).
2. **Métadonnées** : `motif` et `ref_jo` peuvent être absents du fichier du jour mais présents dans le CSV (issus d'intégrations antérieures).
3. **Idempotence** : un fichier marqué `fin_traitement IS NOT NULL` n'est jamais retraité (même réexposé dans Azure).
4. **Fichiers invalides** : non marqués comme intégrés → retentés au prochain run.
5. **Fuseau horaire** : `TZ=Europe/Paris` appliqué aux conteneurs (horodatage cohérent).
6. **Alertes Teams** : centralisées au niveau Kestra (1 par échec) ; l'ancienne notification côté Python a été retirée (elle doublonnait à chaque retry).
7. **Secrets** : les identifiants vivent dans `.env` (non versionné). Lors d'un déploiement initial, **changer toutes les valeurs par défaut** et utiliser des mots de passe forts. Si des secrets ont déjà été versionnés par le passé, les considérer comme compromis et **les renouveler**.
8. **Reproductibilité** : images figées (Kestra par digest, PostgreSQL par version) — voir [Mettre à jour les images pinnées](#mettre-à-jour-les-images-pinnées).

## Dépannage

### Aucun CSV après une exécution
1. Vérifier `EXPORT_FORMAT=csv` (KV)
2. Vérifier le montage du dossier d'export dans `docker-compose.yml`
3. Consulter les logs du flow (UI → exécution → Logs)
4. Vérifier que le fichier source contient des `<presentation>` valides

### `ValueError: Le conteneur Azure '<nom>' est introuvable`
Le flow `injection` (export) ou `backup` échoue à la fin si le conteneur Azure de destination n'existe pas. L'injection/chargement a alors **réussi** ; seul le dépôt Azure a échoué.
1. Créer le conteneur dans le compte de stockage (portail Azure ou `az storage container create --name <nom> --connection-string "<...>"`) :
   - `AZURE_EXPORT_CONTAINER` pour l'export du flow `injection` ;
   - `AZURE_BACKUP_CONTAINER` pour le flow `backup`.
2. Vérifier que `AZURE_STORAGE_CONNECTION_STRING` (KV) a les droits d'écriture sur ce conteneur.

### Les données ne s'intègrent pas après une seconde exécution
Comportement normal : un fichier n'est intégré qu'une fois (`fin_traitement IS NOT NULL`). Pour rejouer un périmètre :
```sql
DELETE FROM ceps.integrationfichier WHERE referencefichier LIKE '<prefixe>%';
DELETE FROM ceps.rejetintegration
  WHERE idintegration NOT IN (SELECT idintegration FROM ceps.integrationfichier);
```
puis relancer le flow.

### Redémarrer les services
```bash
docker compose down
docker compose up -d
curl -sf "<KESTRA_URL>/ping"   # endpoint de liveness (sans authentification)
```

### La base CEPS refuse les connexions
```bash
docker compose logs postgres-ceps
docker compose exec postgres-ceps pg_isready
docker volume inspect <projet>_postgres-ceps-data
```
