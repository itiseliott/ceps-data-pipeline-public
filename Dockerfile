# =============================================================================
# Image d'environnement pour les task runners Kestra du pipeline CEPS.
# =============================================================================
# Cette image contient UNIQUEMENT l'environnement d'exécution (dépendances
# Python + client PostgreSQL 18). Les scripts (injectionBDD.py, init_db.py,
# backup_db.py, config.py) ne sont PAS copiés ici : ils restent montés sur le
# conteneur Kestra (./scripts) et injectés à chaque tâche via `inputFiles`.
# Conséquence : modifier un script ne nécessite PAS de reconstruire l'image ;
# seul un changement de dépendance impose un rebuild.
#
# Build (depuis la racine du dépôt) :
#   docker build -t ceps-pipeline:latest .
#
# Comme Kestra exécute ses task runners via le socket Docker de l'hôte
# (cf. docker-compose.yml), l'image construite localement est immédiatement
# disponible — aucun push vers un registry n'est nécessaire en local.
# =============================================================================
FROM python:3.11-slim

# -----------------------------------------------------------------------------
# Client PostgreSQL 18 (pg_dump), requis par le flow backup. pg_dump doit être
# d'une version >= au serveur (PostgreSQL 18), d'où le dépôt officiel PGDG.
# -----------------------------------------------------------------------------
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends curl ca-certificates gnupg \
 && install -d /usr/share/postgresql-common/pgdg \
 && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc \
      -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
 && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt $(. /etc/os-release; echo $VERSION_CODENAME)-pgdg main" \
      > /etc/apt/sources.list.d/pgdg.list \
 && apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends postgresql-client-18 \
 && apt-get purge -y -qq gnupg \
 && apt-get autoremove -y -qq \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

# -----------------------------------------------------------------------------
# Dépendances Python. Figées dans l'image au moment du build : un tag d'image
# donné est donc reproductible, même si requirements.txt utilise des plages de
# versions. Les dépendances de test (pytest) ne sont pas installées au runtime.
# -----------------------------------------------------------------------------
COPY requirements.txt /tmp/requirements.txt
RUN grep -vE '^\s*(pytest|pytest-mock)\b' /tmp/requirements.txt > /tmp/runtime-requirements.txt \
 && pip install --no-cache-dir -q -r /tmp/runtime-requirements.txt \
 && rm /tmp/requirements.txt /tmp/runtime-requirements.txt

WORKDIR /workspace
