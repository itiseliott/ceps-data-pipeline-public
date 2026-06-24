# Changelog

Toutes les évolutions notables de ce projet sont consignées ici.
Format inspiré de [Keep a Changelog](https://keepachangelog.com/fr/1.1.0/),
versionnage [SemVer](https://semver.org/lang/fr/).

## [Non publié]

### Corrigé
- **Persistance des sauvegardes** : le flow `backup` exécutait `pg_dump` dans un
  conteneur éphémère sans montage ni `outputFiles`, donc le dump était perdu.
  `backup_db.py` dépose désormais le dump dans Azure Blob Storage
  (`AZURE_BACKUP_CONTAINER` / `AZURE_BACKUP_PREFIX`) ; variable morte `BACKUP_DIR`
  retirée du flow.
- **Seed DROM** : les données fixes de `ceps.drom_reglementation` (5 territoires)
  sont balisées comme seed à conserver et garanties présentes à chaque
  (ré)application du schéma (recréées de zéro par `init_db.py --force`). Validé
  de bout en bout sur `ceps_test`.

### Documentation
- `init_db.py` : la procédure d'exécution dans le docstring passe en commande
  **Docker** (image `ceps-pipeline:latest`) au lieu de `python init_db.py` direct,
  cohérente avec le contexte d'exécution réel (Kestra / conteneur).
- README : descriptions des flows `init_db` (input `force`) et `backup` (dépôt
  Azure) mises à jour ; section « Mise à jour des flows » corrigée (pas
  d'auto-reload sous Docker Desktop Windows) ; ajout d'une entrée de dépannage
  « conteneur Azure introuvable ».

### Modifié
- Refonte de l'arborescence du dépôt : code dans `src/ceps/`, schéma dans `sql/`,
  configuration Kestra dans `config/`, scripts d'exploitation dans `ops/`.
- Mise à jour des chemins dans `docker-compose.yml`, les flows Kestra et le README.
- Flow `ceps/injection` : `timeout` de la tâche `run_injection` porté de `PT30M`
  à `PT12H` pour permettre le traitement de tous les fichiers en une exécution
  (backfill historique). Les runs quotidiens ne sont pas impactés.

### Ajouté
- Flow `ceps/injection` : contrôle de concurrence (`CANCEL`, limite 1) — empêche
  deux exécutions simultanées (ex. backfill encore en cours au déclenchement du
  schedule de 3h) ; aucune perte de données (les fichiers SFTP ne sont pas supprimés).
- Flow `ceps/init_db` : input **`force`** (SELECT `non`/`oui`, défaut `non`) pour
  lancer `init_db.py --force` (recréation du schéma de zéro) depuis l'UI Kestra,
  sans modifier le flow. SELECT plutôt que BOOLEAN pour éviter le toggle tri-état
  (qui obligeait à passer par « oui » avant de pouvoir choisir « non »).
- `CONTRIBUTING.md` : conventions de branches, de commits et d'hygiène du dépôt.
- `.editorconfig`, `.pre-commit-config.yaml` (Ruff + détection de secrets).
- Dossiers `tests/` et `docs/`.

---

> Historique antérieur à la refonte : voir le tag `v0-pre-refonte` et le journal git.
