# Contribuer au projet CEPS Engine

Ce document décrit les conventions de travail du dépôt. Elles s'appliquent à
**toute** modification, y compris en solo : elles garantissent un historique
lisible, une `main` toujours déployable et un dépôt propre.

---

## 1. Arborescence

```
ceps-engine/
├── src/ceps/        Code Python du pipeline (config, init_db, injectionBDD, backup_db)
├── sql/             Schéma PostgreSQL (tables, partitions, vues, procédures)
├── flows/           Flows d'orchestration Kestra (.yml)
├── config/          Configuration applicative (application.yaml Kestra)
├── ops/             Scripts d'exploitation (PowerShell, utilitaires)
├── tests/           Tests automatisés (pytest)
├── docs/            Documentation technique détaillée
├── Dockerfile       Image des task runners (conventionnellement à la racine)
├── docker-compose.yml
├── requirements.txt Dépendances Python (figées au build de l'image)
└── README.md        Vue d'ensemble + exploitation
```

**Règle** : un fichier va dans le dossier qui décrit son rôle. Pas de code à la racine.

---

## 2. Branches — une branche par sujet

`main` est **toujours déployable**. On **ne code jamais directement sur `main`**.

| Préfixe     | Usage                                              | Exemple                         |
| ----------- | -------------------------------------------------- | ------------------------------- |
| `feat/`     | Nouvelle fonctionnalité                            | `feat/export-drom`              |
| `fix/`      | Correction de bug                                  | `fix/tarif-point-in-time`       |
| `refacto/`  | Refonte sans changement de comportement            | `refacto/extraction-streaming`  |
| `chore/`    | Maintenance, outillage, dépendances                | `chore/bump-prefect`            |
| `docs/`     | Documentation seule                                | `docs/exploitation-backup`      |

**Cycle de vie d'une branche :**

```bash
git switch main && git pull
git switch -c feat/mon-sujet
# ... commits ...
git switch main && git merge --no-ff feat/mon-sujet   # garde la trace du regroupement
git push origin main
git branch -d feat/mon-sujet                            # on supprime la branche fusionnée
```

- Une branche = **un seul sujet**. Si le périmètre dérive, on ouvre une autre branche.
- On supprime la branche dès qu'elle est fusionnée (pas de branches mortes).
- Référence (source de vérité) : **Azure DevOps** (`origin`). GitHub est un miroir.

---

## 3. Commits — Conventional Commits

Format : `type(scope): description` — description en **impératif présent**, en français.

```
feat(export): ajouter l'export DROM par territoire d'outre-mer
fix(tarif): corriger le calcul point-in-time du TarifAjuste
chore(deps): monter prefect en 3.x
docs(readme): documenter la procédure de restauration
```

Types : `feat`, `fix`, `refacto`, `chore`, `docs`, `test`, `perf`.

- Un commit = un changement cohérent et qui compile/tourne.
- Le corps du message explique le **pourquoi** quand ce n'est pas évident.

---

## 4. Secrets & données — jamais dans le dépôt

- Les secrets vivent dans `.env` (local) et dans le **KV Store Kestra** (runtime). `.env` n'est **jamais** commité.
- `.env.example` est la **source de vérité** des variables attendues : à mettre à jour à chaque ajout de variable.
- Les clés privées SFTP/SSH (`*.key`, `*.ppk`, `*.pem`) restent locales et sont ignorées par git.
- Aucune donnée volumineuse dans le dépôt : `data/`, `exports/`, `backups/`, `fichiers_ceps/`, le binaire `kestra`, et le socle `src/ceps/CepsMetropole_*.csv` sont ignorés.

---

## 5. Qualité — `pre-commit`

Le dépôt fournit `.pre-commit-config.yaml` (format + lint Ruff, détection de
secrets/clés privées, hygiène de fichiers). Installation (une fois) :

```bash
pip install pre-commit
pre-commit install
```

Les hooks s'exécutent automatiquement à chaque `git commit` et bloquent un commit
non conforme. Pour tout relancer manuellement : `pre-commit run --all-files`.

---

## 6. Tests

Les tests vivent dans `tests/` et s'exécutent avec `pytest`. Toute correction de
bug devrait idéalement s'accompagner d'un test qui reproduit le cas.

```bash
pytest
```
