# skifer-duckdb

Connecteur [Skifer](https://github.com/morzu117/skifer) pour DuckDB.
**État : v0.1 — contrats implémentés** (exécution, catalogue, publication).

Le cœur compile le YAML une seule fois et rend le SQL DuckDB. Le connecteur utilise une
connexion, exécute ce SQL et renvoie la `DuckDBPyRelation` native, paresseuse : `.fetchall()`,
`.columns`, ou `.df()` avec les dépendances pandas de DuckDB. Il ne crée aucun DataFrame commun.

## Installation

Python 3.10+, `skifer[dialects]>=4.2.0`, DuckDB `>=1.5.6,<2` :

```bash
pip install skifer-duckdb
```

Tant que Skifer 4.2 n'est pas sur PyPI, installer le cœur depuis le worktree du Plan 46 :

```bash
cd /chemin/vers/skifer-duckdb
python3 -m venv .venv
.venv/bin/pip install -e "/chemin/vers/skifer[dialects]" "duckdb>=1.5.6,<2" "pytest>=7.0" "ruff>=0.1.0"
.venv/bin/pip install --no-deps -e ".[dev]"
```

Le worktree du Plan 46 déclare encore la version `4.1.0` malgré les contrats 4.2 présents.
L'installation locale utilise donc `--no-deps` pour le connecteur après installation explicite
des dépendances ; elle ne change aucune version. `pip check` signale ce décalage de métadonnées
attendu jusqu'au passage du cœur à 4.2. La contrainte distribuée reste `skifer[dialects]>=4.2.0`.

La CI installe temporairement Skifer depuis `git+https://github.com/morzu117/skifer@main`.
**Elle ne pourra être verte qu'après le merge du Plan 46 sur `main`.** Le commentaire
`TODO(release 4.2)` indique la ligne PyPI à réactiver lors de la publication.

DuckDB 2.0.1 échoue sur la référence figée : `round(2.675, 2)` renvoie `2.67` au lieu de `2.68`
sur Spark / DuckDB 1.5.6. La dépendance exclut 2.x ; aucun résultat ni tolérance n'est ajusté.

## Connecteur

```python
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer_duckdb import DuckDBConnector

parsed = parse_to_ir(parse_schema("""
tables: [{name: orders, alias: ord}]
aggregate:
  group_by: [country]
  measures: [[amount, revenue, sum]]
"""))

with DuckDBConnector() as connector:
    connector.write_table("orders", """
        SELECT * FROM (VALUES ('FR', 10), ('FR', 20), ('DE', 5)) AS t(country, amount)
    """, "overwrite")
    print(connector.report(parsed))
    result = connector.execute_schema(parsed)
    assert sorted(result.dataframe.fetchall()) == [("DE", 5), ("FR", 30)]
    print(result.statement_id, result.metadata)  # UUID local, {"dialect": "duckdb"}
    connector.publish_schema(parsed, "revenue_by_country", "overwrite")
    connector.create_or_replace_view("revenue_view", "SELECT * FROM revenue_by_country")
```

- `DuckDBConnector(path=":memory:", *, connection=None, default_schema="main", read_only=False)` :
  une instance, une connexion. `close()` ou `with` ferme une connexion créée par le connecteur ;
  une connexion fournie reste ouverte et appartient à l’appelant. Avec `connection=`, laisser
  `path` et `read_only` à leur valeur par défaut. Consommer les relations avant fermeture.
- `execute_sql(sql)` conserve l'API historique de Board. `execute_sql_with_metadata(sql)`
  renvoie un `ExecutionResult`. Le SQL brut est exécuté tel quel ; les instructions sans résultat
  peuvent renvoyer `None`, comme `connection.sql`.
- `resolve_fqn("orders")` donne `main.orders`. Deux ou trois parties restent inchangées ; noms
  vides, plus de trois parties, guillemets et backticks sont refusés. `table_exists` et `columns`
  interrogent le catalogue sans distinction de casse ; `columns()` lève `LookupError` avec le
  FQN résolu si la relation est absente.
- Les publications exigent exactement un SELECT (un `;` final est accepté). `overwrite` remplace ;
  `append` exige une table de base existante et les mêmes noms de colonnes (sans distinction de
  casse, sans doublons) et types exacts. L’insertion suit les noms, dans l’ordre de la table ;
  convertir explicitement les types dans le SELECT si nécessaire. Tout autre mode est refusé
  avant exécution. Créer les schémas nécessaires explicitement.
- `capability(key)` et `report(parsed)` délèguent à la matrice du cœur. `compile(parsed)` rend le
  dialecte DuckDB ; les capacités refusées lèvent `SqlCompilationError`. Les conditions restent
  visibles dans le rapport, sans devenir une promesse générale de parité.

## Couche sémantique

Dans `semantic_models/semantic_catalog.yaml` :

```yaml
models:
  - key: orders
    file: orders.yaml
    dimensions: [country]
    metrics: [revenue]
```

Dans `semantic_models/orders.yaml` :

```yaml
models:
  - key: orders
    name: orders
    table: main.orders
    dimensions:
      - {name: country, sql: country, type: string}
    metrics:
      - {name: revenue, sql: amount, type: sum}
```

```python
from pathlib import Path

from skifer.semantic.evidence import EvidencePolicy
from skifer.semantic.resolver import SemanticQuery
from skifer_duckdb import DuckDBConnector, semantic_engine

with DuckDBConnector() as connector:
    connector.write_table("orders", "SELECT 'FR' AS country, 30 AS amount", "overwrite")
    engine = semantic_engine(str(Path("semantic_models").resolve()), connector)
    result = engine.query_with_evidence(
        SemanticQuery("orders", metrics=["revenue"], group_by=["country"]),
        evidence_policy=EvidencePolicy(include_sql=True),
    )
    assert result.dataframe.fetchall() == [("FR", 30)]
    assert result.evidence.sql_dialect == "duckdb"
    print(result.evidence.to_dict(include_sql=True))
```

`semantic_engine(models_dir, connector=None, *, catalog=None, environment="DEV", config=None,
certification_store=None)` délègue à `SemanticEngine.from_backend(..., dialect="duckdb")`.
Utiliser un chemin absolu pour `models_dir` : le cœur résout les chemins relatifs depuis sa propre racine.
`catalog=None` conserve `main.orders` ; `catalog="memory"` donne `memory.main.orders` en mémoire.
Le catalogue est chargé au démarrage, les modèles à la demande. La certification et les règles
de divulgation des preuves restent dans le cœur. `import skifer_duckdb` ne charge pas la couche
sémantique. Passer un connecteur explicite en `with`, comme dans l’exemple, permet d’en gérer
la durée de vie.

## Limites

- Les relations sont paresseuses : une erreur d’exécution peut ne surgir qu’au `fetch`, comme
  avec un DataFrame Spark. Rien n’est figé entre l’appel et la lecture des résultats.
- Utiliser un connecteur par thread : une connexion DuckDB n’est pas partagée entre threads.
- `overwrite` utilise `CREATE OR REPLACE TABLE AS` : les contraintes, index et valeurs par défaut
  de la table remplacée ne sont pas conservés.
- Une publication rejoint la transaction déjà ouverte par l’appelant, qui conserve la
  responsabilité du COMMIT ou du ROLLBACK, y compris après une erreur. Sinon, le connecteur
  ouvre et termine sa propre transaction ; les tests vérifient qu’un append échouant à
  l’exécution sur une contrainte laisse la table inchangée et permet une écriture suivante.

## Périmètre

Aucune logique métier ni dispatch d'opérations par plateforme, aucune méthode
`filter` / `join` / `with_column`, aucun sandbox, aucune création implicite de schéma.
Les règles Python, le streaming et le cycle gouverné `PublicationCoordinator`
(staging, promotion, upsert) restent hors périmètre. Les limites de compilation et la matrice
pipeline appartiennent au cœur ; les tests sémantiques ne prétendent pas prouver la parité de
tout le vocabulaire du résolveur.

## Développement et parité

```bash
.venv/bin/pytest -q && .venv/bin/ruff check src/ tests/ scripts/
```

Les **23 cas** de `tests/fixtures/parity_reference.json` comparent l'exécution via le connecteur
aux lignes Spark DataFrame figées, avec la même normalisation que le cœur. Les tests ne dépendent
ni de Spark ni des tests du dépôt Skifer. Le JSON conserve le SHA source, les données (types
DuckDB inclus), les YAML, les colonnes et les lignes. Les nombres normalisés sont balisés dans
le JSON pour les distinguer des chaînes numériques ; voir [la provenance](tests/fixtures/README.md).
Les valeurs numériques sont comparées après quantification à `1e-9` (`int`, `float` et `Decimal`
confondus, comme dans le harnais du cœur), les dates en ISO et les lignes comme multi-ensemble :
l’ordre des lignes n’est pas prouvé. Les types et l’ordre des colonnes DuckDB sont épinglés contre
la référence figée, mais ne sont pas comparés aux types Spark. Le JSON enregistre aussi les
versions DuckDB et PySpark ; changer de version majeure DuckDB exige de régénérer et revoir la parité.

Pour régénérer la référence, utiliser la commande de la docstring de
[scripts/freeze_reference.py](scripts/freeze_reference.py) depuis le worktree Skifer et son venv
Spark. Le script réutilise `run_three_way` et vérifie les trois voies avant de figer le résultat
DataFrame. Un test rejoue aussi `orders_by_country.yaml` de l'exemple 26 via `execute_schema`.

Toute modification de `src/` s'accompagne d'un test et d'une entrée `[Unreleased]` dans le changelog.
La version du paquet est gérée par le mainteneur.

## Écosystème

- [skifer](https://github.com/morzu117/skifer) — langage, matrice et couche gouvernée
- [skifer-atlas](https://github.com/morzu117/skifer-atlas) — carte canonique des KPI
- [skifer-board](https://github.com/morzu117/skifer-board) — BI self-service

MIT — voir [LICENSE](LICENSE).
