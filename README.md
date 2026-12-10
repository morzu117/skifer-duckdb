# skifer-duckdb

Connecteur [Skifer](https://github.com/morzu117/skifer) pour DuckDB.
**État : v0.1 — contrats implémentés** (exécution, catalogue, publication).

Le cœur compile le YAML une seule fois et rend le SQL DuckDB. Le connecteur utilise une
connexion, exécute ce SQL et renvoie la `DuckDBPyRelation` native, paresseuse : `.fetchall()`,
`.columns`, ou `.df()` avec les dépendances pandas de DuckDB. Il ne crée aucun DataFrame commun.

## Installation

Python 3.10+, `skifer-core[dialects]>=4.2.0,<5`, DuckDB `>=1.5.6,<3` :

DuckDB 2 demande Python 3.11 ou ultérieur. Sous Python 3.10, ce pin se résout donc vers
DuckDB 1.5.x.

```bash
pip install skifer-duckdb
```

Cette installation minimale apporte trois distributions de dépendances applicatives —
`skifer-core`, `PyYAML` et `sqlglot` — plus DuckDB. La couche sémantique est un extra explicite :

```bash
pip install 'skifer-duckdb[semantic]'
```

Sans cet extra, `semantic_engine(...)` indique cette commande d'installation. Tant que la
version publiant les points 47.10 à 47.12 n'est pas sur PyPI, installer le cœur et la couche
sémantique depuis leurs sous-projets du worktree Skifer :

```bash
cd /chemin/vers/skifer-duckdb
python3 -m venv .venv
.venv/bin/pip install "/chemin/vers/skifer/packaging/skifer-core[dialects]" \
  /chemin/vers/skifer/packaging/skifer "duckdb>=1.5.6,<3" "pytest>=7.0" "ruff>=0.1.0"
.venv/bin/pip install --no-deps -e ".[semantic,certified,dev]"
```

La seconde commande utilise `--no-deps` pour conserver les distributions locales installées par
la première, sans demander à `pip` de résoudre `skifer-core` sur PyPI. La borne basse `4.2.0` est
un marqueur provisoire, non résoluble depuis PyPI avant la publication de `skifer-core` contenant
47.10 à 47.12. Les commentaires
`TODO(plan47-47.14)` du manifeste et de la CI demandent au mainteneur de la remplacer par la
version qu'il choisira pour publier 47.10 à 47.12. La CI installe temporairement les distributions
`skifer-core` et `skifer` depuis leurs sous-projets sur `main` ; elle suppose donc le lot B mergé.

DuckDB 1.5.6 et 2.0.1 sont testés. `op:round` est **Conditional** : la parité est prouvée
sur `DECIMAL`, mais sur `DOUBLE`, DuckDB 2 arrondit la valeur binaire
(`ROUND(2.675::DOUBLE, 2) = 2.67`) quand Spark arrondit sa représentation décimale (`2.68`).
Les tests épinglent explicitement cette divergence sans l'absorber dans une tolérance générale.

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
    print(result.statement_id, result.metadata)  # None, {"dialect": "duckdb"}
    connector.publish_schema(parsed, "revenue_by_country", "overwrite")
    connector.create_or_replace_view("revenue_view", "SELECT * FROM revenue_by_country")
```

- `DuckDBConnector(path=":memory:", *, connection=None, default_schema="main", read_only=False)` :
  une instance, une connexion. `close()` ou `with` ferme une connexion créée par le connecteur ;
  une connexion fournie reste ouverte et appartient à l’appelant. Avec `connection=`, laisser
  `path` et `read_only` à leur valeur par défaut. Consommer les relations avant fermeture.
- `execute_sql(sql)` conserve l'API historique de Board. `execute_sql_with_metadata(sql)`
  renvoie un `ExecutionResult` avec `statement_id=None` : DuckDB ne fournit pas d'identifiant et
  le connecteur n'en fabrique pas. Le SQL brut est exécuté tel quel ; les instructions sans
  résultat peuvent renvoyer `None`, comme `connection.sql`. `fetch_rows(result, limit)` consomme
  au plus `limit` lignes de la relation native et les rend sous forme de dictionnaires. Sous
  DuckDB 2, les relations sont déclaratives et peuvent être réexécutées après `close()` ; le
  connecteur garantit surtout qu'aucun résultat interne de `execute()` ne bloque le travail suivant.
- `resolve_fqn("orders")` donne `main.orders`. Deux ou trois parties restent inchangées ; noms
  vides, plus de trois parties et tout caractère de citation (apostrophes, guillemets, backticks,
  crochets) sont refusés. `table_exists` et `columns` interrogent le catalogue sans distinction de
  casse ; `columns()` lève `LookupError` avec le FQN résolu si la relation est absente.
- Les publications exigent exactement un SELECT (un `;` final est accepté). `overwrite` remplace ;
  `append` exige une table de base existante et les mêmes noms de colonnes (sans distinction de
  casse, sans doublons) et types exacts. L’insertion suit les noms, dans l’ordre de la table ;
  convertir explicitement les types dans le SELECT si nécessaire. Tout autre mode est refusé
  avant exécution. Créer les schémas nécessaires explicitement.
- `report(parsed)`, `compile(parsed)`, `execute_schema(parsed)` et `publish_schema(...)` délèguent
  à l'orchestration partagée de `skifer.core.pipeline`. Une publication directe refuse un
  `data_product`, un sink autre que `delta` ou une matérialisation autre que `table` : la publication
  certifiée DuckDB dispose de son entrée gouvernée ci-dessous. `capability(key)` reste l'accès direct à la matrice. Les
  capacités refusées lèvent `SqlCompilationError` et les conditions restent visibles dans le
  rapport, sans devenir une promesse générale de parité.

## Certified publication

Installer `skifer-duckdb[certified]` avec les distributions skifer du plan 49.
Le publisher travaille sur un fichier DuckDB et une cible dans un schéma existant.

```python
from contextlib import closing
from uuid import uuid4

from skifer.observability.certified_publisher import publish_certified
from skifer_duckdb import DuckDBConnector
from skifer_duckdb.certified_publication import DuckDBCertifiedPublisher

with DuckDBConnector("warehouse.duckdb") as monitor, closing(DuckDBCertifiedPublisher(monitor)) as pub:
    result = publish_certified(parsed, target_fqn="main.orders", run_id=str(uuid4()),
                               publisher=pub, monitor=monitor, store=pub.store)
```

Le profil `PortablePublicationChecks` évalue `NullCheck` et `VolumeCheck` sur le staging
du run. Avec `atomic=True`, une connexion dédiée remplace la table et inscrit `PROMOTED`
dans la même transaction. Avec `concurrent_writers=True`, deux publishers du même processus
peuvent viser le même prédécesseur sur des connexions indépendantes. Le perdant reçoit
`ConcurrentPublicationConflict`. Après une panne du processus, un run validé peut reprendre
par `commit_validated(run, definition, expected_previous)` sur le fichier rouvert.

Le registre doit être un `DuckDBCertificationStore` du même fichier. Une transaction empruntée
active, un contrôle hors profil, un sink Delta ou une politique gouvernée incompatible entraîne
un refus avant staging. Le publisher gère `_skifer_staging`, `_skifer_quarantine` et
`_skifer_certification`. Une quarantaine conserve le snapshot et la dernière cible certifiée.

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
Il importe `skifer.semantic` seulement à l'appel et requiert `pip install
'skifer-duckdb[semantic]'`.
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
  responsabilité du COMMIT ou du ROLLBACK. DuckDB 2 marque une transaction explicite comme
  abortée après une erreur de binding : l'appelant doit alors faire `ROLLBACK`, que le connecteur
  n'effectue pas implicitement. Sinon, le connecteur ouvre et termine sa propre transaction ; les
  tests vérifient qu’un append échouant à l’exécution sur une contrainte laisse la table inchangée
  et permet une écriture suivante.

## Périmètre

Aucune logique métier ni dispatch d'opérations par plateforme, aucune méthode
`filter` / `join` / `with_column`, aucun sandbox, aucune création implicite de schéma cible.
Les règles Python, le streaming et les upserts restent hors périmètre. Les limites de compilation et la matrice
pipeline appartiennent au cœur ; les tests sémantiques ne prétendent pas prouver la parité de
tout le vocabulaire du résolveur.

## Développement et parité

```bash
.venv/bin/pytest -q && .venv/bin/ruff check src/ tests/ scripts/
```

Les **23 cas** de `tests/fixtures/parity_reference.json` comparent l'exécution via le connecteur
aux lignes Spark DataFrame figées, avec `skifer.testing.normalize`. Un test distinct prouve
`op:round` sur `DECIMAL(4,3)`. Les tests ne dépendent
ni de Spark ni des tests du dépôt Skifer. Le JSON conserve le SHA source, les données (types
DuckDB inclus), les YAML, les colonnes et les lignes. Les nombres normalisés sont balisés dans
le JSON pour les distinguer des chaînes numériques ; voir [la provenance](tests/fixtures/README.md).
Les valeurs numériques sont comparées après quantification à `1e-9` (`int`, `float` et `Decimal`
confondus, comme dans le harnais du cœur), les dates en ISO et les lignes comme multi-ensemble :
l’ordre des lignes n’est pas prouvé. Les types et l’ordre des colonnes DuckDB sont épinglés contre
la référence figée, mais ne sont pas comparés aux types Spark. Le JSON enregistre aussi les
versions DuckDB et PySpark. La référence a été produite sous DuckDB 1.5.6 et reste la vérité
Spark ; sous DuckDB 2, les deux motifs `round` sur `DOUBLE` sont ajustés explicitement vers `2.67`
et leur nombre est épinglé, tandis que tous les autres résultats restent comparés sans adaptation.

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
