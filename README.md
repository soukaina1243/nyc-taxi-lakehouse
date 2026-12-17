# NYC Taxi Lakehouse — Medallion (Delta Lake) avec Spark, MinIO et Airflow

Pipeline batch de bout en bout sur les données publiques **NYC TLC Yellow Taxi** (~3 M de trajets/mois, ~40 M sur 2024).
Architecture **medallion** (Bronze / Silver / Gold) en **Delta Lake** sur stockage objet S3-compatible (**MinIO**), traitée avec **PySpark**, orchestrée par **Airflow**, testée et vérifiée en **CI**.

```mermaid
flowchart LR
  TLC[(TLC Parquet<br/>CloudFront)] --> B[Bronze<br/>Delta, brut + métadonnées]
  B --> S[Silver<br/>validé, dédupliqué, enrichi]
  B -.rejets.-> Q[Quarantaine<br/>reject_reason]
  S --> G[Gold<br/>daily_zone_metrics<br/>hourly_demand]
  M[ops/run_metrics] -.mesures de chaque job.-> B & S & G
  A{{Airflow DAG<br/>backfill mensuel}} --> B
```

## Choix techniques
| Sujet | Choix | Pourquoi |
|---|---|---|
| Format | Delta Lake | ACID, `replaceWhere` → jobs **idempotents** par mois, Z-ORDER |
| Schéma Bronze | figé explicitement | le schéma TLC dérive d'un mois à l'autre (types, casse) |
| Qualité | règles Silver + **table de quarantaine** | rien n'est supprimé : chaque rejet a un `reject_reason` |
| Dédup | `trip_id` = sha256 des champs clés | |
| Observabilité | `ops/run_metrics` | durée, lignes in/out/rejetées de chaque run |
| Tests | fonctions de transformation pures + pytest | testables sans Delta/S3 |

## Lancer
```bash
make up                         # MinIO (:9001) + Airflow (:8080) + bucket créé par Terraform
docker compose logs airflow | grep -i password   # mot de passe admin Airflow
make run-month MONTH=2024-01    # un mois à la main, ou activer le DAG nyc_taxi_lakehouse (backfill 2024)
```
Airflow tourne en mode `standalone` et Spark en mode local dans le conteneur : suffisant pour un projet portfolio, pas pour la production.

Dev local sans Docker : `pip install -r requirements-dev.txt`, `make test`.

## Lire les métriques (source de tes chiffres CV)
```python
spark.read.format("delta").load("s3a://lakehouse/ops/run_metrics").orderBy("run_at").show(50, False)
```
Ajoute aussi le taux de rejet par `reject_reason` :
```python
(spark.read.format("delta").load("s3a://lakehouse/silver/yellow_trips_rejected")
      .groupBy("reject_reason").count().orderBy("count", ascending=False).show())
```

## Benchmark avant/après optimisation
1. Chronomètre une requête filtrée sur `PULocationID` (ex. `count` des trajets de la zone 132 = JFK) sur Silver.
2. `docker compose exec airflow python -m lakehouse.maintenance` (compaction + Z-ORDER).
3. Rechronomètre. Note les **deux** temps réels dans le README (la mesure compte plus que le gain).

## Pistes d'extension
- Great Expectations ou dbt tests sur Gold
- Terraform pour le bucket / l'infra cloud
- Streamlit ou Superset sur Gold

## Infrastructure as Code (Terraform)
Le stockage n'est pas créé à la main : il est géré par Terraform, dans deux environnements.

| Dossier | Cible | Ressources |
|---|---|---|
| `infra/terraform/local` | Silo/MinIO (Docker) | bucket `lakehouse` (provider `aminueza/minio`) |
| `infra/terraform/azure` | Azure ADLS Gen2 | groupe de ressources, compte de stockage (namespace hiérarchique, TLS 1.2, accès public désactivé), système de fichiers `lakehouse` |

```bash
make infra-local        # fait automatiquement par `make up`
make infra-azure        # après `az login` et création de terraform.tfvars (voir terraform.tfvars.example)
make destroy-azure
```
La CI exécute `terraform fmt -check` et `terraform validate` sur les deux modules (sans credentials).
Le state Terraform contient la clé du compte de stockage : il ne doit jamais être commité (`.gitignore`).
Limite connue : un seul writer Delta à la fois (`max_active_runs=1`).

