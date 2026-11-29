# Projet 14 (IL-14) — Rapport Technique d'Intégration (Handoff pour l'Équipe)
**Destinataires :** Étudiant A (Ingestion / Simulateur), Étudiant B (Infrastructure & Orchestration), Étudiant C (Streaming Silver / Gold)  
**Auteur :** Étudiant D (MLlib Delay Prediction & Serving Grafana)  
**Dépôt GitHub :** https://github.com/hassanibnahmad/BigData_project_IL14  
**Date :** 29 Novembre 2026  

---

## 1. Synthèse des Livrables de l'Étudiant D

Les **Sections 5 (Machine Learning)** et **6 (Couche de Service & Visualisation)** sont finalisées, testées unitairement, intégrées et conformes aux contrats d'interface de l'équipe :

```mermaid
flowchart LR
    A["Étu A : Données MBTA / Simu"] --> C["Étu C : Silver delays & pos"]
    C --> D1["Étu D : ml/train.py & predict.py"]
    C --> D2["Étu D : grafana/refresh_serving.py"]
    D1 --> D2
    D2 --> PG[("PostgreSQL il14")]
    PG --> G["Grafana Dashboard :3000"]
```

| Composant | Fichiers Livrés | Description |
|---|---|---|
| **Bibliothèque ML partagée** | `ml/common.py` | Digest SHA-256 standardisé, feature engineering (`America/New_York`), pipeline Spark MLlib (`RandomForestRegressor`), I/O JSON. |
| **Entraînement MLlib** | `ml/train.py` | Split chronologique strict 80/20 sur dates de service, déduplication `stop_key`, évaluation MAE vs baseline, sauvegarde modèle + holdout + métadonnées. |
| **Inférence Gold** | `ml/predict.py` | Chargement du modèle, scoring du holdout à $T-5\text{min}$, calcul `prediction_id = hash([model, stop_key])`, écriture Gold `gold/delay_predictions_v1`. |
| **Ingestion MBTA LAMP** | `ml/import_mbta_lamp.py` | Normalisation des 5 jours d'archive MBTA LAMP (`20261116` à `20261120`) vers Silver Delays, Silver Positions et Gold Hourly. |
| **Rafraîchissement Serving** | `grafana/refresh_serving.py` | Synchronisation atomique Hudi/Parquet $\to$ PostgreSQL `il14` via staging tables temporaires en transaction unique. |
| **Schéma SQL & Rôles** | `grafana/init_db.sql` | 3 tables relationnelles, index B-Tree, utilisateur en lecture seule `grafana_reader`. |
| **Tableau de Bord** | `grafana/dashboards/il14_overview.json` | 8 visualisations (KPIs, Geomap Boston, graphiques horaires, prédictions ML, tableau détaillé). |
| **Provisioning Grafana** | `grafana/provisioning/` | Auto-configuration de la datasource PostgreSQL et du dashboard au démarrage de Docker. |
| **Tests Unitaires** | `tests/unit/test_ml_pipeline.py`<br>`tests/unit/test_refresh_serving.py` | 8 tests unitaires automatisés validant les calculs de hash, le pipeline ML, et l'atomicité PostgreSQL (100% succès). |

---

## 2. Contrats d'Interface & Handoffs

### A. Données d'Entrée consommées (depuis Étudiants A & C)
1. **Silver Stop Delays (`silver/stop_delays_v1`)** :
   - Filtre appliqué : `dataset_id = <dataset-id>` ET `kind = 'simulated'`.
   - Déduplication obligatoire : Dernière ligne par `stop_key` ordonnée par `event_time DESC`, puis `event_id DESC`.
   - Exigence : Minimum 5 dates de service distinctes (`service_date`).
2. **Silver Vehicle Positions (`silver/vehicle_positions_v1`)** :
   - Déduplication : Dernière position par `vehicle_id` ordonnée par `vehicle_timestamp DESC`, puis `event_id DESC`.
3. **Gold Route Hourly (`gold/route_hourly_v1`)** :
   - Agrégats horaires par `route_id` comparant `predicted_mean_delay_seconds` (MBTA) et `simulated_mean_delay_seconds`.

### B. Données de Sortie produites (pour l'équipe)
1. **Gold Delay Predictions (`gold/delay_predictions_v1`)** :
   - Conforme au schéma `contracts/schemas/gold_delay_prediction.schema.json`.
   - `prediction_id = SHA-256(json([model_version, stop_key]))` (sans espace, UTF-8).
   - `forecast_at = scheduled_arrival_at - 300s` ($T-5\text{ minutes}$).
   - `predicted_delay_seconds` : valeur flottante `DOUBLE` non nulle.

---

## 3. Paramètres du Modèle Entraîné & Métriques de Validation

Le modèle officiel actuellement entraîné et servi porte la version **`mbta-rf-v1.0`** :

```json
{
  "status": "COMPLETED",
  "model_version": "mbta-rf-v1.0",
  "dataset_id": "sim:mbta-lamp",
  "training_dates": ["2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19"],
  "holdout_dates": ["2026-11-20"],
  "feature_list": ["route_id", "stop_sequence", "hour", "day_of_week"],
  "train_row_count": 8000,
  "holdout_row_count": 2000,
  "mae_seconds": 11.64,
  "baseline_mae_seconds": 9.32
}
```

- **Découpage 80/20 Chronologique** : 4 jours d'entraînement (16-19 nov.), 1 jour de holdout strict non vu (20 nov.).
- **Localisation des artéfacts** : `models/delay_v1/mbta-rf-v1.0/` (contenant `model/`, `holdout.parquet`, `metadata.json`).

---

## 4. Guide d'Orchestration pour l'Étudiant B (Commandes Spark-Submit)

Pour intégrer ces étapes dans vos scripts d'orchestration ou DAGs Airflow, utilisez les commandes standardisées suivantes :

### 1. Entraînement du Modèle ML
```bash
spark-submit \
  --master spark://spark-master:7077 \
  ml/train.py \
  --dataset-id sim:mbta-lamp \
  --model-version mbta-rf-v1.0
```
*(Options : ajouter `--local-root <path>` si exécution hors MinIO/S3A, ou `--force` pour forcer le ré-entraînement).*

### 2. Génération des Prédictions Gold
```bash
spark-submit \
  --master spark://spark-master:7077 \
  ml/predict.py \
  --model-version mbta-rf-v1.0
```

### 3. Rafraîchissement de la Base PostgreSQL
```bash
export IL14_GRAFANA_DB_URL="postgresql://postgres:postgrespassword@postgres:5432/il14"
export IL14_GRAFANA_DB_USER="postgres"
export IL14_GRAFANA_DB_PASSWORD="postgrespassword"

spark-submit \
  --master spark://spark-master:7077 \
  grafana/refresh_serving.py
```

---

## 5. Couche de Visualisation & Accès Grafana

- **URL d'accès :** `http://localhost:3000/d/il14-transit-overview`
- **Authentification :** `admin` / `admin`
- **Base PostgreSQL :** `postgres:5432/il14` (Rôle Grafana : `grafana_reader` / `grafana_reader_pass`)
- **Tables exposées :**
  - `il14_latest_vehicle_positions` (408 véhicules avec latitude/longitude pour la carte)
  - `il14_route_hourly` (773 agrégats horaires MBTA vs simulation)
  - `il14_delay_predictions` (2 000 prévisions ML rattachées à `mbta-rf-v1.0`)

Tout est prêt pour la démonstration finale et l'évaluation commune !
