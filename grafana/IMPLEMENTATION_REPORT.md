# Rapport détaillé — Implémentation Student D MLlib et Grafana

**Dépôt :** `hassanibnahmad/BigData_project_IL14`
**Branche :** `hamzakun57-student-d-mllib-grafana-pipeline`
**État Git au moment de ce rapport :** changements Student D stagés dans l’index, sans nouveau commit. `HEAD` reste `9df57d0`.

## 1. Objet et périmètre

Ce rapport décrit le travail réalisé pour le pipeline MLlib Student D, la publication de prédictions Gold, l’alimentation PostgreSQL utilisée par Grafana, les dashboards et les tests associés.

Avant l’implémentation, les conventions du dépôt et les contrats suivants ont été examinés :

- `contracts/team/student-d/README.md` pour les livrables et critères d’acceptation Student D ;
- `contracts/team/data.md` pour les chemins Hudi, conventions temporelles et types logiques ;
- `contracts/team/schemas/silver_stop_delay.schema.json` et `contracts/team/schemas/gold_delay_prediction.schema.json` pour les champs du pipeline ML ;
- les contrats Silver de positions et Gold d’heures de route pour la couche de service Grafana ;
- `contracts/team/fixtures/README.md` et `contracts/team/fixtures/expected.json` pour les exemples attendus ;
- `spark/README.md`, `spark/storage.py` et `spark/processing.py` pour les conventions de session Spark, de lecture Hudi et de stockage.

Les nouveaux composants applicatifs sont restés dans `ml/` et `grafana/`; les ajouts connexes sont limités aux services PostgreSQL/Grafana dans `docker-compose.yml`, aux tests ciblés et à la proposition non appliquée `docs/proposals/student-d-observed-evaluation.md`. Les fichiers de contrat partagés déjà modifiés dans le worktree étaient présents avant cette extension et n’ont pas été édités dans cette étape. Aucun secret ni identifiant réel n’a été ajouté.

## 2. Flux d’ensemble

Le parcours livré est le suivant :

1. `ml/train.py` lit le snapshot Silver des délais d’arrêt ou, en mode optionnel, les arrivées historiques MBTA jointes au calendrier GTFS.
2. Il sélectionne un dataset de simulation, construit un jeu de données dédupliqué et répartit les dates de service en entraînement et holdout chronologiques.
3. Il entraîne et évalue un pipeline Spark MLlib, puis conserve modèle, métriques et lignes exactes du holdout dans un artefact versionné.
4. `ml/predict.py` recharge cet artefact et produit les prédictions de holdout dans le Gold Hudi.
5. `grafana/refresh_serving.py` lit les snapshots positions, heures de route, délais Silver et prédictions, puis dérive l’évaluation du holdout depuis les artefacts complets.
6. Le job prépare les cinq relations PostgreSQL dans des tables de staging et les remplace ensemble dans une transaction.
7. Grafana interroge uniquement PostgreSQL pour afficher positions, retards, ponctualité, prévisions, holdout observé/simulé et fraîcheur.

La fixture partagée couvre une seule date de service. Elle est utile pour vérifier les contrats et la couche de service, mais elle ne satisfait pas le minimum de cinq dates nécessaire à l’entraînement Student D.

## 3. Entraînement MLlib — `ml/train.py`

### 3.1 Lecture et sélection des lignes

Le script lit `silver/stop_delays_v1`, sous la racine `s3a://<IL14_BUCKET>/` fournie par la configuration Spark du dépôt. Le paramètre obligatoire `--dataset-id` sélectionne un dataset de la forme contractuelle `sim:<run-id>`. Le script refuse les identifiants qui ne correspondent pas à ce format.

Après sélection du dataset, seules les lignes ayant `kind = simulated` sont utilisées. Les estimations MBTA en direct (`kind = predicted`) ne sont donc pas mélangées aux données simulées du modèle.

### 3.2 Une observation par arrêt

Les mises à jour successives d’un même arrêt sont réduites à une seule ligne par `stop_key`. La fenêtre Spark trie d’abord `event_time` en ordre décroissant, puis `event_id` en ordre décroissant pour départager les événements ayant la même date/heure. Une seule ligne est conservée.

Cette règle est appliquée après le filtre du dataset et du type simulé. Le résultat ne contient donc ni d’autres runs de simulation ni des événements de prédiction live.

### 3.3 Variables du modèle

Les variables utilisées sont celles prévues par le contrat Student D :

| Variable | Construction |
|---|---|
| `route_id` | Identifiant de route conservé comme catégorie |
| `stop_sequence` | Séquence numérique de l’arrêt |
| `scheduled_local_hour` | Heure extraite de l’arrivée prévue convertie vers `America/New_York` |
| `scheduled_local_day_of_week` | Jour local de la semaine, avec lundi égal à 1 et dimanche égal à 7 |

La session Spark est configurée en UTC. Les variables locales sont dérivées explicitement de `scheduled_arrival_at`; cela évite de confondre l’heure UTC avec l’heure de service locale.

### 3.4 Découpage chronologique et prévention de fuite

Le script trie les dates de service distinctes présentes après filtrage et déduplication. Il refuse de continuer s’il y a moins de cinq dates. Le nombre de dates d’entraînement est calculé par `floor(0.8 × nombre de dates)`; toutes les dates restantes sont réservées au holdout. Par exemple :

- 5 dates distinctes : 4 dates d’entraînement et 1 date de holdout ;
- 6 dates distinctes : 4 dates d’entraînement et 2 dates de holdout.

Le script vérifie également qu’au moins une ligne est présente dans chaque côté du découpage. Les étapes de prétraitement — indexation et encodage de route — sont assemblées dans un pipeline MLlib ajusté uniquement sur les lignes d’entraînement. Les dates de holdout ne participent donc pas à leur ajustement.

### 3.5 Modèle et baseline

Le modèle utilise `RandomForestRegressor` avec les paramètres déterministes suivants :

- graine `42` ;
- `64` arbres ;
- profondeur maximale `8` ;
- colonne de label `delay_seconds` ;
- colonne de prédiction `predicted_delay_seconds`.

`StringIndexer` encode les routes, puis `OneHotEncoder` les traite comme des catégories sans leur imposer un ordre numérique artificiel. Les deux étapes déclarent `handleInvalid="keep"` afin de tolérer une route absente des données d’entraînement au moment d’une transformation.

La MAE du modèle est calculée sur le holdout. La baseline est une prédiction constante de zéro seconde, évaluée avec le même label et le même métrique. Les deux résultats sont exprimés en secondes. Les valeurs sont inscrites dans les métadonnées et imprimées à la fin d’un entraînement réussi. Aucun dataset de simulation de cinq jours n’était disponible dans Silver; un mode de backtest historique MBTA séparé a donc été ajouté et exécuté. Ses chiffres réels sont détaillés à la section 11, sans les confondre avec des résultats de simulation.

### 3.6 Artefact d’entraînement et reprise

Le paramètre `--model-version` est obligatoire. L’opérateur doit choisir une version unique pour un nouvel entraînement. Le répertoire final suit le contrat :

```text
s3a://<bucket>/models/delay_v1/<model_version>/
├── metadata.json
├── model/
└── test_rows/
```

`model/` contient le pipeline MLlib sérialisé. `test_rows/` contient les lignes exactes de holdout, leurs champs Silver contractuels et les variables dérivées nécessaires à la prédiction. `metadata.json` contient notamment :

- le statut et la version du format d’artefact ;
- la version du modèle et le `dataset_id` ;
- la date de création ;
- les listes de dates d’entraînement et de holdout ;
- les nombres de lignes utilisés de chaque côté ;
- les variables du modèle, l’algorithme et sa graine ;
- les deux MAE ;
- les chemins relatifs du modèle et des lignes de test.

Les données sont d’abord écrites sous un emplacement unique de staging, puis le répertoire est renommé vers le chemin final après écriture du modèle, du holdout et des métadonnées. Une version finale existante n’est pas écrasée : si elle est complète et correspond à la même version et au même dataset, le job la réutilise; si elle est incomplète ou appartient à un autre dataset, le job échoue explicitement.

## 4. Prédictions Gold — `ml/predict.py`

Le script prend `--model-version`, lit `metadata.json`, vérifie que l’artefact est complet et que les chemins attendus du modèle et des lignes de test sont présents. Il valide également la version et la liste des variables avant de charger le pipeline sérialisé et `test_rows/`.

Les prédictions sont faites uniquement sur les lignes de holdout conservées par l’entraînement. Cela rend les reprises indépendantes d’une nouvelle lecture ou d’un changement ultérieur de Silver. Les prédictions nulles ou non finies sont rejetées avant publication.

Pour chaque arrêt de holdout, le script construit les champs de Gold contractuels. `forecast_at` est `scheduled_arrival_at` moins cinq minutes. `computed_at` est l’heure UTC réelle du job, tronquée à la seconde. `prediction_id` est le SHA-256 du tableau JSON compact `[model_version, stop_key]`. L’expression Spark native `sha2(to_json(array(...)), 256)` évite de dépendre d’un UDF Python distribué et a été comparée dans un test au helper de hash contractuel.

Les lignes sont upsertées dans `gold/delay_predictions_v1`, avec `prediction_id` comme clé et `computed_at` comme champ d’ordonnancement. La publication d’une même version conserve ainsi des identifiants déterministes.

## 5. Rafraîchissement PostgreSQL — `grafana/refresh_serving.py`

### 5.1 Sources et relations de service

Le job actualise cinq relations :

| Relation PostgreSQL | Source Hudi | Traitement |
|---|---|---|
| `il14_latest_vehicle_positions` | `silver/vehicle_positions_v1` | Une position la plus récente par véhicule |
| `il14_route_hourly` | `gold/route_hourly_v1` | Toutes les lignes Gold |
| `il14_delay_predictions` | `gold/delay_predictions_v1` | Toutes les prédictions Gold |
| `il14_stop_delays` | `silver/stop_delays_v1` | Retards d’arrêt MBTA estimés et retards simulés |
| `il14_model_evaluation` | Artefact `models/delay_v1/<model_version>/test_rows` joint au Gold ML | Valeurs réelles observées/simulées comparées aux prédictions du même holdout |

Les colonnes projetées sont celles des contrats applicables; les colonnes internes Hudi ne sont pas publiées. L’évaluation est une relation de service PostgreSQL dérivée et ne crée pas de nouveau chemin Hudi ni de changement de schéma partagé. Pour chaque version présente dans Gold, le job exige un artefact `complete`, vérifie les lignes exactes du holdout, joint chaque arrêt par dataset et `stop_key`, et échoue si les comptes ne concordent pas. Les timestamps Spark sont convertis en `timestamptz` via `AT TIME ZONE 'UTC'`; les dates de service sont converties en `DATE`.

### 5.2 Absence initiale du Gold ML

Les tables positions et heures de route sont requises. Leur absence déclenche une erreur. En revanche, l’absence des chemins Hudi de délais Silver ou de prédictions Gold est autorisée : le job construit des DataFrames vides correspondant à leurs schémas. Les relations `il14_stop_delays`, `il14_delay_predictions` et `il14_model_evaluation` sont malgré tout créées et laissées vides jusqu’à la présence de leurs sources.

Si un chemin Gold ML existe mais n’est pas lisible ou contient une structure invalide, il n’est pas traité comme une table absente : l’erreur est propagée et le rafraîchissement ne remplace pas les relations de service.

### 5.3 Validation des snapshots

Le code vérifie la présence des champs attendus et les types Spark définis par les contrats. Il rejette notamment les valeurs nulles dans les colonnes obligatoires, les chaînes vides, les nombres non finis, des coordonnées GPS hors limites, des identifiants/datasets invalides, des séquences négatives et des agrégats dont le compte et la moyenne ne concordent pas avec les règles contractuelles.

Les positions sont ensuite dédupliquées par `vehicle_id`, en triant `vehicle_timestamp` puis `event_id` par ordre décroissant. Les tables horaires et ML sont exposées sans réduction additionnelle.

### 5.4 Staging et transaction

Chaque DataFrame non vide est écrit dans une table PostgreSQL de staging au nom unique. Les cinq tables finales sont ensuite créées si nécessaire et remplacées dans une seule transaction JDBC :

1. désactivation de l’autocommit ;
2. création conditionnelle des cinq relations finales avec leurs colonnes contractuelles ou dérivées ;
3. suppression des anciennes lignes de chacune des relations ;
4. insertion depuis chaque table de staging disponible, avec conversions de dates et timestamps ;
5. suppression des tables de staging dans la transaction ;
6. commit unique.

Si une instruction échoue, le job effectue un rollback et propage l’erreur. Une source vide ou optionnelle absente conduit à supprimer les anciennes lignes de la relation correspondante sans insertion. Les tables de staging sont écrites avant la transaction finale afin que Grafana continue de voir l’ancien jeu complet pendant cette phase.

## 6. Grafana et accès base de données

Les fichiers suivants ont été ajoutés :

- `grafana/provisioning/datasources/postgres.yml` provisionne le datasource PostgreSQL `il14-postgres` à l’aide de variables d’environnement pour l’hôte, la base, le login en lecture seule et son mot de passe ;
- `grafana/provisioning/dashboards/provider.yml` déclare le fournisseur de dashboards ;
- `grafana/dashboards/il14.json` définit le dashboard ;
- `grafana/README.md` documente les commandes, les variables de configuration et la séparation des comptes.

Le dashboard comporte sept panneaux provisionnés, avec filtres route, dataset, date de service et plage temporelle :

1. **Latest MBTA vehicle positions** : carte des positions Silver, route et véhicule.
2. **Hourly delay averages** et **Stops represented per hour** : séries et volumes distincts pour MBTA realtime et simulation.
3. **Model predictions on holdout** : prévisions par arrivée planifiée, distinguant le backtest historique des prédictions sur simulation.
4. **Punctuality within five minutes** : pourcentage des arrêts à ±300 secondes, avec des libellés distincts pour observation LAMP, simulation et estimation realtime.
5. **Observed holdout versus model prediction** : retards réels LAMP et simulés mis en regard de leurs prédictions sur le même holdout.
6. **Source freshness and stale-data alerts** : date de la dernière donnée, âge en secondes, seuil et état `OK`, `ALERT` ou `NO DATA`.

Les séries distinguent **MBTA realtime predicted delay**, **Simulated delay**, **Observed MBTA actual delay (LAMP holdout)**, **Model prediction on historical MBTA** et **Model prediction on simulation**. Le datasource interroge uniquement PostgreSQL, et non Hudi ou S3. Les indicateurs de fraîcheur sont des états visibles dans le dashboard; aucun routage de notification Grafana n’est configuré.

Le guide fournit les variables d’environnement et les privilèges SQL nécessaires au rôle PostgreSQL en lecture seule. Le compte Grafana est distinct du compte écrivain utilisé par le job de rafraîchissement. Le Compose ajoute PostgreSQL et Grafana, lie les ports à `127.0.0.1`, stocke leurs données sur des volumes et lit les secrets dans l’environnement local. Le rafraîchissement initial doit créer les relations avant l’octroi des privilèges `SELECT`. Aucun service Docker ni PostgreSQL/Grafana réel n’a été démarré dans cette validation.

## 7. Documentation et tests ajoutés

La documentation de démarrage, les variables Compose, les privilèges de lecture seule et la correspondance des colonnes de l’historique MBTA sont décrits dans `grafana/README.md`. La proposition de relation d’évaluation est conservée séparément dans `docs/proposals/student-d-observed-evaluation.md`; elle n’est pas appliquée au contrat partagé.

Deux fichiers de tests ciblés ont été ajoutés :

- `tests/unit/test_ml_pipeline.py` couvre notamment le split chronologique, le dédoublonnage, l’absence de fuite du label réel, le baseline zéro, les routes inconnues, le hash stable et le join historique avec colonnes configurables ;
- `tests/unit/test_grafana_serving.py` couvre l’alignement aux contrats, les sources optionnelles, la validation stricte, la comparaison holdout observée avec prédiction, les conversions SQL et le rollback transactionnel.

## 8. Validation effectuée

Les tests ciblés MLlib, Grafana et replay simulateur ont terminé avec :

```text
28 passed
```

Les vérifications complémentaires effectuées sont :

- compilation des modules Python et des tests avec `py_compile` ;
- parsing du dashboard JSON ;
- parsing des fichiers de provisioning YAML ;
- `git diff --check` sans erreur.

Les tests unitaires Spark ont tourné en loopback (`SPARK_LOCAL_IP=127.0.0.1`). En plus de ces tests, l’entraînement historique et l’upsert Gold ont été exécutés avec PySpark 3.5.9, Hadoop AWS 3.3.4 et le bundle Hudi 1.1.1. Le snapshot Gold a été relu et comparé au nombre de lignes de holdout conservées; les détails sont en section 11.

La suite complète `tests/unit` a aussi été lancée : 48 tests passent et un test préexistant échoue dans `simulator/stop_times.py::same_time`, où Python 3.10 ne parse pas un timestamp RFC3339 terminant par `Z` avec `datetime.fromisoformat`. Cette erreur est indépendante du nouveau replay GTFS; elle n’a pas été modifiée dans le cadre de ce travail.

## 9. Dépendances et validations encore nécessaires

Le backtest MBTA historique a été exécuté de bout en bout jusqu’à la vérification du snapshot Gold. Les vérifications d’intégration suivantes restent à faire; elles ne sont pas revendiquées comme exécutées :

- le nouveau replay GTFS doit encore être exécuté avec un snapshot complet et un broker Kafka accessible, puis le stream Spark `--source stops` doit traiter ces événements vers `silver/stop_delays_v1`; aucun run Kafka cinq jours n’a été possible dans cette session ;
- il faudra ensuite relancer l’entraînement Student D sur le `dataset_id=sim:<run-id>` ainsi produit; le backtest MBTA ci-dessous ne remplace pas ce dataset ;
- le Compose a été analysé syntaxiquement, mais aucun conteneur n’a été démarré. Il reste à exécuter le rafraîchissement avec un pilote JDBC PostgreSQL et une base `il14`, à accorder les privilèges du compte Grafana, puis à vérifier le rendu réel du dashboard ;
- les secrets MinIO ne figurent pas dans le dépôt; le `.env` local a été confirmé ignoré par Git. Comme ses identifiants ont été partagés dans la conversation, ils doivent être renouvelés.

Le modèle et ses prédictions historiques ont été lus/écrits sur MinIO avec Spark/Hudi; en revanche, le rafraîchissement PostgreSQL, l’affichage du dashboard dans une instance Grafana et les métriques d’un run de simulation réelle ne sont pas revendiqués.

## 10. État de la branche et fichiers livrés

Vérification du worktree : branche `hamzakun57-student-d-mllib-grafana-pipeline`, `HEAD` `9df57d0` (`Merge branch 'il14-stream'`). Aucun commit ni push n’a été créé pour cette tâche. Les modifications déjà présentes dans d’autres zones ont été laissées intactes. `git status --short` montrait l’état suivant au moment du contrôle; `A`/`M` en première colonne est l’index et la seconde colonne le worktree :

```text
 M contracts/team/data.md
 M contracts/team/schemas/gold_delay_prediction.schema.json
 M contracts/team/student-a/README.md
MM contracts/team/student-d/README.md
 M docker-compose.yml
AM grafana/IMPLEMENTATION_REPORT.md
AM grafana/README.md
AM grafana/dashboards/il14.json
AM grafana/provisioning/dashboards/provider.yml
A  grafana/provisioning/datasources/postgres.yml
AM grafana/refresh_serving.py
AM grafana/serving.py
AM ml/common.py
AM ml/predict.py
AM ml/train.py
 M spark/README.md
 M spark/stream.py
AM tests/unit/test_grafana_serving.py
AM tests/unit/test_ml_pipeline.py
?? docs/proposals/
?? ml/historical-columns.example.json
?? ml/historical.py
?? simulator/replay.py
?? tests/unit/test_simulator_replay.py
?? tests/unit/test_spark_stream.py
```

Le `.env` contenant la configuration MinIO est ignoré par Git (`git check-ignore .env`); aucune valeur de secret n’est reproduite ici.

Fichiers Student D présents dans le worktree :

- `ml/common.py`
- `ml/historical.py`
- `ml/train.py`
- `ml/predict.py`
- `grafana/serving.py`
- `grafana/refresh_serving.py`
- `grafana/provisioning/datasources/postgres.yml`
- `grafana/provisioning/dashboards/provider.yml`
- `grafana/dashboards/il14.json`
- `grafana/README.md`
- `grafana/IMPLEMENTATION_REPORT.md`
- `docker-compose.yml`
- `ml/historical-columns.example.json`
- `docs/proposals/student-d-observed-evaluation.md` (proposal only; not an applied contract change)
- `tests/unit/test_ml_pipeline.py`
- `tests/unit/test_grafana_serving.py`

Les autres fichiers déjà modifiés dans le worktree — contrats partagés, README d’autres étudiants, `spark/` et replay simulateur — ont été préservés; ils ne font pas partie des changements de cette extension Grafana.

## 11. Backtest historique MBTA exécuté

### 11.1 Sources et sémantique

Le dataset simulé contractuel n’était pas présent au chemin `silver/stop_delays_v1`. Pour utiliser les données fournies sans étiqueter des observations réelles comme simulées, un mode optionnel `--source mbta-history` a été ajouté. Le mode Silver simulé reste le mode par défaut.

Les six fichiers indiqués ont été récupérés localement dans `%TEMP%\il14-mbta-inputs`, hors du dépôt :

- `bus_vehicle_events/20261116.parquet`
- `bus_vehicle_events/20261117.parquet`
- `bus_vehicle_events/20261118.parquet`
- `bus_vehicle_events/20261119.parquet`
- `bus_vehicle_events/20261120.parquet`
- `gtfs_archive/2026/stop_times.parquet`

Le join utilise les événements ayant une arrivée réelle et associe chaque événement au stop-time GTFS correspondant par `trip_id`, `stop_id`, `stop_sequence` et plage d’activité GTFS. Le retard cible est l’arrivée réelle moins l’arrivée planifiée. Les temps GTFS après minuit sont convertis selon la convention de service basée sur midi local, sur la chronologie UTC, pour préserver le comportement lors des changements d’heure. Les lignes sont marquées `kind=observed` et le dataset est identifié comme `mbta-history:20261116-20261120`; ce n’est ni une donnée Silver simulée ni un flux live.

La transformation a produit **408 972 arrêts uniques**, après validation des arrêts, jointure GTFS et déduplication par `stop_key`. Les volumes par jour étaient :

| Date de service | Lignes retenues |
|---|---:|
| 2026-11-16 | 81 603 |
| 2026-11-17 | 82 141 |
| 2026-11-18 | 82 153 |
| 2026-11-19 | 81 365 |
| 2026-11-20 | 81 710 |

### 11.2 Découpage et résultats mesurés

Le run a utilisé la version `mbta-lamp-20261116-20-v1`. Le split est chronologique : les quatre premières dates, **2026-11-16 à 2026-11-19**, constituent l’entraînement (327 262 lignes); le **2026-11-20** est le holdout (81 710 lignes). Le prétraitement des routes a été ajusté uniquement sur l’entraînement. Les transformations acceptent les routes inconnues avec `handleInvalid="keep"`.

Résultats sauvegardés dans `metadata.json` :

| Mesure holdout | Valeur |
|---|---:|
| MAE RandomForest MLlib | 270,794 s |
| MAE baseline constante à zéro | 322,028 s |

L’écart est calculé uniquement sur la date de holdout; il ne constitue pas un score sur un dataset simulé. Le modèle a obtenu une MAE inférieure à la baseline zéro sur ces données historiques.

### 11.3 Artefact et publication Gold vérifiés

L’artefact complet a été vérifié à :

```text
s3a://il14/models/delay_v1/mbta-lamp-20261116-20-v1/
```

Il contient le pipeline MLlib sérialisé, les **81 710 lignes exactes du holdout**, les dates d’entraînement et de validation, le nombre de lignes, les métriques, les variables, la graine et un manifeste des sources incluant les empreintes SHA-256 locales. Le statut lu est `complete`.

Le script de prédiction a chargé ce modèle et ces lignes retenues, puis a écrit les prédictions Hudi à :

```text
s3a://il14/gold/delay_predictions_v1
```

La relecture du snapshot a confirmé **81 710 prédictions** pour cette version/dataset et **81 710 `prediction_id` distincts**. Le calcul du Gold a été réussi. La vérification a d’abord échoué parce que le warehouse Spark avait été placé sous un préfixe S3A auquel le compte n’avait pas accès; la relecture a ensuite réussi avec un warehouse local précréé, sans réécrire Gold.

### 11.4 Réglages d’exécution et limites

L’environnement local utilisait PySpark 3.5.9, Hudi 1.1.1, `hadoop-aws` 3.3.4, un driver Spark de 2 Go, huit partitions de shuffle, et des uploads S3A en mémoire avec blocs multipart de 8 MiB et un bloc actif par flux. Ces réglages ont évité l’absence de `winutils.exe` pour les buffers disque Windows et l’épuisement du heap observé avec les buffers S3A par défaut. Ils ont été passés au lancement; ils ne remplacent pas la configuration du cluster cible.

Une première sauvegarde a échoué par manque de heap pendant l’écriture Parquet du holdout. Après réduction des buffers et du parallélisme local, l’artefact et Gold ont été publiés et relus. Les avertissements MinIO liés au préfixe de warehouse ont été évités pour la vérification finale avec un répertoire local. Aucun mot de passe, clé d’accès ou autre secret n’est inclus dans ce rapport ou dans les fichiers suivis.

## 12. Replay simulateur GTFS vers Kafka

Le lanceur absent auparavant a été ajouté dans `simulator/replay.py`. Il lit un répertoire GTFS local, conserve les seuls itinéraires d’autobus sélectionnés, exclut les trajets `frequencies.txt` et applique `calendar.txt` ainsi que les exceptions `calendar_dates.txt`. Il refuse les dates sans service actif, les identifiants invalides et les références d’arrêt inconnues. `--service-date` peut être répété pour traiter plusieurs journées dans un seul `sim:<run-id>`.

Les retards sont générés de façon déterministe à partir de la seed, du run, de la date, du trip et de l’ordre des arrêts. Les heures de service GTFS sont transformées avec le fuseau `America/New_York` et la convention de midi. Les arrivées restent strictement croissantes dans chaque trajet. `stop_key` et `event_id` suivent exactement les hashes du contrat partagé; chaque événement est validé contre `stop_event.schema.json`, envoyé sur `stop_events_v1` avec `stop_key` comme clé et le producteur attend les acknowledgements Kafka. `--fast` publie tout le calendrier sans attendre entre événements; `--speed` permet d’accélérer le replay temporisé normal. Le broker, le topic et les routes sont configurables par arguments ou variables d’environnement.

Une génération locale à partir du GTFS synthétique partagé a produit et validé deux événements pour `sim:fixture-replay`; les tests du nouveau module couvrent cinq dates actives, les exceptions de calendrier, la répétabilité, les hashes, l’ordre d’arrivée et les acknowledgements Kafka. Ces vérifications n’incluent pas un envoi à un broker externe ni une lecture réelle de Hudi Silver. Pour le lancement cinq jours, utiliser le même run ID/seed, cinq dates effectivement actives dans le snapshot choisi, `--fast`, puis lancer `spark/stream.py --source stops --trigger available-now` avant l’entraînement MLlib.
