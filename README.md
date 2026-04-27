# Mini-Project Spark Streaming — Football Results Analytics
## ESP Academic Year 2025-2026

Pipeline complete d analyse des resultats du championnat mauritanien de football,
combinant traitement batch, streaming temps reel et machine learning.

---

## Architecture

```
rim_championnat_results_2007-2025.csv
            |
            v
    prepare_data.ipynb          <- Spark batch : nettoyage + features
            |
            v
    outputs/prepared/           <- Parquet partitionne par saison (18 partitions)
            |
    TheSportsDB API             <- Scraping saison 2025-2026 (15 matchs reels)
            |
            v
    producer.py                 <- Kafka producer : 1 message/seconde
            |
            v
    Kafka topic: football-matches
            |
            v
    stream_job.py               <- Spark Structured Streaming
            |                      watermark 10min + window 10min
            v
    outputs/streaming/          <- Parquet streaming + tableau de points
            |
            v
    train_model.ipynb           <- Spark MLlib : 4 modeles compares
            |
            v
    outputs/models/             <- Modeles sauvegardes
```

---

## Structure du projet

```
mini-project-spark-football/
|-- README.md
|-- data/
|   |-- raw/
|   |   `-- rim_championnat_results_2007-2025.csv
|   `-- processed/
|       |-- current_season_2025_2026.csv
|       `-- current_season_2025_2026.parquet
|-- notebooks/
|   |-- prepare_data.ipynb
|   `-- train_model.ipynb
|-- src/
|   |-- producer.py
|   `-- stream_job.py
|-- outputs/
|   |-- prepared/historique/     (18 partitions Parquet par saison)
|   |-- streaming/
|   |   |-- matches/
|   |   `-- points/
|   `-- models/
|       |-- spark_rf_hda/
|       |-- spark_lr_hda/
|       |-- spark_dt_hda/
|       |-- spark_rf_highlow/
|       |-- model_results.csv
|       `-- predictions_2025_2026.parquet
|-- checkpoints/
`-- report.pdf
```

---

## Dataset

### Historique 2007-2025
- **Fichier** : rim_championnat_results_2007-2025.csv
- **Lignes** : 2744 brutes, 2743 apres nettoyage
- **Colonnes** : season, date, home_team, away_team, home_goals, away_goals
- **Saisons** : 18 saisons (Championnat D1, Super D1, Ligue 1)
- **Periode** : juillet 2007 - mai 2025

### Saison actuelle 2025-2026 (scraping)
- **Source** : TheSportsDB API (https://www.thesportsdb.com/api.php)
- **Endpoint** : /api/v1/json/3/eventsseason.php?id=5247&s=2025-2026
- **Cle** : publique (3), sans inscription
- **Matchs** : 15 matchs termines (octobre 2025)
- **Usage** : test set pour evaluation des modeles ML

---

## Environnement

### Prerequis
- Docker Desktop
- docker-compose

### Stack technique
| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 |
| Kafka | 3.4.1 |
| Python | 3.11 |
| JupyterLab | derniere |

### Demarrage
```bash
cd compose-recipes/spark-lab
docker compose up -d
```

Ouvrir JupyterLab : http://localhost:8888
Kafka UI : http://localhost:8080

---

## Execution

### 1. Preparation des donnees
Ouvrir et executer `notebooks/prepare_data.ipynb`

### 2. Creer le topic Kafka
```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh   --create --topic football-matches   --bootstrap-server localhost:9092   --partitions 1 --replication-factor 1 --if-not-exists
```

### 3. Lancer le producer
```bash
docker exec jupyter pip install kafka-python --quiet
docker exec jupyter python /home/jovyan/work/src/producer.py
```

### 4. Lancer le streaming
```bash
docker exec jupyter spark-submit   --master spark://spark-master:7077   --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3   /home/jovyan/work/src/stream_job.py
```

### 5. Entrainement ML
Ouvrir et executer `notebooks/train_model.ipynb`

---

## Resultats ML

| Modele | Accuracy | F1 |
|---|---|---|
| Random Forest H/D/A | 0.400 | 0.289 |
| Logistic Regression H/D/A | 0.333 | 0.211 |
| Decision Tree H/D/A | 0.267 | 0.200 |
| Random Forest High/Low | 0.533 | 0.417 |

Le Random Forest est le meilleur modele pour la prediction H/D/A (+7pts vs aleatoire).

---

## Concepts Spark implementes
- Spark DataFrames et Spark SQL
- Partitionnement Parquet par saison
- Kafka producer (kafka-python)
- Spark Structured Streaming avec watermark et window
- Checkpointing
- Spark MLlib Pipeline (VectorAssembler + classifieurs)
- Mode local et cluster (spark://spark-master:7077)

---

## Auteur
Fatimetou — ESP 2025-2026
