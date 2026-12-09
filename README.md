# Projet CESI — Vélib' Real-Time Analytics

Socle technique Docker pour le projet fil rouge. Ce dépôt fournit uniquement les services nécessaires au démarrage de l'environnement et un petit script de vérification/consultation des deux API Vélib'. **Le pipeline de données reste à concevoir et à développer par les apprenants.**

## Technologies démarrées

- Apache Kafka — `localhost:9092`
- Apache Spark Master — `spark://localhost:7077`
- Spark Master UI — http://localhost:8080
- Spark Worker UI — http://localhost:8081
- MongoDB — `mongodb://localhost:27017`

Les données Kafka, Spark et MongoDB sont conservées dans des volumes Docker nommés.

## Prérequis

- Docker Engine
- Docker Compose v2 (`docker compose`)
- Python 3.10+ uniquement pour exécuter le script local

## 1. Démarrer les services

Depuis la racine du dépôt :

```bash
docker compose up -d
```

Vérifier l'état des conteneurs :

```bash
docker compose ps
```

Consulter les journaux :

```bash
docker compose logs -f
```

Arrêter les services sans supprimer les données :

```bash
docker compose down
```

Réinitialiser également les données persistées (attention : suppression des volumes) :

```bash
docker compose down -v
```

## 2. Vérifier les API Vélib'

Le script `scripts/velib_live.py` interroge les deux endpoints publics et affiche un aperçu dans le terminal. Il ne publie rien dans Kafka, n'enregistre rien dans MongoDB et ne réalise pas le pipeline du projet.

### Créer et activer un environnement Python (facultatif)

Linux / macOS :

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/velib_live.py
```

Windows PowerShell :

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts/velib_live.py
```

Le script actualise l'affichage toutes les 60 secondes. Arrêt avec `Ctrl+C`.

### Endpoints utilisés

Flux de disponibilité :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json

Informations descriptives des stations :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json

## 3. Travail à réaliser par les apprenants

À partir de ce socle, les apprenants doivent notamment concevoir et réaliser :

1. Le producteur Python et la collecte périodique.
2. La création et l'utilisation du topic Kafka `velib-stations`.
3. La consommation et les traitements avec Spark Structured Streaming.
4. Les transformations, agrégations et checkpoints.
5. La persistance des données ou indicateurs dans MongoDB.
6. La restitution des résultats et la documentation du projet.

Aucun code de pipeline, topic précréé, job Spark ou schéma MongoDB n'est fourni volontairement.

## Remarques

- Les ports exposés sont destinés à un environnement pédagogique local.
- Les identifiants de connexion ne sont pas configurés : MongoDB est démarré sans authentification pour simplifier le TP local. Ne pas exposer cet environnement sur un réseau public.
- Kafka est configuré en mode KRaft mono-nœud, adapté à un atelier local et non à la production.
- Les instantanés successifs de l'API ne représentent pas des événements individuels de location.
