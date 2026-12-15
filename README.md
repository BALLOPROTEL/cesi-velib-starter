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

## Travail Jour 1 — collecte et première consommation

### 1. Installer les dépendances du pipeline

Windows PowerShell :

```powershell
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Créer le topic Kafka

```powershell
docker exec cesi-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic velib-stations --partitions 1 --replication-factor 1
```

Vérifier les topics :

```powershell
docker exec cesi-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --list
```

### 3. Publier les instantanés Vélib'

Pour un seul instantané :

```powershell
python scripts\velib_producer.py --once
```

Pour une collecte toutes les 60 secondes :

```powershell
python scripts\velib_producer.py
```

Chaque station est publiée comme un message JSON distinct. Chaque message contient notamment
`station_id`, les compteurs de disponibilité, l'état opérationnel, `last_reported` et
`collected_at`.

### 4. Vérifier les messages avec le consommateur Kafka

```powershell
docker exec --interactive --tty cesi-kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic velib-stations --from-beginning
```

Arrêter avec `Ctrl+C`.

### 5. Lire le flux avec Spark

Le script Spark a été complété au jour 2 : il enregistre les données transformées dans
MongoDB et calcule les fenêtres de cinq minutes. Suivre la procédure complète « Jour 2 »
ci-dessous pour le lancer dans le conteneur Spark. Cette méthode évite les dépendances
Java/Hadoop spécifiques à Windows.

### Endpoints utilisés

Flux de disponibilité :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json

Informations descriptives des stations :

https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json

## Jour 2 — enrichissement, analyse et tableau de bord

Le producteur charge les informations descriptives GBFS au démarrage puis ajoute le nom, les
coordonnées et la capacité aux messages de disponibilité. Spark parse et filtre les messages,
calcule les indicateurs sur des fenêtres de cinq minutes, puis écrit les instantanés et les
agrégats dans MongoDB. Les deux flux Spark ont des checkpoints distincts, conservés dans le
volume Docker `spark_data`.

### Démarrer le pipeline complet (Windows PowerShell)

Depuis la racine du dépôt, démarrer les services et installer les dépendances :

```powershell
docker compose up -d
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Le topic `velib-stations` est créé au jour 1. S'il n'existe pas encore :

```powershell
docker exec cesi-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --if-not-exists --topic velib-stations `
  --partitions 1 --replication-factor 1
```

Dans un premier terminal, lancer la collecte continue (Ctrl+C pour arrêter) :

```powershell
python scripts\velib_producer.py
```

Dans un deuxième terminal, copier et lancer le traitement Spark. Le répertoire partagé sert
à la fois aux checkpoints et au cache des dépendances Spark :

```powershell
docker cp scripts\spark_velib_kafka.py cesi-spark-master:/tmp/spark_velib_kafka.py
docker exec --user root cesi-spark-master mkdir -p /opt/spark/work/checkpoints/velib /opt/spark/work/ivy
docker exec --user root cesi-spark-master chown -R spark:spark /opt/spark/work
docker exec -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 `
  -e SPARK_MASTER=spark://spark-master:7077 `
  -e SPARK_CHECKPOINT_ROOT=/opt/spark/work/checkpoints/velib `
  -e MONGO_URI=mongodb://mongodb:27017/velib.station_snapshots `
  cesi-spark-master /opt/spark/bin/spark-submit `
  --conf spark.jars.ivy=/opt/spark/work/ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 `
  /tmp/spark_velib_kafka.py
```

Spark écrit les relevés courants dans `velib.station_snapshots` et les fenêtres closes dans
`velib.availability_5m`. Les données arrivent chaque minute ; une fenêtre de cinq minutes
n'est enregistrée qu'après sa fin et le délai de tolérance configuré.

### Ouvrir le tableau de bord

Dans un troisième terminal :

```powershell
.venv\Scripts\Activate.ps1
python dashboard\app.py
```

Ouvrir http://localhost:8501. Le tableau de bord propose les totaux de vélos et de bornes,
la répartition mécanique/électrique, le taux d'occupation, les tendances de cinq minutes,
la carte des stations, les alertes et la recherche. Il se rafraîchit automatiquement toutes
les 15 secondes.

Si l'écran indique qu'il attend les données, vérifier que les trois processus (producteur,
Spark et tableau de bord) sont lancés et que les services sont actifs avec `docker compose ps`.
Le tableau de bord lit les données persistées dans MongoDB ; il n'invente pas de valeurs.

### Vérifier MongoDB

```powershell
docker exec cesi-mongodb mongosh --quiet --eval "db.getSiblingDB('velib').station_snapshots.countDocuments()"
docker exec cesi-mongodb mongosh --quiet --eval "db.getSiblingDB('velib').availability_5m.find().sort({window_end:-1}).limit(3).forEach(printjson)"
```

L'interface de supervision Spark est disponible sur http://localhost:8080.

## Remarques

- Les ports exposés sont destinés à un environnement pédagogique local.
- Les identifiants de connexion ne sont pas configurés : MongoDB est démarré sans authentification pour simplifier le TP local. Ne pas exposer cet environnement sur un réseau public.
- Kafka est configuré en mode KRaft mono-nœud, adapté à un atelier local et non à la production.
- Les instantanés successifs de l'API ne représentent pas des événements individuels de location.

## Recommandations floues Vélib

Le tableau de bord contient désormais un moteur Mamdani de recommandation des stations. Depuis
http://localhost:8501, l'utilisateur peut :

- saisir une adresse ou utiliser sa position avec consentement ;
- choisir un rayon, un type de vélo et un profil ;
- obtenir un classement explicable avec score 0 à 100 ;
- comparer les approches proximité, scoring pondéré et logique floue.

Le moteur est intégré au service Docker `dashboard`. Il consomme `velib-stations`, maintient
un état courant dédupliqué et utilise MongoDB comme repli au démarrage. Aucun identifiant,
adresse ou coordonnée utilisateur n'est publié dans Kafka.

Le géocodage d'adresse utilise par défaut le service public Nominatim d'OpenStreetMap.
L'adresse saisie lui est transmise afin de la convertir en coordonnées ; l'application ne la
conserve pas et ne l'envoie pas dans Kafka. Utilisez le bouton de position si vous ne souhaitez
pas transmettre d'adresse à ce service. Pour utiliser un endpoint Nominatim différent :

```powershell
$env:NOMINATIM_URL="https://votre-service-nominatim.example/search"
docker compose up -d --build dashboard
```

Les requêtes au service public sont limitées à une par seconde par processus. Les coordonnées
peuvent aussi être envoyées directement à l'API sans géocodage.

Exemples d'appel API :

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8501/api/recommendations/stations `
  -ContentType "application/json" `
  -Body '{"lat":48.8566,"lon":2.3522,"radius_m":1500,"bike_type":"electric","profile":"electric","limit":10}'

Invoke-RestMethod -Method Post -Uri http://localhost:8501/api/recommendations/compare `
  -ContentType "application/json" `
  -Body '{"lat":48.8566,"lon":2.3522,"radius_m":1500,"bike_type":"indifferent","profile":"balanced","limit":10}'
```

Documentation technique :

- [Architecture et moteur flou](docs/architecture.md)
- [Contrat OpenAPI](docs/openapi.yaml)
