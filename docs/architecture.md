# Architecture des recommandations Vélib

## Chaîne existante conservée

```text
API Vélib GBFS
  -> Producteur Python
  -> Kafka topic velib-stations
  -> Spark Structured Streaming
  -> MongoDB
  -> Tableau de bord Flask
```

Le moteur de recommandation est intégré au composant Flask du tableau de bord sans modifier le pipeline existant. Il maintient également un état courant alimenté directement depuis Kafka.

```mermaid
flowchart LR
    API[API Vélib GBFS] --> P[Producteur Python]
    P --> K[Kafka velib-stations]
    K --> S[Spark Structured Streaming]
    S --> M[(MongoDB)]
    K --> R[État Kafka du moteur]
    M --> F[Repli MongoDB]
    R --> E[Moteur Mamdani]
    F --> E
    U[Utilisateur] --> G[Géolocalisation ou géocodage configuré]
    G --> A[API Flask]
    E --> A
    A --> D[Tableau de bord]
```

## Composants

- `dashboard/recommendations.py` : géolocalisation, Haversine, état Kafka, moteur flou.
- `dashboard/app.py` : API REST Flask et initialisation du consommateur.
- `dashboard/templates/index.html` : formulaires et restitution.
- `dashboard/static/dashboard.js` : appels API, géolocalisation navigateur et carte.
- MongoDB reste la persistance durable des snapshots et des agrégations Spark.

## Temps et fraîcheur

La distance est calculée avec Haversine. Le temps de marche est estimé à 4,5 km/h et doit être présenté comme une estimation, pas comme un itinéraire. L'âge des données est calculé depuis `collected_at`, sans inventer de données.

## Logique floue

Le moteur réalise :

1. la fuzzification de la distance, de la disponibilité, du type de vélo et de la fraîcheur ;
2. une base de règles Mamdani ;
3. l'agrégation des ensembles de sortie ;
4. une défuzzification par centroïde sur une échelle 0 à 100.

La valeur 0 à 100 représente un niveau de pertinence relatif. Elle ne garantit pas la disponibilité future d'un vélo.

Les profils réels pondèrent les critères dans l'inférence :

| Profil | Distance | Disponibilité | Type | Fraîcheur |
|---|---:|---:|---:|---:|
| balanced | 1.0 | 1.0 | 0.8 | 0.7 |
| proximity | 1.8 | 0.5 | 0.5 | 0.5 |
| availability | 0.5 | 1.8 | 0.7 | 0.7 |
| speed | 1.6 | 0.8 | 0.6 | 0.6 |
| electric | 0.8 | 1.0 | 1.8 | 0.7 |

L'utilisateur peut personnaliser les quatre poids entre 0 et 2.

## Filtre impératif

Une station est exclue lorsqu'elle est fermée, hors service, sans vélo correspondant au type demandé ou hors du rayon. Les données obsolètes ne sont pas supprimées automatiquement mais leur pertinence est fortement dégradée.

## Kafka

Le consommateur surveille `velib-stations`, ignore les événements incomplets et conserve uniquement le snapshot le plus récent par `station_id`. Les événements Kafka sont dédupliqués par horodatage `collected_at`. Une interruption est relancée toutes les cinq secondes.

Kafka n'est pas utilisé pour publier les coordonnées de l'utilisateur. La réponse MongoDB sert de repli lorsque aucun état Kafka n'est encore disponible.

## Géocodage et confidentialité

Le géocodage d'adresse utilise par défaut le service public Nominatim d'OpenStreetMap, remplaçable avec `NOMINATIM_URL`. L'adresse soumise est transmise à ce service pour obtenir les coordonnées ; elle n'est jamais publiée dans Kafka ni enregistrée par l'application. L'interface l'indique et propose aussi la géolocalisation du navigateur sous le contrôle de l'utilisateur. Les appels au service public sont limités à un par seconde et par processus.
