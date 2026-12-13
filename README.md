# Architecture Kappa — détection de toxicité en temps réel

[English documentation](README.en.md)

L’interface Streamlit permet de saisir un commentaire en anglais et de consulter la classification produite par le modèle Spark ML V3, actif par défaut. Elle affiche le label, les catégories, le score et la version enregistrés dans Elasticsearch. L’onglet **Historique** recense les 50 derniers commentaires envoyés depuis l’interface. Les compteurs globaux couvrent toutes les sources de l’index. Le tableau de bord Kibana permet de suivre le flux complet.

## Architecture

```text
Streamlit ───┐
Producteur ──┴─► Kafka (messages_raw) ─► NiFi ─► Kafka (messages_valid)
                                           │                  │
                                           │                  ▼
                                           │      Spark Structured Streaming
                                           │          + Spark ML V3
                                           │                  │
                                           ▼                  ▼
                               Kafka (messages_rejected)  Elasticsearch
                                                        ┌─────┴─────┐
                                                        ▼           ▼
                                                    Streamlit     Kibana
```

Streamlit réutilise le schéma dans `kafka/event.schema.json` et génère un `event_id` unique pour chaque envoi. Après confirmation de Kafka, l’interface interroge Elasticsearch par cet identifiant pendant 90 secondes au maximum. Le délai est réglable avec `PREDICTION_TIMEOUT_SECONDS` dans `.env`. En cas d’erreur de lecture ou de délai dépassé, **Rechercher le résultat** réutilise cet identifiant sans republier le message. Les indicateurs de disponibilité vérifient l’accès aux services depuis le conteneur Streamlit.

| Technologie | Rôle |
|---|---|
| Apache Kafka 3.9.1 | Journal des messages bruts, validés et rejetés |
| Apache NiFi 1.28.1 | Validation et routage des messages d’entrée |
| Apache Spark 3.5.3 | Traitement par micro-lots avec Structured Streaming et classification avec Spark ML |
| Elasticsearch et Kibana 8.15.3 | Index des prédictions et tableau de bord |
| Python 3.11 et Streamlit | Interface de démonstration, scripts d’entraînement et tests |
| Docker Compose | Démarrage, réseau et volumes de la pile locale |
| Jigsaw Toxic Comment Classification | Dataset d’entraînement et d’évaluation, accessible séparément sur Kaggle |

## Démarrage sous Windows

Installez Git et Docker Desktop avec le backend WSL 2, démarrez Docker et prévoyez environ 8 Go de mémoire pour Docker. Depuis PowerShell, clonez le dépôt et entrez dans le dossier.

```powershell
git clone https://github.com/salmaessaid/kappa-toxic-detection.git
Set-Location kappa-toxic-detection
```

Les modèles Spark ML V1, V2 et V3 sont inclus dans `models/` et occupent ensemble environ 11 Mo. V3 démarre à partir de cet artefact déjà entraîné. Le script génère `.env` à partir de `.env.example` si nécessaire. L’installation des dépendances Python et Java se fait dans les images Docker.

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force
$env:TOXICITY_MODEL_VERSION = 'v3'
.\scripts\start.ps1
.\scripts\status.ps1
```

Le premier démarrage télécharge les images manquantes. La variable de la session PowerShell a priorité sur la valeur de `.env`, qui sélectionne aussi V3 dans le projet déployé.

Si Kafka, NiFi, Spark, Elasticsearch et Kibana tournent déjà, démarrez ou reconstruisez seulement l’interface.

```powershell
docker compose up -d --build --wait streamlit
```

| Service | Adresse locale |
|---|---|
| Interface Streamlit | [localhost:8501](http://localhost:8501) |
| Tableau de bord Kibana | [Toxicite en temps reel](http://localhost:5601/app/dashboards#/view/toxicity-dashboard) |
| NiFi | [localhost:8085/nifi](http://localhost:8085/nifi) |
| Elasticsearch | [localhost:9200](http://localhost:9200) |
| Spark UI | [localhost:4040](http://localhost:4040) |

Pour arrêter les services et conserver les volumes ainsi que les conteneurs, utilisez `docker compose --profile stream stop`. Pour arrêter la seule interface, utilisez `docker compose stop streamlit`.

## Démonstration

1. Ouvrez Streamlit et vérifiez l’état des services. Pour confirmer que le flux est prêt, recherchez `Modèle chargé : v3 ; checkpoint : toxicity` avec `docker compose logs --tail 40 spark-stream`.
2. Sélectionnez l’exemple **Bienveillant** et cliquez sur **Analyser le commentaire**. La carte affiche **Prédiction du modèle V3** dès l’indexation.
3. Répétez avec **Insultant** puis **Menaçant**. Comparez le label global, les catégories et le score. Dans une carte de résultat, ouvrez **Identifiant de l’événement** pour retrouver exactement cette prédiction.
4. Ouvrez **Historique** et actualisez-le si le dernier envoi vient d’être indexé. Suivez le lien Kibana, conservez une période couvrant le test et filtrez avec `model_version : "v3"` ou `event_id : "…"`. Le panneau **Derniers messages** affiche les prédictions enregistrées.
5. Soumettez une zone vide ou une phrase française pour montrer la validation de la saisie.

## Vérifications

```powershell
.\scripts\test.ps1
docker compose cp .\tests\streamlit_e2e.py "streamlit:/app/streamlit_e2e.py"
docker compose exec -T streamlit python /app/streamlit_e2e.py --expected-model v3
```

Le 12 décembre 2026, le test unitaire de nettoyage et le test de bout en bout existant ont réussi sur V3. Le flux a classé le message bienveillant `non_toxic` (score 0,07) et l’insulte `toxic` (score 0,95). Les trois événements invalides ont été retrouvés dans `messages_rejected`.

- Streamlit a rejeté les saisies vides, trop longues et en français avant publication.
- Les quatre envois valides ont été retrouvés sous leur `event_id` dans les deux topics Kafka, dans Elasticsearch et dans la vue de données Kibana. L’historique portait la version V3.
- La reprise après perte simulée de l’accès à Elasticsearch, les compteurs et l’expiration du délai ont été vérifiés.
- Le test Spark isolé a confirmé la parité des scores et la version produite pour les artefacts V1, V2 et V3.

### Exemple de parcours dans Chrome

Les cinq commentaires ont été saisis dans Streamlit. La carte affichait V3 à chaque fois. Les scores et les catégories correspondaient aux documents Elasticsearch, que le panneau **Derniers messages** a affichés après filtre par identifiant dans Kibana.

| Type de commentaire | Label V3 | Score | Catégories affichées |
|---|---|---:|---|
| Bienveillant | Non toxique | 0,042139 | Clean |
| Insultant | Toxique | 0,880510 | Toxic, Obscene, Insult |
| Menaçant | Non toxique | 0,115293 | Clean |
| Obscène | Toxique | 0,498972 | Toxic, Obscene |
| Haineux | Non toxique | 0,156500 | Clean |

Les cas menaçant et haineux classés `Clean` sont des faux négatifs de cette démonstration. Le test de parcours vérifie la transmission de la prédiction réellement calculée. Les textes à saisir figurent dans [le test Chrome](tests/web_demo.py), et les identifiants et scores obtenus sont conservés dans `models/toxicity_v3-study/deployment-demonstration.json`. Pour rejouer ce contrôle avec Playwright installé dans l’environnement Python local, utilisez `python tests/web_demo.py --version v3` ou passez le chemin de Chrome à `--browser`.

## Limites du modèle et de la saisie

- Le score sur 1 est la sortie du classificateur global. Le label utilise le seuil enregistré dans V3, d’environ 0,22872 pour la toxicité globale. Interprétez le score comme un indicateur du modèle. Les résultats peuvent contenir des faux positifs et des faux négatifs.
- Le modèle a appris sur les commentaires anglais de Jigsaw. Le sarcasme, les citations, le contexte externe au commentaire et les formulations peu représentées peuvent affecter la classification. Le filtre de langue de l’interface est heuristique, particulièrement pour les textes courts ou multilingues.
- Les six catégories Jigsaw ont leurs propres seuils. `Clean` correspond à un label global non toxique. `Unspecified` apparaît si le label global est toxique et qu’aucune catégorie fine n’atteint son seuil. Toutes les catégories renvoyées par Spark sont affichées.
- Sur le test historique, le rappel de V3 est de 28,26 % pour `Threat` et de 30,74 % pour `Identity hate`. Le jeu officiel annoté était indisponible au moment de l’étude.

## Étude Spark ML V3

Sur le test historique, V3 a obtenu un F1 global de **62,78 %** et un macro-F1 de **44,27 %**, contre **53,49 %** et **33,29 %** pour V2. L’étude confirme le classement sur un sous-ensemble qui écarte les recouvrements textuels avec les anciennes partitions d’entraînement et de validation. [Consulter l’étude V3](docs/model-study-v3.md) · [Voir les graphiques](docs/toxicity-v3-comparison.png)

Les partitions spécifiques à V3 sont enregistrées dans `data/prepared_v3`. Le modèle sélectionné est enregistré dans `models/toxicity_v3`. L’audit des doublons, toutes les expériences de validation, les paramètres retenus et les métriques par jeu sont dans `models/toxicity_v3-study`. L’entraînement protège un modèle V3 déjà sauvegardé.

### Reproduire l’entraînement depuis Jigsaw

Connectez-vous à Kaggle, ouvrez les données de la compétition et acceptez ses règles d’accès. Téléchargez `train.csv.zip`, décompressez `train.csv` dans le dossier `data/` de la copie de travail, puis suivez la procédure ci-dessous. Pour l’évaluation indépendante, ajoutez aussi `test.csv` et `test_labels.csv`. Le dépôt comprend des métriques agrégées et des modèles Spark ML. Le dataset et ses partitions sont téléchargés ou générés localement. Kaggle indique CC0 pour le dataset et CC BY-SA 3.0 pour les commentaires Wikipédia sous-jacents. [Données Jigsaw](https://www.kaggle.com/competitions/jigsaw-toxic-comment-classification-challenge/data) · [Règles Kaggle](https://www.kaggle.com/competitions/jigsaw-toxic-comment-classification-challenge/rules)

Depuis la racine du clone, créez une copie de travail des sources dans un nouveau dossier frère. Cette copie reçoit les nouveaux artefacts d’entraînement.

```powershell
$studyDir = New-Item -ItemType Directory -Path ..\kappa-toxic-retrain -ErrorAction Stop
$sourceZip = Join-Path $studyDir.FullName 'sources.zip'
git archive --output=$sourceZip HEAD .env.example docker-compose.yml requirements.txt ml scripts spark elasticsearch kafka kibana nifi streamlit_ui tests
Expand-Archive -LiteralPath $sourceZip -DestinationPath $studyDir.FullName
Set-Location $studyDir.FullName
Set-ExecutionPolicy -Scope Process Bypass -Force
Copy-Item .env.example .env
New-Item -ItemType Directory -Path data
```

Placez le CSV décompressé dans `data/train.csv`. En cas de mémoire limitée, arrêtez la pile de démonstration depuis son dossier d’origine avec `docker compose --profile stream stop`. Puis lancez ces commandes depuis la copie d’entraînement.

```powershell
docker compose build tools
docker compose run --rm --no-deps tools python ml/prepare_data.py
docker compose run --rm --no-deps tools python ml/prepare_validation.py
docker compose run --rm --no-deps -e MODEL_DIR=models/toxicity_v1 tools python ml/train.py
docker compose run --rm --no-deps tools python ml/train_v2.py
.\scripts\study-v3.ps1 -Task prepare
.\scripts\study-v3.ps1 -Task train
.\scripts\study-v3.ps1 -Task evaluate
```

Les étapes Spark peuvent prendre plusieurs dizaines de minutes. Les scores publiés sont ceux des artefacts livrés et du test historique décrit dans l’étude. Les nouvelles métriques se trouvent dans le dossier `models/toxicity_v3-study` de la copie d’entraînement.

### Sélection et retour arrière

`TOXICITY_MODEL_VERSION` dans `.env` accepte `v1`, `v2` ou `v3`. Relancez `.\scripts\start.ps1` après un changement. Chaque prédiction porte la version enregistrée par Spark dans Elasticsearch. Streamlit lit cette valeur, y compris dans l’historique. Les documents antérieurs dépourvus du champ sont affichés avec une version non renseignée.

```powershell
.\scripts\test.ps1
docker compose cp .\tests\streamlit_e2e.py "streamlit:/app/streamlit_e2e.py"
docker compose exec -T streamlit python /app/streamlit_e2e.py --expected-model v3
```

Contrôlez le modèle chargé avec `docker compose logs --tail 40 spark-stream`, puis filtrez `model_version : "v3"` dans Kibana après un nouvel envoi. Pour revenir à V2, utilisez `$env:TOXICITY_MODEL_VERSION = 'v2'` avant de relancer `.\scripts\start.ps1`. Pour rendre ce choix persistant, modifiez la ligne correspondante dans `.env` et ouvrez une nouvelle session PowerShell.

## Rejeu Kappa

`.\scripts\replay.ps1` relit les événements encore conservés dans `messages_valid` avec la version active. Le job utilise un checkpoint dédié et met à jour les documents avec leur `event_id` comme identifiant Elasticsearch. Le flux principal redémarre avec son checkpoint d’origine à la fin. Pour reprendre un rejeu interrompu, passez son identifiant affiché à `-Checkpoint`. [Guide Spark Structured Streaming](https://archive.apache.org/dist/spark/docs/3.5.3/structured-streaming-programming-guide.html#triggers)

```powershell
docker compose run --rm --no-deps tools python tests/replay_audit.py baseline
.\scripts\replay.ps1
Start-Sleep -Seconds 2
docker compose run --rm --no-deps tools python tests/replay_audit.py verify --version v3
```

Lors du déploiement V3, l’audit a retrouvé les mêmes 420 enregistrements dans Kafka et les mêmes 420 identifiants dans Elasticsearch. Les 420 documents historiques ont été recalculés avec V3. Les 420 scores et cinq labels ont changé, et zéro doublon a été détecté. Le rapport est dans `models/toxicity_v3-study/deployment-replay.json`. Les modèles V1 et V2 et les volumes Kafka, Elasticsearch et checkpoints ont été conservés.

Pour observer des documents anciens dans Kibana, élargissez la période au-delà de l’heure écoulée. Le rejeu actualise la date de traitement et conserve la date d’origine du commentaire, qui sert au filtre temporel du tableau.

## Fichiers de l’interface et du démarrage

| Fichiers | Rôle |
|---|---|
| `streamlit_ui/app.py`, `streamlit_ui/style.css`, `streamlit_ui/config.toml` | Interface, présentation et thème |
| `streamlit_ui/pipeline.py`, `kafka/producer.py` | Validation de la saisie, construction et publication des événements, lectures Elasticsearch et sondes |
| `streamlit_ui/Dockerfile`, `streamlit_ui/Dockerfile.dockerignore`, `streamlit_ui/requirements.txt`, `docker-compose.yml` | Image dédiée, dépendances et service Compose |
| `scripts/start.ps1`, `scripts/status.ps1`, `scripts/init_services.py` | Démarrage et diagnostics, avec sélection du modèle et réutilisation du tableau de bord existant |
| `tests/streamlit_e2e.py` | Test de l’interface avec la pile réelle |
| `tests/replay_audit.py`, `tests/web_demo.py` | Audit du rejeu et démonstration automatisée dans Chrome |
| `README.md`, `docs/architecture.md`, `docs/model-study-v3.md` | Lancement, démonstration, étude des modèles et flux Kappa |

## Outils existants

- `.\scripts\send.ps1 -Count 200 -Delay 0.2` envoie des exemples, dont environ 5 % d’événements volontairement invalides.
- `.\scripts\send.ps1 -Text "Thank you for helping me"` envoie un commentaire depuis le producteur historique.
- `docker compose logs spark-stream`, `docker compose logs nifi` et `docker compose logs streamlit` affichent les journaux de traitement.
- Le [dataset Jigsaw](https://www.kaggle.com/competitions/jigsaw-toxic-comment-classification-challenge/data) se place dans `data/train.csv` pour l’entraînement hors ligne. Pour le téléchargement automatisé, acceptez les règles sur Kaggle, renseignez `KAGGLE_USERNAME` et `KAGGLE_KEY` dans `.env`, puis lancez `.\scripts\download-data.ps1`.
- Le document [Architecture](docs/architecture.md) détaille le flux et le rejeu Kappa.
