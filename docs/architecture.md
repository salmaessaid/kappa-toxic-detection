# Architecture Kappa - explication simple

Analogie : un centre de tri du courrier. Les lettres (messages) arrivent dans une boite geante (Kafka),
un agent de controle (NiFi) jette celles qui sont mal remplies, une chaine de tri (Spark) classe chaque lettre
avec un trieur forme a l'avance (modele Spark ML), puis le resultat est archive (Elasticsearch) et affiche (Streamlit et Kibana).

    Streamlit / producteur -> Kafka [messages_raw] -> NiFi -> Kafka [messages_valid] -> Spark Structured Streaming
                                                 |                                   | (modele Spark ML)
                                                 +-> Kafka [messages_rejected]       v
                                                                          Elasticsearch -> Streamlit et Kibana

## Pourquoi "Kappa" ?
Un seul chemin de traitement, en streaming. Il n'y a pas de pipeline batch parallele (Lambda).
Pour recalculer l'historique avec le modele actif, `scripts\replay.ps1` lit les evenements
encore conserves dans Kafka avec un checkpoint de rejeu dedie. Le flux principal reprend son
checkpoint initial ensuite. L'entrainement du modele est fait hors ligne a partir du dataset.
Le rejeu V3 verifie du 12 decembre 2026 a recalcule 420 documents Elasticsearch avec leurs
identifiants d'origine. Le test `tests/replay_audit.py` a confirme que les 420 enregistrements de
`messages_valid` etaient preserves et que les identifiants Elasticsearch restaient uniques.

## Roles
- **Streamlit** : valide la saisie, publie dans `messages_raw` et consulte Elasticsearch par `event_id`.
- **Kafka** : journal d'evenements ordonne et durable (retention 7 jours). Trois topics :
  `messages_raw` (entree brute), `messages_valid` (valides), `messages_rejected` (invalides).
- **NiFi** (flow cree automatiquement par `nifi/setup_flow.py`) :
  `ConsumeKafka_2_6` -> `EvaluateJsonPath` (extrait les champs ; un JSON illisible part en rejet)
  -> `RouteOnAttribute` (champs obligatoires non vides, date ISO UTC, lang = en, texte <= 5000 caracteres)
  -> `PublishKafka_2_6` vers `messages_valid` ou `messages_rejected`.
- **Spark Structured Streaming** (`spark/stream.py`) : lit `messages_valid`, nettoie le texte avec les memes regles
  que l'entrainement (`ml/preprocess.py`), applique le modele, ajoute label, categories, score et `processed_at`,
  puis ecrit dans Elasticsearch (`_id = event_id` : un rejeu ne cree pas de doublons).
  Le checkpoint garantit la reprise apres arret.
- **Modele Spark ML V2** (`models/toxicity_v2`, entrainement dans `ml/train_v2.py`) : RegexTokenizer -> StopWordsRemover -> HashingTF -> IDF (TF-IDF partage),
  puis 7 regressions logistiques : `any_toxic` (toxique / non toxique) + les 6 categories de Jigsaw
  (toxic, severe_toxic, obscene, threat, insult, identity_hate). Ponderation des classes et seuils optimises sur la validation.
- **Selection du modele** : `TOXICITY_MODEL_VERSION` dans `.env` selectionne l'artefact. V3 est actif par defaut. Spark ecrit
  sa version dans `model_version`. Les etapes NLP de V3 sont enregistrees dans son pipeline Spark ML.
  Les experiences sont detaillees dans [l’etude V3](model-study-v3.md).
- **Elasticsearch** : index `toxicity-messages`. **Kibana** : dashboard importe automatiquement.

## Schema d'evenement (kafka/event.schema.json)
    {"event_id":"...","timestamp":"2026-12-11T10:00:00.000Z","user_id":"u1","source":"simulator","lang":"en","text":"..."}

## Limites a connaitre (utile pour l'oral)
- Jigsaw est en anglais. Streamlit filtre les saisies avec une detection heuristique de la langue.
- Jigsaw n'a pas d'etiquette "discours haineux" stricte : `identity_hate` en est la plus proche.
- La classification reste statistique : faux positifs/negatifs possibles (voir matrice de confusion).
- Le dataset Jigsaw peut contenir des commentaires choquants.
