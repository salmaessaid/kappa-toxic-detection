# Étude V3 — détection de toxicité

## Partitions et risque de fuite

Le fichier Jigsaw original et tous les artefacts V1/V2 ont été conservés. Les fichiers Parquet historiques contenaient 101 865 commentaires d’entraînement V2, 25 619 de validation et 32 064 de test. La vérification a comparé les identifiants et les empreintes de texte après les normalisations historique et V3.

| Partitions | Identifiants communs | Textes communs, nettoyage historique | Textes communs, nettoyage V3 |
|---|---:|---:|---:|
| Entraînement / validation | 0 | 206 | 197 |
| Entraînement / test | 0 | 240 | 227 |
| Validation / test | 0 | 95 | 91 |

Les valeurs dénombrent des clés distinctes. Les lignes en conflit ont été retirées de la partition la moins prioritaire, dans l’ordre test, validation, entraînement. Le test de 32 064 lignes a été conservé intégralement. Les partitions V3 résultantes contiennent 101 146 lignes d’entraînement et 25 489 de validation. Le contrôle après filtrage retrouve zéro chevauchement pour les trois types de clés. Seuls les identifiants et les textes du test ont servi à cette exclusion. Les annotations du test n’ont servi qu’à l’évaluation finale.

Le test historique avait déjà été consulté pendant le développement. L’évaluation présente aussi une analyse de sensibilité sur les lignes du test dont les textes ne se retrouvent dans aucune des anciennes partitions d’entraînement ou de validation, selon ces mêmes clés. Cela n’efface pas l’exposition historique au test.

Les fichiers officiels `test.csv` et `test_labels.csv` sont absents du projet. Pour obtenir une évaluation indépendante, acceptez les règles de la compétition et téléchargez ces deux fichiers depuis l’onglet **Data** de Kaggle. Décompressez-les dans `data/`, puis relancez `.\scripts\study-v3.ps1 -Task evaluate`. Le script joint les documents par `id`, écarte les lignes non annotées et filtre les recouvrements détectés avec les partitions historiques. [Données officielles Jigsaw](https://www.kaggle.com/competitions/jigsaw-toxic-comment-classification-challenge/data)

## Expériences

Spark ML sérialise le nettoyage et la vectorisation dans le pipeline V3. Le nettoyage normalise les apostrophes, développe les principales contractions négatives, conserve les lettres Unicode et distingue les points d’interrogation et d’exclamation. Les unigrammes sont combinés avec les bigrammes et, dans une configuration, les trigrammes. La variante avec retrait des stop words préserve les négations explicites. HashingTF alimente une IDF ajustée exclusivement sur les commentaires d’entraînement filtrés.

| Candidat | N-grammes | Dimension | Stop words | Poids positifs | regParam | elasticNetParam | maxIter |
|---|---|---:|---|---|---:|---:|---:|
| 01 | 1–2 | 65 536 | Conservés | 1 | 0,030 | 0 | 24 |
| 02 | 1–2 | 65 536 | Conservés | √(négatifs / positifs) | 0,030 | 0 | 24 |
| 03 | 1–2 | 65 536 | Conservés | min(20, négatifs / positifs) | 0,012 | 0,08 | 34 |
| 04 | 1–2 | 131 072 | Retirés avec exceptions | √(négatifs / positifs) | 0,020 | 0 | 30 |
| 05 | 1–3 | 131 072 | Conservés | √(négatifs / positifs) | 0,020 | 0 | 30 |

Les expérimentations 01 à 03 réutilisent les mêmes vecteurs mis en cache. Les configurations 01 et 02 isolent l’effet de la pondération. Les autres variantes modifient plusieurs paramètres ensemble, ce qui limite l’attribution causale. Les sept régressions logistiques par candidat sont ajustées séquentiellement avec un pilote de 2 Gio et trois threads Spark locaux.

Les seuils par étiquette maximisent le F1 sur validation, avec préférence pour le seuil le plus strict lorsqu’il y a égalité. La sélection maximise la moyenne du F1 global et du macro-F1 des six catégories. La moyenne des F1 de `Threat` et `Identity hate` départage les égalités. Les courbes PR et ROC sont intégrées par trapèzes à partir des scores réels, en regroupant les scores ex æquo. Le script renvoie une valeur absente quand un jeu ne contient pas les deux classes nécessaires.

Les contrôles de fuite portent sur des égalités textuelles après nettoyage. Des paraphrases peuvent rester réparties entre les jeux. Les n-grammes saisissent des séquences locales, avec des limites sur le sarcasme, la citation et le contexte au-delà du commentaire. Les catégories rares ont moins d’exemples positifs, ce qui rend leurs seuils et leurs métriques plus sensibles à quelques observations.

## Sélection sur validation

| Candidat | F1 global | Macro-F1 | F1 Threat | F1 Identity hate | F1 Insult |
|---|---:|---:|---:|---:|---:|
| **01 · Bigrammes, poids unitaires** | 62,28 % | 45,35 % | 38,46 % | 24,91 % | 54,26 % |
| 02 · Bigrammes, racine carrée | 59,37 % | 42,00 % | 33,57 % | 23,51 % | 49,96 % |
| 03 · Bigrammes, poids plafonnés et elastic net | 62,54 % | 43,85 % | 32,05 % | 25,23 % | 54,12 % |
| 04 · Bigrammes, retrait des stop words | 50,21 % | 33,61 % | 22,08 % | 16,02 % | 40,50 % |
| 05 · Trigrammes, stop words conservés | 55,27 % | 37,48 % | 35,56 % | 15,63 % | 45,32 % |

Le candidat 01 obtient le meilleur score de sélection (53,82 %). Il a également le meilleur F1 sur `Threat` et `Insult` en validation. L’expérience contrôlée 01/02 indique qu’ajouter la pondération par racine carrée a dégradé les cinq indicateurs du tableau pour cette représentation. Le candidat 03 gagne 0,26 point de F1 global au prix de 1,50 point de macro-F1. Les trigrammes ont été évalués dans une seule combinaison de paramètres.

Les seuils V3 sauvegardés sont 0,22872 pour la toxicité globale, 0,21523 pour `Toxic`, 0,04793 pour `Severe toxic`, 0,19718 pour `Obscene`, 0,02563 pour `Threat`, 0,14022 pour `Insult` et 0,04419 pour `Identity hate`. Les sept classificateurs sélectionnés ont atteint leur limite de 24 itérations. La convergence au-delà de ce budget reste à vérifier.

## Résultats sur le test historique

L’évaluation des artefacts sauvegardés reproduit toutes les matrices de confusion et les métriques d’accuracy, précision, rappel et F1 des rapports V1 et V2. Les valeurs de V2 annoncées correspondent bien à 89,4 % d’accuracy, 48,6 % de précision, 59,4 % de rappel et 53,5 % de F1 après arrondi.

![Comparaison V1, V2 et V3 par F1 et PR-AUC](toxicity-v3-comparison.png)

| Modèle | Étiquette | Accuracy % | Précision % | Rappel % | F1 % | PR-AUC % | ROC-AUC % | TN / FP / FN / TP |
|---|---|---:|---:|---:|---:|---:|---:|---|
| V1 | Globale | 91,48 | 62,06 | 44,02 | 51,51 | 54,53 | 87,88 | 27881 / 887 / 1845 / 1451 |
| V1 | Toxic | 91,86 | 61,28 | 43,03 | 50,56 | 53,33 | 88,12 | 28121 / 843 / 1766 / 1334 |
| V1 | Severe toxic | 98,75 | 26,63 | 15,56 | 19,64 | 14,93 | 87,98 | 31614 / 135 / 266 / 49 |
| V1 | Obscene | 94,64 | 50,19 | 30,99 | 38,32 | 38,25 | 87,49 | 29811 / 530 / 1189 / 534 |
| V1 | Threat | 99,58 | 18,84 | 14,13 | 16,15 | 8,57 | 91,78 | 31916 / 56 / 79 / 13 |
| V1 | Insult | 95,06 | 49,71 | 32,59 | 39,37 | 37,61 | 88,89 | 29967 / 520 / 1063 / 514 |
| V1 | Identity hate | 98,86 | 17,01 | 9,26 | 11,99 | 9,52 | 86,70 | 31672 / 122 / 245 / 25 |
| V2 | Globale | 89,37 | 48,62 | 59,44 | 53,49 | 52,67 | 86,11 | 26698 / 2070 / 1337 / 1959 |
| V2 | Toxic | 90,51 | 50,84 | 55,77 | 53,19 | 51,49 | 86,40 | 27292 / 1672 / 1371 / 1729 |
| V2 | Severe toxic | 98,26 | 19,44 | 24,44 | 21,66 | 14,03 | 84,86 | 31430 / 319 / 238 / 77 |
| V2 | Obscene | 93,21 | 38,34 | 43,41 | 40,72 | 35,18 | 84,36 | 29138 / 1203 / 975 / 748 |
| V2 | Threat | 99,56 | 23,33 | 22,83 | 23,08 | 10,63 | 85,90 | 31903 / 69 / 71 / 21 |
| V2 | Insult | 93,35 | 37,18 | 51,05 | 43,03 | 35,92 | 86,48 | 29127 / 1360 / 772 / 805 |
| V2 | Identity hate | 98,39 | 15,79 | 21,11 | 18,07 | 8,95 | 80,42 | 31490 / 304 / 213 / 57 |
| V3 | Globale | 92,33 | 62,61 | 62,96 | 62,78 | 65,66 | 90,65 | 27529 / 1239 / 1221 / 2075 |
| V3 | Toxic | 92,42 | 60,23 | 63,52 | 61,83 | 64,07 | 90,72 | 27664 / 1300 / 1131 / 1969 |
| V3 | Severe toxic | 98,49 | 32,05 | 47,62 | 38,31 | 28,73 | 92,15 | 31431 / 318 / 165 / 150 |
| V3 | Obscene | 95,80 | 63,62 | 50,84 | 56,52 | 57,61 | 91,48 | 29840 / 501 / 847 / 876 |
| V3 | Threat | 99,60 | 29,89 | 28,26 | 29,05 | 20,81 | 95,35 | 31911 / 61 / 66 / 26 |
| V3 | Insult | 95,45 | 53,34 | 59,29 | 56,16 | 54,44 | 92,47 | 29669 / 818 / 642 / 935 |
| V3 | Identity hate | 98,34 | 19,35 | 30,74 | 23,75 | 13,54 | 87,43 | 31448 / 346 / 187 / 83 |

| Modèle | F1 global, historique | Macro-F1, historique | F1 global, sous-ensemble | Macro-F1, sous-ensemble |
|---|---:|---:|---:|---:|
| V1 | 51,51 % | 29,34 % | 51,43 % | 29,25 % |
| V2 | 53,49 % | 33,29 % | 53,37 % | 33,26 % |
| V3 | 62,78 % | 44,27 % | 62,72 % | 44,23 % |

Le sous-ensemble retire 361 commentaires qui recoupent des textes de l’ancien entraînement ou de la validation. Les 31 703 commentaires restants donnent un classement similaire.

### Précision, rappel et catégories affichées

Au niveau global, V3 détecte 116 vrais positifs supplémentaires et produit 831 faux positifs de moins que V2. Sa précision augmente de 13,99 points et son rappel de 3,52 points. Pour `Threat`, V3 détecte 26 des 92 menaces, contre 21 pour V2, et fait passer les faux positifs de 69 à 61. Pour `Identity hate`, V3 détecte 83 des 270 cas, contre 57, et produit 42 faux positifs supplémentaires. La précision progresse malgré cette hausse, à 19,35 %. Pour `Insult`, V3 détecte 130 vrais positifs supplémentaires avec 542 faux positifs de moins.

Spark affiche les catégories fines uniquement si le classificateur global prédit « toxique ». L’évaluation applique aussi ce filtre aux sorties pour mesurer ce qui est effectivement visible en streaming.

| Catégorie affichée | F1 V1 | F1 V2 | F1 V3 |
|---|---:|---:|---:|
| Threat | 18,31 % | 22,75 % | 29,63 % |
| Identity hate | 12,15 % | 17,71 % | 26,80 % |
| Insult | 39,70 % | 44,73 % | 57,52 % |
| Macro-F1 des six catégories | 29,94 % | 33,88 % | 45,40 % |

## Déploiement et vérifications

V3 a été déployé le 12 décembre 2026 après validation. Il obtient le meilleur F1 global, le meilleur macro-F1 et le meilleur F1 sur chacune des catégories demandées, sur les deux évaluations historiques. Sa faible précision dans les catégories rares reste une limite pour l’interprétation des résultats.

Avant le basculement, un test Structured Streaming isolé a chargé les trois artefacts et confirmé l’égalité des scores avec l’inférence hors ligne et la version transmise dans le document de sortie. Après le basculement, le journal Spark a confirmé le chargement de V3 avec le checkpoint principal `toxicity`. Le rejeu a utilisé un checkpoint dédié dans le même volume.

L’audit avant/après a comparé l’empreinte de chaque enregistrement Kafka et l’identifiant de chaque document Elasticsearch. Les 420 enregistrements de `messages_valid` ont été conservés et les 420 documents historiques ont été mis à jour avec `model_version=v3`. L’index comptait 420 documents de part et d’autre du rejeu, avec zéro doublon d’`event_id`. Les 420 scores ont changé et cinq labels ont changé. Les preuves locales sont dans `models/toxicity_v3-study/deployment-replay.json`.

Le premier redémarrage après le rejeu a rencontré un délai sur une écriture du mapping Elasticsearch. Spark vérifie désormais le mapping au démarrage et retente la lecture si elle dépasse le délai. Le service est reparti sur son checkpoint principal. Les relances du test unitaire de nettoyage, des tests de bout en bout existants et du test Streamlit avec assertion de version V3 ont réussi. Le test Spark isolé V1/V2/V3 a aussi été relancé après déploiement.

Les cinq exemples de démonstration ont été saisis dans Chrome et retrouvés par identifiant dans Kibana. Les commentaires bienveillant, insultant et obscène ont reçu les labels attendus pour ces exemples. Le commentaire menaçant et le commentaire haineux ont été classés non toxiques, avec des scores respectifs de 0,115293 et 0,156500, sous le seuil global de 0,22872. Les cinq sorties réelles figurent dans `models/toxicity_v3-study/deployment-demonstration.json`.

Les paramètres, seuils, métriques par candidat et matrices complètes sont enregistrés dans `models/toxicity_v3-study`. Pour régénérer les graphiques après une évaluation, installez Matplotlib dans votre environnement Python et exécutez `python ml/plot_v3.py`.
