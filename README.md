# ExpertRank ÔÇö Cartographie du r├®seau d'entraide Stack Exchange

**Projet Big Data ┬À Apache Spark ┬À GraphX ┬À Spark SQL ┬À Spark ML ┬À Structured Streaming**  
**Auteure :** Sirine Elhoula ┬À **├ëtablissement :** ITEAM University  
**├ëtat au 22 novembre 2026 :** prototype ex├®cut├® et valid├® sur **Math Overflow** ; passage au dataset **Stack Overflow complet** et optimisation encore ├á r├®aliser.

## 1. Pr├®sentation du projet

**ExpertRank** analyse un r├®seau d'interactions entre utilisateurs de Stack Exchange pour :

1. cartographier les relations entre utilisateurs et rep├®rer les positions influentes ;
2. ├®tudier la structure du r├®seau (composantes, triangles, communaut├®s, chemins) ;
3. suivre l'├®volution temporelle des ├®changes ;
4. pr├®dire la **r├®tention** : un utilisateur actif reviendra-t-il publier dans les 90 jours suivants ? ;
5. actualiser un classement en rejouant les interactions historiques avec Spark Structured Streaming.

Le travail repose sur quatre modules compl├®mentaires : **Spark GraphX**, **Spark SQL**, **Spark ML** et **Spark Structured Streaming**. Le code principal est en **Scala**, ex├®cut├® sur un cluster Apache Spark conteneuris├® avec Docker. Python est utilis├® pour rejouer les ├®v├®nements, v├®rifier ind├®pendamment certains r├®sultats et produire des visualisations.

> **P├®rim├¿tre actuel :** les r├®sultats chiffr├®s ci-dessous ont ├®t├® obtenus sur **Math Overflow**, utilis├® comme jeu pilote. Ils ne doivent pas ├¬tre pr├®sent├®s comme des r├®sultats d├®j├á mesur├®s sur les 63,5 millions d'interactions de Stack Overflow.

## 2. Donn├®es : Stanford SNAP

Source officielle : [Math Overflow temporal network](https://snap.stanford.edu/data/sx-mathoverflow.html) et [Stack Overflow temporal network](https://snap.stanford.edu/data/sx-stackoverflow.html).

Les fichiers sont des r├®seaux **orient├®s et temporels** au format `SRC DST UNIXTS` (identifiant source, identifiant destinataire, timestamp Unix en secondes).

| Type | Signification de la fl├¿che `SRC ÔåÆ DST` |
|---|---|
| `a2q` | `SRC` a r├®pondu ├á une question pos├®e par `DST` |
| `c2q` | `SRC` a comment├® une question pos├®e par `DST` |
| `c2a` | `SRC` a comment├® une r├®ponse r├®dig├®e par `DST` |
| `GLOBAL` | Union des trois types d'interaction |

Les identifiants correspondent aux `OwnerUserId` des exports Stack Exchange. Une m├¬me paire `(SRC, DST)` peut appara├«tre plusieurs fois et ├á des dates diff├®rentes : les donn├®es originales constituent un **multigraphe temporel**. Pour les analyses statiques GraphX, les ├®v├®nements sont regroup├®s par paire orient├®e, avec comme **poids le nombre d'interactions** ; les ├®v├®nements horodat├®s restent disponibles s├®par├®ment pour SQL, ML et Streaming. Les algorithmes standard de GraphX utilis├®s ici (dont PageRank et Triangle Count) n'utilisent pas directement ces poids.

| Dataset | Utilisateurs | Interactions temporelles | Relations statiques distinctes | ├ëtat |
|---|---:|---:|---:|---|
| **Math Overflow** | **24 818** | **506 550** | **239 978** | Prototype test├® |
| **Stack Overflow** | **2 601 977** | **63 497 050** | **36 233 450** | Analyse ├á grande ├®chelle ├á r├®aliser |

**Ne pas ajouter** `sx-mathoverflow.txt.gz` ├á la somme des trois fichiers typ├®s : ce fichier est d├®j├á leur union et provoquerait un double comptage. La m├¬me r├¿gle s'applique ├á Stack Overflow.

### T├®l├®charger les donn├®es du prototype

Depuis PowerShell, ├á la racine du projet :

```powershell
New-Item -ItemType Directory -Force .\data\raw | Out-Null

Invoke-WebRequest "https://snap.stanford.edu/data/sx-mathoverflow-a2q.txt.gz" -OutFile ".\data\raw\sx-mathoverflow-a2q.txt.gz"
Invoke-WebRequest "https://snap.stanford.edu/data/sx-mathoverflow-c2q.txt.gz" -OutFile ".\data\raw\sx-mathoverflow-c2q.txt.gz"
Invoke-WebRequest "https://snap.stanford.edu/data/sx-mathoverflow-c2a.txt.gz" -OutFile ".\data\raw\sx-mathoverflow-c2a.txt.gz"
```

Ces fichiers **ne sont pas inclus dans Git**. Les URLs du grand dataset sont accessibles depuis la [page officielle Stack Overflow](https://snap.stanford.edu/data/sx-stackoverflow.html). La version actuelle du chargeur Scala r├®f├®rence explicitement les fichiers `sx-mathoverflow-*` : **elle doit ├¬tre adapt├®e/param├®tr├®e** avant d'utiliser Stack Overflow complet.

## 3. Environnement de d├®veloppement

### Configuration utilis├®e pour le prototype

| ├ël├®ment | Version / configuration |
|---|---|
| OS h├┤te | Windows 11 + WSL2 |
| Conteneurs | Docker Desktop (moteur 29.5.2 utilis├® durant le d├®veloppement) |
| Docker Compose | v5.1.4 utilis├® durant le d├®veloppement |
| Apache Spark | **3.5.7**, image `apache/spark:3.5.7` |
| Scala | **2.12.18** (version du projet) |
| sbt | **1.10.11**, via image Docker `sbtscala/scala-sbt:eclipse-temurin-17_1.x` |
| Java | Inclus dans les conteneurs (Java 17 pour la compilation sbt ; JVM Spark dans son image) |
| Python | **3.11.9** utilis├® pour les scripts locaux |
| Spark ML | D├®pendance Spark MLlib 3.5.7 |
| Matplotlib, Pillow | Visualisations et export GIF |
| Git | Gestion des versions et publication sur GitHub |
| VS Code | ├ëditeur recommand├®, facultatif |

**├Ç installer sur Windows pour reproduire le prototype :**

- Git : https://git-scm.com/downloads
- Docker Desktop : https://www.docker.com/products/docker-desktop/ (activer le backend WSL2 et d├®marrer Docker Desktop)
- Python 3.11 : https://www.python.org/downloads/ (ajouter Python au `PATH`)
- VS Code (facultatif) : https://code.visualstudio.com/

Si **WSL2 n'est pas encore activ├®**, ouvrir PowerShell **en administrateur** :

```powershell
wsl --install
wsl --set-default-version 2
wsl --status
```

Red├®marrer Windows si l'installation le demande, puis v├®rifier que Docker Desktop utilise le moteur **WSL2**.

**Il n'est pas n├®cessaire d'installer Spark, Scala, sbt ou Java manuellement sur Windows** pour suivre les commandes Docker de ce d├®p├┤t ; les images Docker fournissent ces outils. Les versions indiqu├®es sont celles de l'environnement de d├®veloppement valid├®, pas des versions minimales universelles.

La machine de d├®veloppement disposait de **24 Go de RAM**. Le cluster pilote est configur├® avec **1 Master et 2 Workers**, environ **2 c┼ôurs et 2 Go de m├®moire par Worker** (4 c┼ôurs et 4 Go c├┤t├® Workers au total). Le grand jeu Stack Overflow n├®cessitera de revoir les ressources et les partitions.

Pour les scripts de visualisation :

```powershell
python -m pip install matplotlib pillow
```

V├®rifications facultatives :

```powershell
git --version
python --version
docker --version
docker compose version
```

## 4. Arborescence principale

```text
ExpertRank/
Ôö£ÔöÇÔöÇ docker-compose.yml
Ôö£ÔöÇÔöÇ build.sbt
Ôö£ÔöÇÔöÇ project/
Ôöé   ÔööÔöÇÔöÇ build.properties
Ôö£ÔöÇÔöÇ src/main/scala/expertrank/
Ôöé   Ôö£ÔöÇÔöÇ GraphXMiniTest.scala
Ôöé   Ôö£ÔöÇÔöÇ SnapGraphLoader.scala
Ôöé   Ôö£ÔöÇÔöÇ GraphXAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ GraphComparison.scala
Ôöé   Ôö£ÔöÇÔöÇ GraphStructureComparison.scala
Ôöé   Ôö£ÔöÇÔöÇ DegreeDistribution.scala
Ôöé   Ôö£ÔöÇÔöÇ TemporalAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ UserActivityProfiles.scala
Ôöé   Ôö£ÔöÇÔöÇ UserEngagementAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ RetentionDataset.scala
Ôöé   Ôö£ÔöÇÔöÇ RetentionChronological.scala
Ôöé   Ôö£ÔöÇÔöÇ HistoricalGraphFeatures.scala
Ôöé   Ôö£ÔöÇÔöÇ LogisticRegressionAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ RandomForestAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ GBTAnalysis.scala
Ôöé   Ôö£ÔöÇÔöÇ MLModelComparison.scala
Ôöé   Ôö£ÔöÇÔöÇ PrecisionRecallCurves.scala
Ôöé   Ôö£ÔöÇÔöÇ FinalModelEvaluation.scala
Ôöé   ÔööÔöÇÔöÇ StreamingExperts.scala
Ôö£ÔöÇÔöÇ scripts/
Ôöé   Ôö£ÔöÇÔöÇ plot_precision_recall.py
Ôöé   Ôö£ÔöÇÔöÇ replay_snap.py
Ôöé   Ôö£ÔöÇÔöÇ replay_snap_suite.py
Ôöé   Ôö£ÔöÇÔöÇ validate_streaming.py
Ôöé   ÔööÔöÇÔöÇ animate_streaming.py
ÔööÔöÇÔöÇ data/                         # Fichiers locaux, non versionn├®s
    Ôö£ÔöÇÔöÇ raw/                      # SNAP .txt.gz
    Ôö£ÔöÇÔöÇ results/                  # CSV, Parquet, figures, mod├¿les
    ÔööÔöÇÔöÇ streaming/
        Ôö£ÔöÇÔöÇ input/                # Fichiers de microbatches
        ÔööÔöÇÔöÇ checkpoint/           # ├ëtat de Structured Streaming
```

> Cette arborescence pr├®sente les fichiers d├®velopp├®s dans les ├®tapes du projet. V├®rifier la pr├®sence des fichiers optionnels sur la branche avant de les utiliser. Le dossier `data/` est cr├®├® localement et n'est pas livr├® avec les donn├®es ni les sorties.

## 5. Installation et d├®marrage du cluster

### 5.1 Cloner la branche de d├®veloppement

```powershell
git clone --branch feature/expertrank https://github.com/sirine175/ExpertRank.git
cd ExpertRank
```

### 5.2 Cr├®er les dossiers locaux

```powershell
New-Item -ItemType Directory -Force .\data\raw, .\data\results, .\data\streaming\input, .\data\streaming\checkpoint | Out-Null
```

T├®l├®charger ensuite les trois fichiers SNAP Math Overflow, comme indiqu├® en section 2.

### 5.3 D├®marrer Spark

D├®marrer Docker Desktop, puis :

```powershell
docker compose up -d
docker compose ps
```

Points d'acc├¿s configur├®s durant le d├®veloppement :

| Service | Acc├¿s |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Worker 1 UI | http://localhost:8081 |
| Worker 2 UI | http://localhost:8082 |
| Spark Master interne | `spark://spark-master:7077` |

Attendre que les deux Workers soient connect├®s avant les traitements. Le fichier `docker-compose.yml` est la r├®f├®rence pour les noms de conteneurs, volumes et ports effectifs.

### 5.4 Compiler le projet Scala

La compilation est effectu├®e dans un conteneur sbt (les d├®pendances Spark sont d├®clar├®es en scope `Provided` dans `build.sbt`) :

```powershell
docker run --rm -v "${PWD}:/app" -v expertrank-sbt-cache:/home/sbtuser/.cache -v expertrank-sbt-home:/home/sbtuser/.sbt -w /app sbtscala/scala-sbt:eclipse-temurin-17_1.x sbt package
```

Fichier produit : `target/scala-2.12/expertrank_2.12-1.0.0.jar`.

Copier le JAR dans le Master :

```powershell
docker cp .\target\scala-2.12\expertrank_2.12-1.0.0.jar expertrank-spark-master:/tmp/expertrank.jar
```

### 5.5 Lancer un programme Scala

Dans PowerShell, renseigner le nom de la classe principale :

```powershell
$classe = "expertrank.SnapGraphLoader"

docker exec expertrank-spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --class $classe `
  --conf spark.driver.host=spark-master `
  --conf spark.driver.bindAddress=0.0.0.0 `
  --executor-memory 1g `
  --total-executor-cores 4 `
  /tmp/expertrank.jar
```

Pour un autre module, **changer uniquement `$classe`**, par exemple `"expertrank.TemporalAnalysis"`. Lancer les traitements s├®quentiellement sur le petit cluster afin de limiter les conflits de ressources.

## 6. Ordre conseill├® d'ex├®cution des modules

Les modules ind├®pendants partagent le m├¬me chargeur SNAP. Les modules ML ont des d├®pendances d'ex├®cution entre leurs fichiers Parquet et r├®sultats.

| Ordre | Classe principale (pr├®fixe `expertrank.`) | Fonction / sortie principale |
|---:|---|---|
| 1 | `SnapGraphLoader` | Lire A2Q/C2Q/C2A ; contr├┤ler les tailles des graphes |
| 2 | `GraphXAnalysis` | PageRank, degr├®s, CC, SCC, triangles, LPA, Pregel sur A2Q |
| 3 | `GraphComparison` | Tailles + classements par type ; `graph_comparison/`, `top_graph_metrics/` |
| 4 | `GraphStructureComparison` | CC, SCC, triangles, LPA des 4 graphes ; `graph_structure/` |
| 5 | `DegreeDistribution` | Distributions IN / OUT / TOTAL ; `degree_distribution/` |
| 6 | `TemporalAnalysis` | ├ëv├®nements mensuels et utilisateurs trimestriels |
| 7 | `UserActivityProfiles` | Profils d'activit├® CSV et Parquet |
| 8 | `UserEngagementAnalysis` | Utilisateurs occasionnels et r├®ciprocit├® |
| 9 | `RetentionDataset` | Un snapshot temporel initial, pour contr├┤le |
| 10 | `RetentionChronological` | Snapshots historiques + splits train/validation/test |
| 11 | `HistoricalGraphFeatures` | Features GraphX calcul├®es dans le pass├® + jointure ML |
| 12 | `LogisticRegressionAnalysis` | Deux mod├¿les LR ; m├®triques de validation |
| 13 | `RandomForestAnalysis` | Deux mod├¿les RF ; m├®triques de validation |
| 14 | `GBTAnalysis` | Deux mod├¿les GBT ; m├®triques de validation |
| 15 | `MLModelComparison` | Comparer les six configurations |
| 16 | `PrecisionRecallCurves` | Exporter les points des six courbes PR |
| 17 | `FinalModelEvaluation` | ├ëvaluer le mod├¿le GBT + GraphX s├®lectionn├® sur Test |
| 18 | `StreamingExperts` | Flux A2Q en cours d'ex├®cution (terminal d├®di├®) |

Les sorties sont enregistr├®es localement sous `data/results/` ; elles sont **exclues du d├®p├┤t Git** pour ├®viter de versionner des fichiers volumineux ou r├®g├®n├®rables.

## 7. Spark Streaming : reproduction de la d├®monstration

**Pour une premi├¿re ex├®cution dans un clone neuf** (dossiers d'entr├®e et de checkpoint vides) :

1. D├®marrer le cluster et compiler/copier le JAR (section 5).
2. Dans **PowerShell 1**, d├®marrer le programme Streaming :

```powershell
docker exec -it expertrank-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --class expertrank.StreamingExperts --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --executor-memory 1g --total-executor-cores 4 /tmp/expertrank.jar
```

3. Conserver PowerShell 1 ouvert. Dans **PowerShell 2**, envoyer les **8 premiers lots** :

```powershell
python .\scripts\replay_snap.py
```

4. Pour continuer avec les **lots 9 ├á 16**, conserver le m├¬me checkpoint et les huit premiers fichiers, puis lancer :

```powershell
python .\scripts\replay_snap_suite.py
```

5. V├®rifier le Top 10 du dernier microbatch contre un comptage Python ind├®pendant :

```powershell
python .\scripts\validate_streaming.py | Tee-Object -FilePath .\data\results\streaming_validation.txt
```

6. G├®n├®rer les visuels, lorsque les sorties sont disponibles :

```powershell
python .\scripts\plot_precision_recall.py
python .\scripts\animate_streaming.py
```

Le script d'animation vise ├á cr├®er `data/results/streaming_top10.gif` et `streaming_top10_final.png` ; **sa r├®ussite finale reste ├á confirmer** dans l'historique du projet. Les scripts de reprise refusent les lots d├®j├á pr├®sents : ils sont con├ºus pour ├¬tre jou├®s **dans cet ordre**, et non relanc├®s ind├®finiment dans le m├¬me dossier.

**Important sur les checkpoints :** conserver `data/streaming/checkpoint/` pour reprendre la m├¬me requ├¬te apr├¿s un arr├¬t. Ne pas supprimer les fichiers d'entr├®e correspondants pendant une reprise. Si la d├®finition de la requ├¬te change, pr├®voir un **nouvel emplacement de checkpoint et un nouveau dossier d'entr├®e** ; ne pas r├®utiliser aveugl├®ment l'ancien ├®tat. Le trigger de 5 secondes avait parfois produit l'avertissement `Current batch is falling behind` : des optimisations restent n├®cessaires.

Le Top 10 actuel compte les **r├®ponses re├ºues par `DST`** sur des fen├¬tres de 28 jours glissant par pas de 7 jours. Il classe donc les **auteurs de questions ayant re├ºu des r├®ponses**, pas directement les meilleurs r├®pondants (`SRC`).

## 8. Travaux r├®alis├®s et r├®sultats

### GraphX ÔÇö premi├¿re version ex├®cut├®e

- [x] Cluster Docker Spark Standalone et programmes Scala compil├®s/ex├®cut├®s.
- [x] Lecture du multigraphe temporel A2Q, C2Q, C2A et construction du graphe global.
- [x] Agr├®gation des interactions r├®p├®t├®es : poids = nombre d'├®v├®nements par paire orient├®e.
- [x] In-/Out-Degree et distributions des degr├®s (avec degr├®s nuls sur les sommets pr├®sents).
- [x] PageRank avec tol├®rance initiale `0.001` et comparaison avec In-Degree.
- [x] Connected Components et Strongly Connected Components.
- [x] Triangle Count et Label Propagation.
- [x] Algorithme Pregel personnalis├® de plus courts chemins dirig├®s.
- [x] Comparaisons A2Q/C2Q/C2A/GLOBAL et exports CSV.

### Spark SQL ÔÇö analyses ex├®cut├®es

- [x] Nombre d'interactions par mois et type.
- [x] Utilisateurs distincts actifs par trimestre.
- [x] Profils : premi├¿re/derni├¿re activit├®, jours actifs, interactions A2Q/C2Q/C2A ├®mises et re├ºues.
- [x] Part d'utilisateurs occasionnels (d├®finis ici comme actifs **un seul jour**).
- [x] Taux de r├®ciprocit├® des relations orient├®es distinctes (hors auto-relations).

### Spark ML ÔÇö six exp├®riences de validation

R├®tention : `label=1` si un utilisateur ayant publi├® dans les **180 jours pass├®s** publie de nouveau dans les **90 jours futurs**. Les caract├®ristiques temporelles et GraphX historiques sont calcul├®es **avant** chaque date de r├®f├®rence. Les dates sont divis├®es chronologiquement entre **train, validation et test**.

| Algorithme | Configuration | AUC-ROC Validation | AUC-PR Validation |
|---|---|---:|---:|
| Logistic Regression | Sans GraphX | 0.8087 | 0.7604 |
| Logistic Regression | Avec GraphX | 0.8134 | 0.7639 |
| Random Forest | Sans GraphX | 0.8258 | 0.7778 |
| Random Forest | Avec GraphX | 0.8299 | 0.7819 |
| GBT | Sans GraphX | 0.8296 | 0.7806 |
| **GBT** | **Avec GraphX** | **0.8349** | **0.7825** |

**Meilleur mod├¿le sur validation : GBT avec GraphX.** Les am├®liorations sont modestes ; elles ne prouvent pas encore une g├®n├®ralisation au grand Stack Overflow. Les courbes pr├®cision-rappel ont ├®t├® g├®n├®r├®es. Le programme `FinalModelEvaluation` a ├®t├® ex├®cut├® ; **ses scores Test exacts doivent encore ├¬tre report├®s** dans la documentation depuis `data/results/final_test_metrics/`.

### Streaming ÔÇö premi├¿re validation r├®ussie

- [x] Simulation chronologique A2Q par fichiers, huit premiers lots puis huit lots suppl├®mentaires.
- [x] Fen├¬tres glissantes (28 jours / pas de 7 jours), mise ├á jour du Top 10.
- [x] ├ëcriture des classements par microbatch.
- [x] **16 lots historiques envoy├®s** ; dernier microbatch valid├® : `batch_15`.
- [x] V├®rification ind├®pendante Python : **Top 10 identique 10/10** sur la derni├¿re fen├¬tre.
- [x] Preuve enregistr├®e dans `data/results/streaming_validation.txt` (fichier local non commit├®).
- [ ] Animation GIF : script pr├®par├®, ex├®cution finale non confirm├®e.

Dans la derni├¿re v├®rification, l'utilisateur `828` occupait la premi├¿re position avec **21 r├®ponses re├ºues** sur la fen├¬tre consid├®r├®e. Il s'agit de r├®ponses **re├ºues** par ses questions, pas de r├®ponses qu'il a r├®dig├®es.

## 9. Travail restant ÔÇö feuille de route

### Priorit├® 1 ÔÇö Cl├┤turer proprement le prototype Math Overflow

- [ ] V├®rifier et documenter l'animation GIF des classements Streaming.
- [ ] R├®cup├®rer les m├®triques exactes du **jeu Test** (AUC-ROC, AUC-PR, F1, matrice de confusion) et les comparer ├á Validation.
- [ ] V├®rifier la reproductibilit├® des scripts, param├¿tres et d├®pendances depuis un clone propre.
- [ ] Renforcer la validation des fen├¬tres Streaming, des red├®marrages/checkpoints et du comptage des ├®v├®nements.

### Priorit├® 2 ÔÇö Compl├®ter la rigueur scientifique

- [ ] Tester la sensibilit├® aux param├¿tres de convergence de PageRank, au nombre d'it├®rations SCC et ├á LPA.
- [ ] Comparer les classements **r├®pondants (`SRC`)** et **destinataires (`DST`)**, et calculer/├®tudier le PageRank sur le graphe invers├® pour les contributeurs.
- [ ] Justifier l'agr├®gation, les poids, les boucles, la suppression des doublons et les limites des m├®triques non pond├®r├®es.
- [ ] V├®rifier l'absence de fuite temporelle dans toutes les caract├®ristiques ML, pr├®senter le protocole train/validation/test et discuter les limites des r├®sultats.

### Priorit├® 3 ÔÇö Passage au dataset Stack Overflow complet

- [ ] T├®l├®charger les fichiers typ├®s Stack Overflow depuis SNAP et param├®trer les chemins d'entr├®e.
- [ ] Pr├®parer un stockage lisible efficacement ├á grande ├®chelle (d├®compression/partitionnement adapt├®, conversion Parquet si pertinente).
- [ ] Tester progressivement les modules sur des sous-ensembles, puis sur les **63 497 050 interactions**.
- [ ] Mesurer m├®moire, partitions, temps d'ex├®cution, d├®s├®quilibres (skew) et stabilit├® du cluster ; ajuster les ressources.
- [ ] Optimiser le Streaming : cadence de replay, gestion de l'├®tat, ├®v├®nements tardifs et strat├®gie de checkpoint.

### Priorit├® 4 ÔÇö Livrables acad├®miques

- [ ] Rapport scientifique : objectifs, architecture, choix techniques, m├®thodes, tableaux, graphiques, interpr├®tations, limites.
- [ ] Sch├®ma d'architecture Master / Workers / GraphX / SQL / ML / Streaming.
- [ ] Guide de d├®monstration reproductible, exemples d'entr├®es/sorties, captures d'├®cran et r├®sultats annot├®s.
- [ ] V├®rification de bout en bout sur la branche GitHub avant livraison finale.

## 10. Arr├¬t et red├®marrage

Arr├¬ter une application Streaming interactive dans son terminal avec **`Ctrl+C`**, puis arr├¬ter les conteneurs sans supprimer les donn├®es :

```powershell
docker compose stop
```

Pour reprendre ult├®rieurement :

```powershell
cd "$HOME\ExpertRank"
docker compose up -d
docker compose ps
```

Relancer ensuite le `spark-submit` voulu (section 5 ou section 7). **Ne pas supprimer les checkpoints et lots encore n├®cessaires.**

## 11. GitHub et confidentialit├® des donn├®es

Branche de travail : **`feature/expertrank`**. D├®p├┤t : `https://github.com/sirine175/ExpertRank`.

Pour enregistrer une modification du README sur cette branche :

```powershell
git switch feature/expertrank
git add README.md
git commit -m "docs: documenter environnement, execution et avancement ExpertRank"
git push -u origin feature/expertrank
```

Les dossiers `data/raw/`, `data/results/`, `data/streaming/`, les checkpoints, les artefacts `target/`, les environnements Python et les fichiers `.env` doivent rester exclus du Git. V├®rifier `git status` avant chaque commit. **Ne pas publier de jetons, mots de passe ni de fichiers personnels.** Les sorties ignor├®es par Git peuvent ├¬tre reg├®n├®r├®es en ex├®cutant les programmes dans l'ordre appropri├®.

## 12. R├®f├®rences

1. [Stanford SNAP ÔÇö Math Overflow temporal network](https://snap.stanford.edu/data/sx-mathoverflow.html)
2. [Stanford SNAP ÔÇö Stack Overflow temporal network](https://snap.stanford.edu/data/sx-stackoverflow.html)
3. Paranjape, A., Benson, A. R. et Leskovec, J. (2017). *Motifs in Temporal Networks*. WSDM 2017.
4. [Apache Spark 3.5 documentation](https://spark.apache.org/docs/3.5.7/)

---

**ExpertRank** ÔÇö Une premi├¿re impl├®mentation distribu├®e valid├®e sur Math Overflow, en cours de g├®n├®ralisation et de finalisation pour Stack Overflow.
## État d'avancement — 30 novembre 2026

### Environnement technique

- Apache Spark 3.5.7
- Scala 2.12.18
- sbt 1.10.11
- Python 3.11
- Docker Desktop et WSL2
- Cluster Spark Standalone : 1 master et 2 workers
- GraphX, Spark SQL, Spark MLlib et Structured Streaming

### Dataset Stack Overflow — SNAP Stanford

| Graphe | Utilisateurs | Arcs agrégés | Interactions originales |
|---|---:|---:|---:|
| A2Q | 2 464 606 | 16 266 395 | 17 823 525 |
| C2Q | 1 655 353 | 11 226 829 | 20 268 151 |
| C2A | 1 646 338 | 11 370 342 | 25 405 374 |
| GLOBAL | 2 601 977 | 36 233 450 | 63 497 050 |

Les interactions multiples sont agrégées par couple orienté source-destination. Le poids représente le nombre d'interactions originales. Les données temporelles originales sont conservées séparément.

### Avancement GraphX

| Fonctionnalité | A2Q | C2Q | C2A | GLOBAL |
|---|---|---|---|---|
| Construction | OK | OK | OK | OK |
| Degrés simples et pondérés | OK | OK | OK | OK |
| Distributions des degrés | OK | OK | OK | OK |
| PageRank | OK | OK | OK | OK |
| Comparaison PageRank/InDegree | OK | OK | OK | OK |
| Connected Components | OK | OK | OK | OK |
| Strongly Connected Components | OK | OK | En cours | À faire |
| Triangle Counting | OK | À faire | À faire | À faire |
| Label Propagation | OK | À faire | À faire | À faire |

**Avancement GraphX : 28 blocs validés sur 36, soit 77,78 %.**

Ce pourcentage concerne uniquement la matrice des traitements GraphX et non l'intégralité du projet.

### Principaux programmes Scala ajoutés

| Fichier | Rôle |
|---|---|
| StackOverflowMultiGraphPreparation.scala | Construction des quatre graphes |
| StackOverflowMultiDegreeAnalysis.scala | Calcul des degrés et distributions |
| StackOverflowMultiPageRank.scala | PageRank multi-graphe |
| StackOverflowPageRankV4.scala | PageRank itératif avec sauvegardes intermédiaires |
| StackOverflowGlobalPageRankV3.scala | PageRank GLOBAL avec reprise et contrôle de convergence |
| StackOverflowMultiPageRankComparison.scala | Comparaison PageRank et InDegree |
| StackOverflowMultiConnectedComponents.scala | Composantes connexes |
| StackOverflowStronglyConnectedComponentsV3.scala | SCC A2Q avec validation indépendante |
| StackOverflowMultiSCCTrim.scala | Phase A : réduction exacte du graphe |
| StackOverflowMultiSCCPivot.scala | Phase B : Pregel et SCC résiduelles |
| StackOverflowMultiSCCValidation.scala | Phase C : validation exacte par Kosaraju |
| StackOverflowTriangleCounting.scala | Détection des triangles |
| StackOverflowLabelPropagation.scala | Détection des communautés |
| StackOverflowContributorRanking.scala | Analyse du classement des contributeurs |

Les anciennes versions des algorithmes sont conservées pour documenter les expérimentations et les difficultés rencontrées.

### Optimisations et fiabilité

- Partitionnement GraphX EdgePartition2D.
- Agrégation des interactions multiples.
- Sauvegardes intermédiaires pour les calculs longs.
- Reprise du calcul PageRank GLOBAL.
- Contrôle de convergence PageRank avec une tolérance de 0,001.
- Réduction exacte des graphes pour le calcul SCC.
- Propagation Pregel bidirectionnelle depuis un pivot.
- Calcul SCC natif sur le graphe résiduel.
- Validation indépendante par Kosaraju sur le graphe original.
- Vérification des identifiants, de la couverture des utilisateurs et de la cohérence des résultats.

### Résultats Connected Components

| Graphe | Nombre de CC | Plus grande CC |
|---|---:|---:|
| A2Q | 45 250 | 2 404 691 |
| C2Q | 29 274 | 1 624 455 |
| C2A | 14 151 | 1 624 281 |
| GLOBAL | 23 580 | 2 572 345 |

### Résultats Strongly Connected Components

| Graphe | Nombre de SCC | Plus grande SCC | Singletons |
|---|---:|---:|---:|
| A2Q | 2 053 525 | 410 682 | 2 053 139 |
| C2Q | 1 486 812 | 168 479 | 1 486 751 |
| C2A | En cours | — | — |
| GLOBAL | À faire | — | — |

Les résultats A2Q et C2Q ont été validés indépendamment par Kosaraju, avec zéro utilisateur en désaccord.

### Prototype Math Overflow

Le prototype a permis de tester les traitements suivants avant leur application au dataset complet Stack Overflow :

- Construction et analyse GraphX.
- Analyse temporelle avec Spark SQL.
- Prédiction de la rétention avec Logistic Regression, Random Forest et Gradient-Boosted Trees.
- Comparaison des modèles avec et sans caractéristiques GraphX.
- Simulation chronologique du flux d'interactions.
- Classement dynamique et animation du Top 10.

### Travaux restants

- [ ] SCC C2A.
- [ ] SCC GLOBAL.
- [ ] Triangle Counting C2Q.
- [ ] Triangle Counting C2A.
- [ ] Triangle Counting GLOBAL.
- [ ] Label Propagation C2Q.
- [ ] Label Propagation C2A.
- [ ] Label Propagation GLOBAL.
- [ ] Synthèse comparative des quatre graphes.
- [ ] Finalisation des analyses temporelles sur Stack Overflow.
- [ ] Construction et validation du dataset de rétention Stack Overflow.
- [ ] Entraînement et évaluation chronologique des modèles ML sur Stack Overflow.
- [ ] Finalisation du streaming sur Stack Overflow.
- [ ] Visualisations, rapport et préparation de la soutenance.

### Gestion des données et collaboration

Les datasets volumineux, les résultats générés, les logs, les checkpoints et les fichiers compilés ne sont pas déposés sur GitHub.

Le dépôt contient principalement le code source, les scripts de préparation et de visualisation, les configurations et la documentation.

Branche de développement : `sirine`.


## Mise à jour du 6 décembre 2026 — Finalisation GraphX

### État d'avancement

Les 36 blocs de calcul de la matrice GraphX sont terminés et validés sur le dataset Stack Overflow.

| Fonctionnalité | A2Q | C2Q | C2A | GLOBAL |
|---|---|---|---|---|
| Construction | OK | OK | OK | OK |
| Degrés simples et pondérés | OK | OK | OK | OK |
| Distributions | OK | OK | OK | OK |
| PageRank | OK | OK | OK | OK |
| Comparaison PageRank/InDegree | OK | OK | OK | OK |
| Connected Components | OK | OK | OK | OK |
| Strongly Connected Components | OK | OK | OK | OK |
| Triangle Counting | OK | OK | OK | OK |
| Label Propagation | OK | OK | OK | OK |

**Avancement de la matrice GraphX : 100 % (36/36).**

### Résultats scientifiques définitifs

| Indicateur | A2Q | C2Q | C2A | GLOBAL |
|---|---:|---:|---:|---:|
| Utilisateurs | 2464606 | 1655353 | 1646338 | 2601977 |
| Interactions | 17823525 | 20268151 | 25405374 | 63497050 |
| Arcs orientés agrégés | 16266395 | 11226829 | 11370342 | 36233450 |
| Composantes connexes | 45250 | 29274 | 14151 | 23580 |
| Composantes fortement connexes | 2053525 | 1486812 | 1235049 | 953658 |
| Triangles uniques | 11374699 | 4962223 | 30730001 | 114206974 |
| Communautés LPA | 99412 | 54301 | 35307 | 37732 |

### Validation des SCC

Les quatre graphes ont été validés indépendamment par l'algorithme de Kosaraju.

La stratégie adoptée combine :

- Une réduction exacte par Trim.
- Une propagation bidirectionnelle avec Pregel.
- Un calcul GraphX SCC sur le graphe résiduel.
- Une validation indépendante sur le graphe original.

Pour GLOBAL, les 36233450 arcs originaux ont été vérifiés sans aucun désaccord dans les affectations des utilisateurs.

### Triangle Counting

| Indicateur | A2Q | C2Q | C2A | GLOBAL |
|---|---:|---:|---:|---:|
| Clustering local moyen (%) | 1,4911 | 2,8832 | 5,3457 | 9,2731 |
| Transitivité globale (%) | 0,4730 | 0,1849 | 1,5066 | 1,0528 |

La combinaison des trois types d'interactions révèle au moins 67140051 triangles absents des graphes individuels.

### Détection des communautés

| Indicateur | A2Q | C2Q | C2A | GLOBAL |
|---|---:|---:|---:|---:|
| Communautés | 99412 | 54301 | 35307 | 37732 |
| Plus grande communauté | 2158517 | 1006129 | 1583499 | 2533089 |
| Modularité | 0,013502 | 0,056813 | 0,002090 | 0,000778 |

Le protocole utilise cinq itérations de Label Propagation pour chacun des quatre graphes.

Les invariants de calcul sont respectés. Cependant, les faibles valeurs de modularité indiquent une séparation communautaire limitée. La convergence et l'optimalité des partitions ne sont pas garanties.

### Nouveaux programmes

| Fichier | Fonction |
|---|---|
| StackOverflowMultiTriangleCounting.scala | Comptage des triangles et analyse du clustering |
| StackOverflowMultiLabelPropagation.scala | Détection et évaluation des communautés |
| summarize_graphx.py | Centralisation automatique des résultats GraphX |
| plot_graphx_synthesis.py | Génération de 14 visualisations scientifiques |

### Génération de la synthèse et des visualisations

Depuis la racine du projet :

```powershell
python .\scripts\summarize_graphx.py
python .\scripts\plot_graphx_synthesis.py
```

Ces scripts exploitent les résultats précédemment sauvegardés sans relancer les calculs Spark.

La synthèse comparative et les 14 visualisations ont été générées avec succès le 6 décembre 2026.

### Travaux restants sur Stack Overflow

- [x] Préparation des données.
- [x] Construction des quatre graphes.
- [x] Calculs GraphX.
- [x] Validation des résultats.
- [x] Synthèse comparative.
- [x] Visualisations scientifiques GraphX.
- [ ] Spark SQL : analyses temporelles.
- [ ] Spark MLlib : prédiction de la rétention.
- [ ] Comparaison des modèles avec et sans caractéristiques GraphX.
- [ ] Structured Streaming : classement dynamique.
- [ ] Rapport final et préparation de la soutenance.

Les analyses Spark SQL, Machine Learning et Streaming ont déjà été expérimentées sur le prototype Math Overflow. Leur application au dataset complet Stack Overflow reste à réaliser.

Le taux de 100 % concerne exclusivement la matrice des traitements GraphX et non la totalité du projet ExpertRank.