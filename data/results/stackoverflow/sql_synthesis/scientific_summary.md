# Synthèse scientifique Spark SQL — ExpertRank

## Périmètre et validation
2,601,977 utilisateurs, 63,497,050 interactions, 39 contrôles réussis sur les exports locaux et le bilan GraphX.
Les tables Parquet ne sont pas relues ; les tests synthétiques Scala sont une validation séparée.

## Temporalité
Entre 2009 et 2015, le volume annuel augmente de 537.57 %. Les années 2008 et 2016 sont incomplètes.
Mois maximal : 2014-03 (1232781 interactions).
Maximum sur 30 jours : 192902 émetteurs, le 2016-03-04.
Maximum sur 7 jours : 302580 interactions, fenêtre finissant le 2016-03-05.

## Engagement et sessions
Les utilisateurs multi-jours émettent 97.65 % des interactions. Cette concentration ne démontre pas une rétention future.
Nombre de sessions : 37359726. Moyenne : 1.70 interactions par session.
Une session définie par un seuil entre événements ne mesure pas le temps de travail continu.

## Réciprocité
- A2Q : 0.1896 % des arcs distincts sans boucles sont réciproques.
- C2Q : 0.1024 % des arcs distincts sans boucles sont réciproques.
- C2A : 4.0698 % des arcs distincts sans boucles sont réciproques.
- GLOBAL : 38.3773 % des arcs distincts sans boucles sont réciproques.
La réciprocité globale peut réunir des types différents ; elle ne prouve pas une réponse causale ni une conversation suivie.

## Limites
Le MAU est un indicateur glissant des émetteurs, pas de tous les participants. Les fenêtres de 7 jours mesurent les volumes, pas le délai de réponse à une question identifiée. Les caractéristiques ML devront être calculées avant la date de prédiction pour éviter les fuites temporelles.
