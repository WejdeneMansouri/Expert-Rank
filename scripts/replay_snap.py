
import gzip
import csv
import time
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone

# Dossier principal du projet
ROOT = Path(__file__).resolve().parents[1]

# Vrai fichier Stanford SNAP
SOURCE = (
    ROOT / "data" / "raw" /
    "sx-mathoverflow-a2q.txt.gz"
)

# Dossier surveille par Spark Streaming
INPUT = ROOT / "data" / "streaming" / "input"

# Configuration du premier test
JOURS_PAR_LOT = 14
DELAI_SECONDES = 7
MAX_LOTS = 8

def main():

    INPUT.mkdir(parents=True, exist_ok=True)

    if not SOURCE.exists():
        raise FileNotFoundError(
            f"Fichier SNAP introuvable : {SOURCE}"
        )

    # Eviter de melanger deux executions
    anciens_fichiers = list(INPUT.glob("*.csv"))

    if anciens_fichiers:
        raise RuntimeError(
            "Le dossier streaming/input contient deja "
            "des fichiers CSV. Il faut utiliser un dossier "
            "et un checkpoint propres avant un nouveau replay."
        )

    print("===== EXPERTRANK - SIMULATEUR SNAP =====")

    # 1. Lire le fichier historique
    interactions = []

    with gzip.open(SOURCE, "rt", encoding="utf-8") as f:
        for ligne in f:

            ligne = ligne.strip()

            if not ligne or ligne.startswith("#"):
                continue

            morceaux = ligne.split()

            src = int(morceaux[0])
            dst = int(morceaux[1])
            timestamp = int(morceaux[2])

            interactions.append(
                (src, dst, timestamp)
            )

    print("Interactions chargees :", len(interactions))

    if not interactions:
        raise RuntimeError("Aucune interaction trouvee")

    # 2. Trier selon le timestamp historique
    interactions.sort(
        key=lambda evenement: evenement[2]
    )

    print("Tri chronologique termine")

    # 3. Regrouper en periodes historiques de 14 jours
    debut = interactions[0][2]

    secondes_par_lot = JOURS_PAR_LOT * 86400

    lots = defaultdict(list)

    for src, dst, timestamp in interactions:

        numero_lot = (
            timestamp - debut
        ) // secondes_par_lot

        lots[numero_lot].append(
            (src, dst, timestamp)
        )

    numeros = sorted(lots.keys())

    # Premier test : seulement huit lots non vides
    numeros = numeros[:MAX_LOTS]

    print("Lots a envoyer :", len(numeros))
    print("Delai entre les lots :", DELAI_SECONDES, "s")

    # 4. Envoyer les lots progressivement
    for index, numero in enumerate(numeros):

        evenements = lots[numero]

        # Ecriture temporaire : Spark ne doit pas
        # lire un fichier encore en cours d'ecriture
        temporaire = INPUT / f".batch_{index:04d}.tmp"

        destination = INPUT / f"batch_{index:04d}.csv"

        with open(
            temporaire,
            "w",
            newline="",
            encoding="utf-8"
        ) as f:

            writer = csv.writer(f)

            # Format exact attendu par Spark :
            # SRC,DST,UNIXTS, sans en-tete
            writer.writerows(evenements)

        # Rendre le lot visible en une seule operation
        temporaire.replace(destination)

        premiere_date = datetime.fromtimestamp(
            evenements[0][2],
            tz=timezone.utc
        )

        derniere_date = datetime.fromtimestamp(
            evenements[-1][2],
            tz=timezone.utc
        )

        print()
        print(f"===== LOT {index + 1}/{len(numeros)} =====")
        print("Fichier :", destination.name)
        print("Interactions :", len(evenements))
        print("Debut UTC :", premiere_date)
        print("Fin UTC :", derniere_date)
        print("Lot envoye a Spark !")

        if index < len(numeros) - 1:
            time.sleep(DELAI_SECONDES)

    print()
    print("===== SIMULATION TERMINEE =====")


if __name__ == "__main__":
    main()
