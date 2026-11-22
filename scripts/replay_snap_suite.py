
import gzip
import csv
import time
from pathlib import Path
from collections import defaultdict

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data" / "raw" / "sx-mathoverflow-a2q.txt.gz"
INPUT = ROOT / "data" / "streaming" / "input"
CHECKPOINT = ROOT / "data" / "streaming" / "checkpoint"

# Reprendre apres les huit premiers lots
DEBUT_LOT = 8
NB_NOUVEAUX_LOTS = 8

JOURS_PAR_LOT = 14

# Plus lent que notre premier test pour reduire la charge
DELAI_SECONDES = 30


def main():

    print("===== EXPERTRANK - REPRISE STREAMING =====")

    if not SOURCE.exists():
        raise FileNotFoundError("Dataset SNAP introuvable")

    if not (CHECKPOINT / "metadata").exists():
        raise RuntimeError(
            "Checkpoint Spark introuvable. Ne pas continuer."
        )

    # Verifier que les huit premiers fichiers existent
    for i in range(DEBUT_LOT):
        fichier = INPUT / f"batch_{i:04d}.csv"

        if not fichier.exists():
            raise RuntimeError(
                f"Ancien lot manquant : {fichier.name}"
            )

    # Ne jamais ecraser un lot de la nouvelle serie
    for i in range(DEBUT_LOT, DEBUT_LOT + NB_NOUVEAUX_LOTS):
        fichier = INPUT / f"batch_{i:04d}.csv"

        if fichier.exists():
            raise RuntimeError(
                f"Lot deja present : {fichier.name}"
            )

    # Relire les memes donnees historiques
    interactions = []

    with gzip.open(SOURCE, "rt", encoding="utf-8") as f:
        for ligne in f:
            ligne = ligne.strip()

            if not ligne or ligne.startswith("#"):
                continue

            src, dst, ts = map(int, ligne.split()[:3])
            interactions.append((src, dst, ts))

    # Garder le meme tri que le premier simulateur
    interactions.sort(key=lambda x: x[2])

    debut = interactions[0][2]
    secondes_par_lot = JOURS_PAR_LOT * 86400

    lots = defaultdict(list)

    for src, dst, ts in interactions:
        numero = (ts - debut) // secondes_par_lot
        lots[numero].append((src, dst, ts))

    # Selectionner les lots 9 a 16
    numeros = sorted(lots.keys())
    a_envoyer = numeros[
        DEBUT_LOT:DEBUT_LOT + NB_NOUVEAUX_LOTS
    ]

    if len(a_envoyer) != NB_NOUVEAUX_LOTS:
        raise RuntimeError("Pas assez de lots disponibles")

    print("Anciens lots conserves :", DEBUT_LOT)
    print("Nouveaux lots :", len(a_envoyer))

    for index, numero in enumerate(a_envoyer, start=DEBUT_LOT):

        evenements = lots[numero]

        temporaire = INPUT / f".batch_{index:04d}.tmp"
        destination = INPUT / f"batch_{index:04d}.csv"

        with open(
            temporaire,
            "w",
            newline="",
            encoding="utf-8"
        ) as f:
            writer = csv.writer(f)
            writer.writerows(evenements)

        # Rendre le fichier visible une fois termine
        temporaire.replace(destination)

        print(
            f"LOT {index + 1}/16 : "
            f"{destination.name} - "
            f"{len(evenements)} interactions"
        )

        if index < DEBUT_LOT + NB_NOUVEAUX_LOTS - 1:
            time.sleep(DELAI_SECONDES)

    print("===== LOTS 9 A 16 ENVOYES =====")


if __name__ == "__main__":
    main()
