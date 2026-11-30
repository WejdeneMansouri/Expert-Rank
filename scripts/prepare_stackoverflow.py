
import gzip
from pathlib import Path
from itertools import islice

ROOT = Path(__file__).resolve().parents[1]

RAW = ROOT / "data" / "raw"
OUTPUT = RAW / "stackoverflow_parts"
TEMP = RAW / "stackoverflow_parts_tmp"

TAILLE_LOT = 500_000

DATASETS = {
    "a2q": 17823525,
    "c2q": 20268151,
    "c2a": 25405374
}

if OUTPUT.exists() or TEMP.exists():
    raise RuntimeError(
        "Un dossier de preparation existe deja."
    )

TEMP.mkdir(parents=True)

total_interactions = 0
total_fichiers = 0

print("===== PREPARATION STACK OVERFLOW =====")

for type_interaction, attendu in DATASETS.items():

    source = RAW / f"sx-stackoverflow-{type_interaction}.txt.gz"

    destination = TEMP / type_interaction
    destination.mkdir()

    compteur = 0
    numero = 0

    print(f"\n===== {type_interaction.upper()} =====")

    with gzip.open(source, "rb") as f:

        lignes = (
            ligne for ligne in f
            if ligne.strip()
            and not ligne.lstrip().startswith(b"#")
        )

        while True:

            lot = list(islice(lignes, TAILLE_LOT))

            if not lot:
                break

            fichier = destination / f"part_{numero:04d}.txt"

            with open(fichier, "wb") as sortie:
                sortie.writelines(lot)

            compteur += len(lot)
            numero += 1

            print(
                f"{fichier.name} : "
                f"{len(lot)} interactions | "
                f"Total : {compteur}/{attendu}"
            )

            del lot

    if compteur != attendu:
        raise RuntimeError(
            f"Nombre incorrect pour {type_interaction}"
        )

    total_interactions += compteur
    total_fichiers += numero

    print("Interactions :", compteur)
    print("Fichiers crees :", numero)
    print("Statut : OK")

if total_interactions != 63497050:
    raise RuntimeError("Total global incorrect")

TEMP.rename(OUTPUT)

print("\n===== RESULTAT FINAL =====")
print("Interactions preparees :", total_interactions)
print("Nombre total de fichiers :", total_fichiers)
print("PREPARATION REUSSIE")
