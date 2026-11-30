
import gzip
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"

datasets = {
    "a2q": 17823525,
    "c2q": 20268151,
    "c2a": 25405374
}

total = 0
validation_ok = True

print("===== VALIDATION STACK OVERFLOW =====")

for type_interaction, attendu in datasets.items():

    fichier = RAW / f"sx-stackoverflow-{type_interaction}.txt.gz"

    compteur = 0
    invalides = 0

    print(f"\nVerification : {type_interaction.upper()}")

    with gzip.open(fichier, "rb") as f:

        for ligne in f:

            ligne = ligne.strip()

            if not ligne or ligne.startswith(b"#"):
                continue

            colonnes = ligne.split()

            if len(colonnes) != 3:
                invalides += 1
                continue

            try:
                src, dst, timestamp = map(int, colonnes)
                compteur += 1
            except ValueError:
                invalides += 1

    total += compteur

    valide = compteur == attendu and invalides == 0
    validation_ok = validation_ok and valide

    print("Interactions attendues :", attendu)
    print("Interactions trouvees  :", compteur)
    print("Lignes invalides       :", invalides)
    print("Statut :", "OK" if valide else "ERREUR")

print("\n===== RESULTAT GLOBAL =====")
print("Total attendu :", 63497050)
print("Total trouve  :", total)

if validation_ok and total == 63497050:
    print("VALIDATION REUSSIE")
else:
    raise SystemExit("VALIDATION ECHOUEE")
