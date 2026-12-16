import json
import urllib.request
import zipfile
from pathlib import Path

base = "https://data.iledefrance-mobilites.fr/api/explore/v2.1/catalog/datasets"
root = Path("/data/raw")


def get_json(url):
    with urllib.request.urlopen(url, timeout=60) as response:
        return json.load(response)


def download(url, path, archive=False):
    if path.exists() and path.stat().st_size and (not archive or zipfile.is_zipfile(path)):
        print(f"Déjà présent : {path}", flush=True)
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".part")
    print(f"Téléchargement : {path}", flush=True)
    try:
        with urllib.request.urlopen(url, timeout=120) as response, temporary.open("wb") as output:
            while block := response.read(1024 * 1024):
                output.write(block)
        if archive and not zipfile.is_zipfile(temporary):
            raise ValueError(f"Archive ZIP invalide : {url}")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def unpack(path):
    destination = path.parent / path.stem
    if not destination.exists():
        destination.mkdir()
        with zipfile.ZipFile(path) as archive:
            archive.extractall(destination)


for network, dataset, field in (
    ("ferre", "histo-validations-reseau-ferre", "reseau_ferre"),
    ("surface", "histo-validations-reseau-surface", "reseau_de_surface"),
):
    records = get_json(f"{base}/{dataset}/records?limit=100")["results"]
    years = set()
    for record in records:
        year = str(record["annee"])
        file = record[field]
        if 2015 <= int(year) <= 2025:
            archive = root / "validations" / f"{network}_{year}.zip"
            download(f"{base}/{dataset}/files/{file['id']}", archive, True)
            unpack(archive)
            years.add(year)
    if len(years) < 10:
        raise ValueError(f"Années manquantes pour {network} : {sorted(years)}")

gtfs = root / "gtfs" / "offre_gtfs.zip"
download("https://www.data.gouv.fr/api/1/datasets/r/f9fff5b1-f9e4-4ec2-b8b3-8ad7005d869c", gtfs, True)
unpack(gtfs)
for dataset in ("arrets", "zones-d-arrets", "zones-de-correspondance", "referentiel-des-lignes"):
    download(f"{base}/{dataset}/exports/csv?use_labels=false", root / "referentiel" / f"{dataset}.csv")
