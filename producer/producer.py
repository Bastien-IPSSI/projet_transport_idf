"""Producteur temps réel : API PRIM (prochains passages) -> Kafka.

Interroge l'API stop-monitoring (SIRI Lite) pour quelques grandes gares,
aplatit chaque passage en un message JSON (contrat du topic prim.passages)
et l'envoie dans Kafka.
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

API_URL = "https://prim.iledefrance-mobilites.fr/marketplace/stop-monitoring"
API_KEY = os.environ["PRIM_API_KEY"]
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "prim.passages")
# Le quota constaté est d'environ 1 000 requêtes par jour et par clé :
# 8 gares toutes les 900 s = 768 requêtes par jour. Pour la démo, passer à 60 s pendant 1 h.
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "900"))

# Zones de correspondance (ZdC) du référentiel IDFM : STIF:StopArea:SP:<zdcid>:
# Grandes gares RER / Transilien, où l'heure théorique est en général fournie.
ARRETS = {
    "71410": "Gare du Nord",
    "73626": "Gare de Lyon",
    "71370": "Gare Saint-Lazare",
    "71139": "Gare Montparnasse",
    "71359": "Gare de l'Est",
    "474151": "Châtelet - Les Halles",
    "71517": "La Défense",
    "63244": "Massy - Palaiseau",
}


def valeur(champ):
    """Les champs SIRI sont soit {"value": x}, soit [{"value": x}], soit absents."""
    if isinstance(champ, list):
        champ = champ[0] if champ else None
    if isinstance(champ, dict):
        return champ.get("value")
    return champ


def connecter_kafka():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
        except KafkaError:
            print("Kafka pas encore prêt, nouvel essai dans 5 s", flush=True)
            time.sleep(5)


def passages(zdc_id, nom, ts_collecte):
    ref = f"STIF:StopArea:SP:{zdc_id}:"
    reponse = requests.get(
        API_URL,
        params={"MonitoringRef": ref},
        headers={"apikey": API_KEY},
        timeout=30,
    )
    reponse.raise_for_status()
    livraisons = reponse.json()["Siri"]["ServiceDelivery"]["StopMonitoringDelivery"]
    for livraison in livraisons:
        for visite in livraison.get("MonitoredStopVisit", []):
            trajet = visite.get("MonitoredVehicleJourney", {})
            appel = trajet.get("MonitoredCall", {})
            yield {
                "ts_collecte": ts_collecte,
                "arret_id": ref,
                "arret_nom": nom,
                "ligne_id": valeur(trajet.get("LineRef")),
                "direction": valeur(trajet.get("DestinationName")),
                "heure_prevue": appel.get("AimedDepartureTime") or appel.get("AimedArrivalTime"),
                "heure_estimee": appel.get("ExpectedDepartureTime") or appel.get("ExpectedArrivalTime"),
                "statut": appel.get("DepartureStatus") or appel.get("ArrivalStatus"),
                # Identifiant de la course : permet de dédoublonner entre deux collectes
                "course_id": valeur(trajet.get("FramedVehicleJourneyRef", {}).get("DatedVehicleJourneyRef")),
            }


def main():
    producteur = connecter_kafka()
    print(f"Connecté à {BOOTSTRAP}, topic {TOPIC}, collecte toutes les {POLL_SECONDS} s", flush=True)
    while True:
        debut = time.monotonic()
        ts_collecte = datetime.now(timezone.utc).isoformat(timespec="seconds")
        total = 0
        for zdc_id, nom in ARRETS.items():
            try:
                for message in passages(zdc_id, nom, ts_collecte):
                    producteur.send(TOPIC, key=message["arret_id"], value=message)
                    total += 1
            except requests.HTTPError as erreur:
                if erreur.response is not None and erreur.response.status_code == 429:
                    # Quota journalier de la clé atteint : inutile d'appeler les autres gares
                    print("Quota API atteint (429), collecte suspendue jusqu'au prochain tour", flush=True)
                    break
                print(f"[{nom}] erreur : {erreur}", flush=True)
            except (requests.RequestException, KeyError, ValueError) as erreur:
                print(f"[{nom}] erreur : {erreur}", flush=True)
        producteur.flush()
        print(f"{ts_collecte} : {total} passages envoyés", flush=True)
        time.sleep(max(0, POLL_SECONDS - (time.monotonic() - debut)))


if __name__ == "__main__":
    main()
