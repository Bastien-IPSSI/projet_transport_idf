"""Page temps réel : retards dans les grandes gares (API PRIM -> Kafka -> Spark Streaming)."""
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

EXPORTS = Path("/exports")
BLEU = "#257de0"

st.set_page_config(page_title="Temps réel", layout="wide")
st.title("Temps réel – retards dans les grandes gares")
st.caption("Source : API PRIM « prochains passages », collectée dans Kafka puis agrégée par Spark Structured Streaming.")


def code_ligne(serie):
    """STIF:Line::C01742: -> C01742 (format commun avec le référentiel des lignes)."""
    identifiants = serie.astype("string").str.strip().replace("", pd.NA)
    code = identifiants.str.extract(r"^(?:STIF:Line::)?(C\d+):?$", expand=False)
    return code.fillna(identifiants)


@st.cache_data(ttl=60)
def charger():
    retards = pd.read_parquet(EXPORTS / "rt_retards_par_ligne.parquet")
    derniers = pd.read_parquet(EXPORTS / "rt_derniers_passages.parquet")
    for df in (retards, derniers):
        df["code_ligne"] = code_ligne(df["ligne_id"])
        df["ligne"] = df["code_ligne"]
    chemin_lignes = EXPORTS / "lignes.parquet"
    if chemin_lignes.exists():
        lignes = pd.read_parquet(chemin_lignes)
        noms = dict(zip(code_ligne(lignes["ligne_id"]), lignes["ligne_nom"]))
        for df in (retards, derniers):
            df["ligne"] = df["code_ligne"].map(noms).fillna(df["code_ligne"])
    return retards, derniers


if not (EXPORTS / "rt_retards_par_ligne.parquet").exists():
    st.info("Aucune donnée temps réel pour l'instant : lancer le producteur et le job `stream_passages.py`.")
    st.stop()


@st.fragment(run_every="60s")
def page():
    retards, derniers = charger()

    gares = sorted(retards["arret_nom"].unique())
    choix = st.multiselect("Gares", gares, default=gares)
    retards = retards[retards["arret_nom"].isin(choix)]
    derniers = derniers[derniers["arret_nom"].isin(choix)]
    if retards.empty:
        st.warning("Sélectionner au moins une gare.")
        return

    # Indicateurs de la dernière collecte
    collecte = derniers["ts_collecte"].max()
    mesures = derniers.dropna(subset=["retard_s"])
    age_min = (pd.Timestamp.now(tz="Europe/Paris").tz_localize(None) - collecte).total_seconds() / 60
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Dernière collecte", f"{collecte:%d/%m %H:%M}")
    c2.metric("Passages annoncés", f"{len(derniers):,}".replace(",", " "))
    c3.metric("Retard moyen", f"{mesures['retard_s'].mean() / 60:.1f} min" if len(mesures) else "–")
    c4.metric("Trains ≥ 5 min de retard", f"{(mesures['retard_s'] >= 300).mean() * 100:.0f} %" if len(mesures) else "–")
    if age_min > 30:
        st.warning(f"Dernière collecte il y a {age_min:.0f} min : le producteur est peut-être arrêté ou hors quota.")

    gauche, droite = st.columns(2)

    # Retard moyen par ligne sur la dernière fenêtre
    with gauche:
        derniere_fenetre = retards["fenetre_debut"].max()
        fen = retards[retards["fenetre_debut"] == derniere_fenetre].copy()
        fen["somme"] = fen["retard_moyen_s"] * fen["nb_passages"]
        par_ligne = fen.groupby("code_ligne", as_index=False).agg(
            ligne=("ligne", "first"), somme=("somme", "sum"), nb_passages=("nb_passages", "sum"),
        )
        par_ligne = par_ligne[par_ligne["nb_passages"].gt(0)].copy()
        par_ligne["retard_min"] = (par_ligne["somme"] / par_ligne["nb_passages"] / 60).round(1)
        par_ligne = par_ligne.sort_values("retard_min").tail(15)
        code = par_ligne["code_ligne"]
        nom = par_ligne["ligne"]
        par_ligne["ligne_affichee"] = nom.where(nom.eq(code), nom + " (" + code + ")")
        st.subheader(f"Retard moyen par ligne ({derniere_fenetre:%H:%M})")
        fig = px.bar(
            par_ligne, x="retard_min", y="ligne_affichee", orientation="h",
            labels={"retard_min": "Retard moyen (min)", "ligne_affichee": ""},
            hover_data={"nb_passages": True},
            color_discrete_sequence=[BLEU],
        )
        fig.update_layout(height=450, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig, width="stretch")

    # Évolution du retard moyen dans le temps
    with droite:
        retards = retards.assign(somme=retards["retard_moyen_s"] * retards["nb_passages"])
        temps = retards.groupby("fenetre_debut", as_index=False)[["somme", "nb_passages"]].sum()
        temps["retard_min"] = (temps["somme"] / temps["nb_passages"] / 60).round(2)
        st.subheader("Évolution du retard moyen (fenêtres de 15 min)")
        fig = px.line(
            temps, x="fenetre_debut", y="retard_min", markers=True,
            labels={"fenetre_debut": "", "retard_min": "Retard moyen (min)"},
            hover_data={"nb_passages": True},
            color_discrete_sequence=[BLEU],
        )
        fig.update_traces(line_width=2)
        fig.update_layout(height=450, margin=dict(l=0, r=0, t=10, b=0), hovermode="x unified")
        st.plotly_chart(fig, width="stretch")

    # Trains les plus en retard en ce moment
    st.subheader("Trains les plus en retard (dernière collecte)")
    top = mesures.sort_values("retard_s", ascending=False).head(10)
    st.dataframe(
        pd.DataFrame({
            "Gare": top["arret_nom"],
            "Ligne": top["ligne"],
            "Direction": top["direction"],
            "Prévu": top["heure_prevue"].dt.strftime("%H:%M"),
            "Estimé": top["heure_estimee"].dt.strftime("%H:%M"),
            "Retard (min)": (top["retard_s"] / 60).round(0).astype(int),
        }),
        hide_index=True, width="stretch",
    )


page()
