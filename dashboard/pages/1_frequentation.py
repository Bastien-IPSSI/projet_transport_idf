import json
from math import cos, radians
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st


EXPORTS = Path("/exports")
CONTOURS = Path(__file__).resolve().parents[1] / "assets" / "ile_de_france.geojson"
NETWORKS = {"ferre": "Ferré", "surface": "Surface"}
COLORS = {"Ferré": "#177B72", "Surface": "#5356BC"}
LABELS = {"date": "Date", "nb_validations": "Validations", "reseau": "Réseau", "gare": "Gare"}


def read_export(filename, columns):
    try:
        return pd.read_parquet(EXPORTS / filename, columns=columns)
    except FileNotFoundError:
        st.info(f"Lancez `03_aggregations.py` pour générer `{filename}`.")
    except (OSError, ValueError):
        st.error(f"L’export `{filename}` est illisible. Régénérez-le avec `03_aggregations.py`.")
    return None


def format_count(value):
    return f"{int(value):,}".replace(",", "\u202f")


def show_chart(figure, height, key):
    figure.update_layout(height=height, margin=dict(l=8, r=8, t=10, b=8), legend_title_text="")
    st.plotly_chart(figure, key=key, width="stretch", config={"displaylogo": False})


def show_trend(daily):
    st.subheader("Évolution des validations")
    networks, frequency = st.columns([2, 1])
    with networks:
        present = set(daily["reseau"])
        available = [label for label in NETWORKS.values() if label in present]
        selected = st.multiselect("Réseaux affichés", available, default=available)
    with frequency:
        period = st.radio("Regroupement", ["Mois", "Jour"], horizontal=True)

    visible = daily[daily["reseau"].isin(selected)]
    if visible.empty:
        st.info("Sélectionnez un réseau pour afficher l’évolution des validations.")
        return

    count, days = st.columns(2)
    count.metric("Validations affichées", format_count(visible["nb_validations"].sum()))
    days.metric("Jours renseignés", format_count(visible["date"].nunique()))

    by_month = period == "Mois"
    dates = visible["date"].dt.to_period("M").dt.to_timestamp() if by_month else visible["date"]
    trend = visible.assign(date=dates).groupby(["date", "reseau"])["nb_validations"].sum()
    calendar = pd.date_range(dates.min(), dates.max(), freq="MS" if by_month else "D")
    grid = pd.MultiIndex.from_product([calendar, selected], names=["date", "reseau"])
    trend = trend.reindex(grid).reset_index()

    figure = px.line(
        trend, x="date", y="nb_validations", color="reseau", line_dash="reseau",
        labels=LABELS, color_discrete_map=COLORS, markers=len(calendar) <= 31,
    )
    figure.update_traces(connectgaps=False)
    figure.update_layout(legend=dict(orientation="h", y=1.02, yanchor="bottom"))
    show_chart(figure, 350, "evolution")


def station_map(located):
    # Les contours locaux permettent d’afficher la carte pendant une démo hors ligne.
    departments = json.loads(CONTOURS.read_text(encoding="utf-8"))["features"]
    figure = go.Figure()
    for department in departments:
        shape = department["geometry"]
        polygons = [shape["coordinates"]] if shape["type"] == "Polygon" else shape["coordinates"]
        for polygon in polygons:
            lon, lat = zip(*polygon[0])
            figure.add_scatter(
                x=lon, y=lat, mode="lines", fill="toself", fillcolor="rgba(120,155,160,0.12)",
                line=dict(color="rgba(120,155,160,0.65)", width=1),
                name=department["properties"]["nom"], hoveron="fills", hoverinfo="name", showlegend=False,
            )

    figure.add_scatter(
        x=located["lon"], y=located["lat"], mode="markers", text=located["gare"],
        customdata=located["nb_validations"], hovertemplate="%{text}<br>%{customdata:,.0f} validations<extra></extra>",
        marker=dict(
            color=COLORS["Ferré"], line=dict(color="white", width=1), size=located["nb_validations"],
            sizemode="area", sizeref=2 * max(located["nb_validations"].max(), 1) / 26**2, sizemin=6,
        ),
        showlegend=False,
    )

    west, east = located["lon"].min(), located["lon"].max()
    south, north = located["lat"].min(), located["lat"].max()
    lon_margin = max(0.06, (east - west) * 0.15)
    lat_margin = max(0.04, (north - south) * 0.15)
    figure.update_xaxes(visible=False, range=[west - lon_margin, east + lon_margin])
    figure.update_yaxes(
        visible=False, range=[south - lat_margin, north + lat_margin],
        scaleanchor="x", scaleratio=1 / cos(radians((north + south) / 2)),
    )
    return figure


def show_stations(first_year, last_year):
    st.subheader("Top 20 des gares")
    st.caption("Réseau ferré")
    stations = read_export(
        "top_arrets.parquet", ["annee", "arret_id", "arret_nom", "lat", "lon", "nb_validations"]
    )
    if stations is None:
        return
    stations = stations[stations["annee"].between(first_year, last_year)]
    years = sorted(stations["annee"].unique(), reverse=True)
    if not years:
        st.info("Aucun classement disponible pour cette période.")
        return

    year = st.selectbox("Année du classement", years)
    ranked = stations[stations["annee"].eq(year)].sort_values(
        ["nb_validations", "arret_id"], ascending=[False, True]
    )
    duplicate = ranked["arret_nom"].duplicated(keep=False)
    ranked = ranked.assign(gare=ranked["arret_nom"].where(
        ~duplicate, ranked["arret_nom"] + " (" + ranked["arret_id"].astype(str) + ")"
    ))

    bars, map_column = st.columns(2)
    with bars:
        figure = px.bar(
            ranked, x="nb_validations", y="gare", orientation="h", labels=LABELS,
            color_discrete_sequence=[COLORS["Ferré"]],
        )
        figure.update_yaxes(
            categoryorder="array", categoryarray=ranked["gare"].tolist(), autorange="reversed", title=None
        )
        show_chart(figure, 535, "classement")

    with map_column:
        located = ranked[ranked["lat"].between(-90, 90) & ranked["lon"].between(-180, 180)]
        if located.empty:
            st.info("Aucune gare de ce classement ne dispose de coordonnées.")
            return
        show_chart(station_map(located), 535, "carte")
        if len(located) < len(ranked):
            st.caption(f"Gares avec coordonnées sur la carte · {len(located)} sur {len(ranked)}")
        st.caption(
            "Contours administratifs · [data.gouv.fr, licence ODbL]"
            "(https://www.data.gouv.fr/datasets/contours-administratifs)"
        )


def show_tickets(first_year, last_year):
    st.subheader("Répartition par type de titre")
    st.caption("Réseaux ferré et surface réunis")
    tickets = read_export("validations_par_titre.parquet", ["annee", "categorie_titre", "nb_validations"])
    if tickets is None:
        return

    totals = (
        tickets[tickets["annee"].between(first_year, last_year)]
        .groupby("categorie_titre", as_index=False)["nb_validations"].sum()
        .sort_values("nb_validations", ascending=False)
    )
    if totals.empty:
        st.info("Aucune validation par type de titre pour cette période.")
        return

    totals["part"] = totals["nb_validations"] / max(totals["nb_validations"].sum(), 1)
    figure = px.bar(
        totals, x="nb_validations", y="categorie_titre", orientation="h",
        hover_data={"part": ":.1%"}, labels={**LABELS, "categorie_titre": "Titre", "part": "Part"},
        color_discrete_sequence=[COLORS["Surface"]],
    )
    figure.update_yaxes(
        categoryorder="array", categoryarray=totals["categorie_titre"].tolist(), autorange="reversed", title=None
    )
    show_chart(figure, max(340, 26 * len(totals) + 60), "titres")


st.set_page_config(page_title="Fréquentation · Transport IDF", page_icon="🚇", layout="wide")
st.title("Fréquentation")

daily = read_export("validations_par_jour.parquet", ["date", "reseau", "nb_validations"])
if daily is None:
    st.stop()

daily["date"] = pd.to_datetime(daily["date"], errors="coerce")
daily = daily.dropna(subset=["date"])
daily["reseau"] = daily["reseau"].map(NETWORKS)
years = sorted(daily["date"].dt.year.unique())
if not years:
    st.info("L’export ne contient encore aucune validation datée.")
    st.stop()

first_year, last_year = years[0], years[-1]
if len(years) > 1:
    first_year, last_year = st.select_slider("Période affichée", options=years, value=(first_year, last_year))
else:
    st.caption(f"Année disponible · {first_year}")

show_trend(daily[daily["date"].dt.year.between(first_year, last_year)])
st.divider()
show_stations(first_year, last_year)
st.divider()
show_tickets(first_year, last_year)
