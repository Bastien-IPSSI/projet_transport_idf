from pathlib import Path

import pandas as pd
import streamlit as st


FREQUENTATION = "pages/1_frequentation.py"
TEMPS_REEL = "pages/2_temps_reel.py"
HAS_REALTIME = (Path(__file__).parent / TEMPS_REEL).is_file()


def home():
    st.title("Transport IDF")
    st.write("Les données de transport d’Île-de-France Mobilités.")

    with st.container(border=True):
        st.subheader("Fréquentation")
        st.write("Suivez l’évolution des validations, les gares les plus fréquentées et les titres utilisés.")
        st.page_link(FREQUENTATION, label="Explorer les validations", icon="📊")

    if HAS_REALTIME:
        with st.container(border=True):
            st.subheader("Temps réel")
            st.page_link(TEMPS_REEL, label="Consulter les prochains passages", icon="🚉")

    with st.expander("Référentiel des lignes"):
        try:
            lignes = pd.read_parquet("/exports/lignes.parquet", columns=["ligne_id", "ligne_nom", "mode"])
        except FileNotFoundError:
            st.info("Lancez `03_aggregations.py` pour générer le référentiel des lignes.")
        except (OSError, ValueError):
            st.error("Le référentiel des lignes est illisible. Régénérez-le avec `03_aggregations.py`.")
        else:
            st.dataframe(
                lignes.sort_values(["mode", "ligne_nom", "ligne_id"]),
                column_config={"ligne_id": "Identifiant", "ligne_nom": "Ligne", "mode": "Mode"},
                hide_index=True,
            )


st.set_page_config(page_title="Transport IDF", page_icon="🚇", layout="wide")
pages = [st.Page(home, title="Accueil", default=True), st.Page(FREQUENTATION, title="Fréquentation")]
if HAS_REALTIME:
    pages.append(st.Page(TEMPS_REEL, title="Temps réel"))
st.navigation(pages).run()
