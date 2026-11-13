"""Dashboard Streamlit na warstwie gold. Uruchomienie: streamlit run dashboard/app.py

Logika przygotowania danych jest w `data_prep.py` (bez Streamlita, pokryta testami);
tu zostaje tylko połączenie z bazą, widgety i wykresy.
"""

import streamlit as st
from data_prep import (
    duration_offer_label,
    new_offers_last_days,
    top_districts_by_offers,
)

st.set_page_config(page_title="Mieszkania Śląsk", layout="wide")
st.title("Mieszkania Śląsk")

# Dane logowania z dashboard/.streamlit/secrets.toml (rola tylko do odczytu).
conn = st.connection("neon", type="sql")
# ttl: wynik zapytania jest cache'owany przez godzinę; dane w gold zmieniają się raz na dobę.
new_offers = conn.query("select * from gold_new_offers_by_district", ttl=3600)
median_offers = conn.query("select * from gold_median_price_by_district", ttl=3600)
time_on_market = conn.query("select * from gold_time_on_market", ttl=3600)
miasto = st.selectbox(
    label="Wybierz miasto",
    options=sorted(new_offers["miasto"].unique()),
)

new_offers = new_offers[new_offers["miasto"] == miasto]
median_offers = median_offers[median_offers["miasto"] == miasto]
time_on_market = time_on_market[time_on_market["miasto"] == miasto]

st.header("Nowe oferty per dzielnica")

days = st.slider("Oferty w ostatnich dniach", min_value=1, max_value=30, value=7)
offers = new_offers_last_days(new_offers, days=days)
st.bar_chart(data=offers, x="dzielnica", y="liczba_ofert", sort="-liczba_ofert")

st.header("Czas wiszenia oferty")
st.caption(
    "Mediana czasu wiszenia oferty dla dzielnicy może być myląca. "
    "Liczone są tylko oferty, które zniknęły z rynku. "
    "Prawdziwy czas wiszenia ofert może być dłuższy."
)
if time_on_market.empty:
    st.info(f"Za mało zamkniętych ofert w mieście {miasto}, żeby policzyć medianę.")
else:
    time_on_market_offers = duration_offer_label(time_on_market)
    st.bar_chart(
        data=time_on_market_offers,
        x="etykieta",
        y="mediana_wiszenia_ofert",
        sort="-mediana_wiszenia_ofert",
        x_label="Dzielnica (n = liczba zamkniętych ofert)",
    )

st.header("Dzienna mediana ceny za m2 wg. dzielnicy")

wybrane = st.multiselect(
    label="Wybierz dzielnice",
    options=sorted(median_offers["dzielnica"].unique()),
    default=top_districts_by_offers(median_offers, 3),
)

if not wybrane:
    st.info("Wybierz co najmniej jedną dzielnicę.")
else:
    wybrane_dane = median_offers[median_offers["dzielnica"].isin(wybrane)]
    st.line_chart(data=wybrane_dane, x="dzien", y="mediana_ceny_m2", color="dzielnica")
