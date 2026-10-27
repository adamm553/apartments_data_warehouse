import pandas as pd


def new_offers_last_days(df: pd.DataFrame, days: int) -> pd.DataFrame:
    """Sumuje nowe oferty per dzielnica z ostatnich `days` dni (licząc od najpóźniejszej `najst_data`); zwraca DataFrame posortowany malejąco."""
    df = df.copy()
    df["najst_data"] = pd.to_datetime(df["najst_data"])
    koniec = df["najst_data"].max()
    poczatek = koniec - pd.Timedelta(days=days - 1)
    ostatnie = df[df["najst_data"] >= poczatek]
    return (
        ostatnie.groupby("dzielnica")["liczba_ofert"]
        .sum()
        .sort_values(ascending=False)
        .reset_index()
    )
