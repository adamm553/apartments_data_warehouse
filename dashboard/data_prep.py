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


def top_districts_by_offers(df: pd.DataFrame, n: int) -> list[str]:
    """Zwraca top `n` dzielnic z wczoraj."""
    wczoraj = df[df["dzien"] == df["dzien"].max()].sort_values(
        "liczba_ofert", ascending=False
    )

    return wczoraj["dzielnica"].head(n).to_list()


def duration_offer_label(df: pd.DataFrame) -> pd.DataFrame:
    """Zwraca wartość `nazwa dzielnicy` + `liczba_ofert`"""
    df = df.copy()
    df["etykieta"] = df["dzielnica"] + " (n=" + df["liczba_ofert"].astype("str") + ")"
    return df
