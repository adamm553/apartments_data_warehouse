def format_price_drops(ds: str, drops: list[dict], city: str) -> str:
    """Zwraca oferty ze spadkami cen"""
    if not drops:
        return f"Brak obniżek z dnia {ds} dla miasta {city}"
    lines = [f"Obniżki cen z dnia {ds} dla miasta {city}:"]
    for drop in drops:
        percent_str = f"{drop['roznica_cen_procentowo']:.1f}%"
        poprzednia_cena = f"{int(drop['poprzednia_cena']):_}".replace("_", " ")
        cena = f"{int(drop['cena']):_}".replace("_", " ")
        result = f"{drop['dzielnica']}: {poprzednia_cena} -> {cena} zł ({percent_str}) https://www.otodom.pl/pl/oferta/ID{drop['bk']}"
        lines.append(result)
    return "\n".join(lines)


def format_recommendations(ds: str, offers: list[dict], city: str) -> str:
    """Treść wiadomości z polecanymi ofertami z dnia `ds`: nagłówek i jedna linia na ofertę."""
    if not offers:
        return f"Brak polecanych ofert z dnia {ds} dla miasta {city}"
    lines = [f"Polecane oferty z dnia {ds} dla miasta {city}:"]
    for offer in offers:
        result = (
            f"{offer['dzielnica']} -> https://www.otodom.pl/pl/oferta/ID{offer['bk']}"
        )
        lines.append(result)
    return "\n".join(lines)
