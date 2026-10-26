def format_price_drops(ds: str, drops: list[dict]) -> str:
    """Zwraca oferty ze spadkami cen"""
    if not drops:
        return f"Brak obniżek dnia {ds}"
    lines = [f"Obniżki cen z dnia {ds}:"]
    for drop in drops:
        percent_str = f"{drop['roznica_cen_procentowo']:.1f}%"
        poprzednia_cena = f"{int(drop['poprzednia_cena']):_}".replace("_", " ")
        cena = f"{int(drop['cena']):_}".replace("_", " ")
        result = f"{drop['dzielnica']}: {poprzednia_cena} -> {cena} zł ({percent_str}) https://www.otodom.pl/pl/oferta/ID{drop['bk']}"
        lines.append(result)
    return "\n".join(lines)
