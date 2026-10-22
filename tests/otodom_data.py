"""Syntetyczne dane Otodom do testów (kształt jak w prawdziwych odpowiedziach)."""


def listing_item(
    offer_id: str = "4DjOC",
    estate: str = "FLAT",
    title: str | None = "Apartament 4 pok. 87 m², widok na park",
    price: float | None = 1179000,
    rooms: str | None = "FOUR",
    area: float | None = 87.34,
    floor: str | None = "FIFTH",
    street: str | None = "ul. Ceglana",
    district: str | None = "Brynów",
    city: str | None = "Katowice",
) -> dict:
    """Jedno ogłoszenie z `__NEXT_DATA__` w kształcie jak w prawdziwej odpowiedzi Otodom.

    Wartość `None` odtwarza brak danych tak, jak wysyła go Otodom: `street=None` daje
    `address.street = None`, `price=None` daje `totalPrice = None`, a `district=None`
    lub `city=None` usuwa dany poziom z `reverseGeocoding.locations`.
    """
    locations = [{"locationLevel": "voivodeship", "name": "śląskie"}]
    if city is not None:
        locations.append({"locationLevel": "city_or_village", "name": city})
    if district is not None:
        locations.append({"locationLevel": "district", "name": district})
    return {
        "slug": f"mieszkanie-4-pok-katowice-ID{offer_id}",
        "estate": estate,
        "title": title,
        "totalPrice": {"value": price, "currency": "PLN"}
        if price is not None
        else None,
        "roomsNumber": rooms,
        "areaInSquareMeters": area,
        "floorNumber": floor,
        "location": {
            "address": {
                "street": {"name": street, "number": None}
                if street is not None
                else None,
                "city": None,
                "province": None,
            },
            "reverseGeocoding": {"locations": locations},
        },
    }
