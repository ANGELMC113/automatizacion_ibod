# catalogo_ccaa.py
"""Catálogo con códigos y nombres de las CCAA.
Se pone en un .py porque constantemente se están referenciando en el código
(por ejemplo, se filtra muchas veces usando "Cataluña")."""

# catalogo_ccaa.py
from __future__ import annotations

COD_CATALUNYA = 9

CATALOGO_CCAA: dict[int, dict[str, str]] = {
    1: {"ESP": "Andalucía", "CAT": "Andalusia"},
    2: {"ESP": "Aragón", "CAT": "Aragó"},
    3: {"ESP": "Principado de Asturias", "CAT": "Principat d'Astúries"},
    4: {"ESP": "Illes Balears", "CAT": "Illes Balears"},
    5: {"ESP": "Canarias", "CAT": "Canàries"},
    6: {"ESP": "Cantabria", "CAT": "Cantàbria"},
    7: {"ESP": "Castilla y León", "CAT": "Castella i Lleó"},
    8: {"ESP": "Castilla-La Mancha", "CAT": "Castella - la Manxa"},
    9: {"ESP": "Cataluña", "CAT": "Catalunya"},
    10: {"ESP": "Comunitat Valenciana", "CAT": "Comunitat Valenciana"},
    11: {"ESP": "Extremadura", "CAT": "Extremadura"},
    12: {"ESP": "Galicia", "CAT": "Galícia"},
    13: {"ESP": "Comunidad de Madrid", "CAT": "Comunitat de Madrid"},
    14: {"ESP": "Región de Murcia", "CAT": "Regió de Múrcia"},
    15: {"ESP": "Comunidad Foral de Navarra", "CAT": "Comunitat Foral de Navarra"},
    16: {"ESP": "País Vasco", "CAT": "País Basc"},
    17: {"ESP": "La Rioja", "CAT": "La Rioja"},
    18: {"ESP": "Ceuta", "CAT": "Ceuta"},
    19: {"ESP": "Melilla", "CAT": "Melilla"},
}

MAPA_CCAA_ESP: dict[int, str] = {cod: datos["ESP"] for cod, datos in CATALOGO_CCAA.items()}
MAPA_CCAA_CAT: dict[int, str] = {cod: datos["CAT"] for cod, datos in CATALOGO_CCAA.items()}