# catalogo_territorial.py
"""Catálogo con cosntantes territoriales (códigos y nombres de las CCAA, relación con las provincias...).
Se pone en un .py porque constantemente se están referenciando en el código
(por ejemplo, se filtra muchas veces usando "Cataluña")."""

from __future__ import annotations
from dataclasses import dataclass
from collections.abc import Sequence
from typing import Literal


# Clases _______________________________________________________________________________________________________

ModoTerritorio = Literal["CCAA", "PROV", "PJUD"]

@dataclass(frozen=True)
class GrupoTerritorio:
    """Define una entidad o agrupación territorial a partir de códigos de un nivel."""
    nombre: str
    nivel: ModoTerritorio
    codigos: int | Sequence[int]


# Códigos y nombres ____________________________________________________________________________________________

CATALOGO_CCAA: dict[int, dict[str, str]] = {
    1: {"esp": "Andalucía", "cat": "Andalusia"},
    2: {"esp": "Aragón", "cat": "Aragó"},
    3: {"esp": "Principado de Asturias", "cat": "Principat d'Astúries"},
    4: {"esp": "Illes Balears", "cat": "Illes Balears"},
    5: {"esp": "Canarias", "cat": "Canàries"},
    6: {"esp": "Cantabria", "cat": "Cantàbria"},
    7: {"esp": "Castilla y León", "cat": "Castella i Lleó"},
    8: {"esp": "Castilla-La Mancha", "cat": "Castella - la Manxa"},
    9: {"esp": "Cataluña", "cat": "Catalunya"},
    10: {"esp": "Comunitat Valenciana", "cat": "Comunitat Valenciana"},
    11: {"esp": "Extremadura", "cat": "Extremadura"},
    12: {"esp": "Galicia", "cat": "Galícia"},
    13: {"esp": "Comunidad de Madrid", "cat": "Comunitat de Madrid"},
    14: {"esp": "Región de Murcia", "cat": "Regió de Múrcia"},
    15: {"esp": "Comunidad Foral de Navarra", "cat": "Comunitat Foral de Navarra"},
    16: {"esp": "País Vasco", "cat": "País Basc"},
    17: {"esp": "La Rioja", "cat": "La Rioja"},
    18: {"esp": "Ceuta", "cat": "Ceuta"},
    19: {"esp": "Melilla", "cat": "Melilla"},
}

MAPA_CCAA_ESP: dict[int, str] = {cod: datos["esp"] for cod, datos in CATALOGO_CCAA.items()}
MAPA_CCAA_CAT: dict[int, str] = {cod: datos["cat"] for cod, datos in CATALOGO_CCAA.items()}

# Cataluña ------------------------------

PROVINCIES_CAT: list[str] = ["Barcelona", "Girona", "Lleida", "Tarragona"]

COD_CATALUNYA = 9

CODS_PROV_CATALUNYA: tuple[int, ...] = (8, 17, 25, 43)

# Santa Coloma de Gramenet ------------------------------

PARTIDOS_JUDICIALES_BAIX_BESOS: tuple[int, ...] = (
    810,    # "Badalona"
    818,    # "Santa Coloma de Gramenet"
)
COD_SANTA_COLOMA_PJUD: int = 818

# Lleida ------------------------------

COD_LLEIDA_PROV = 25

# Canarias ------------------------------

COD_CANARIAS: int = 5

COD_LAS_PALMAS: int = 35
COD_SC_TENERIFE: int = 38

PARTIDOS_JUDICIALES_TENERIFE: tuple[int, ...] = (
    3801,   # "Granadilla de Abona"
    3803,   # "Santa Cruz de Tenerife"
    3805,   # "Icod de los Vinos"
    3807,   # "San Cristóbal de la Laguna"
    3808,   # "La Orotava"
    3810,   # "Puerto de la Cruz"
    3811,   # "Güímar"
    3812,   # "Arona"
) # Excluidos: 
    # San Sebastián de la Gomera (3802), 
    # Santa Cruz de la Palma (3804),
    # Valverde (3806),
    # Los Llanos de Aridane (3809),

PARTIDOS_JUDICIALES_GRAN_CANARIA: tuple[int, ...] = (
    3502,   # "Las Palmas de Gran Canaria"
    3504,   # "Santa María de Guía de Gran Canaria"
    3505,   # "Telde"
    3506,   # "San Bartolomé de Tirajana"
    3507,   # "Arucas"
)
# Excluidos: Arrecife (5301) y Puerto del Rosario (5303)

# Reus ------------------------------

COD_TARRAGONA_PROV: int = 43
COD_REUS_PJUD: int = 4302


# Grupos territoriales _________________________________________________________________________________________


def grupos_ccaa(incluir_ceuta_y_melilla: bool = True) -> list[GrupoTerritorio]:
    """
    Genera un `GrupoTerritorio` por CCAA a partir de `CATALOGO_CCAA` en Español.
    Si `incluir_ceuta_y_melilla=False`, se excluyen Ceuta (18) y Melilla (19).
    """
    return [
        GrupoTerritorio(
            nombre=datos_ccaa["esp"],
            nivel="CCAA",
            codigos=(cod_ccaa),
        )
        for cod_ccaa, datos_ccaa in CATALOGO_CCAA.items()
        if incluir_ceuta_y_melilla or int(cod_ccaa) not in (18, 19)  # Ceuta y Melilla
    ]


# Conjuntos de territorios recurrentes -------------------------------------------------------------------------

# Genéricos (España y Cataluña)

GRUPO_ESPANYA = GrupoTerritorio(
    nombre="España",
    nivel="CCAA",
    codigos=list(CATALOGO_CCAA.keys())
)

GRUPO_CATALUNYA = GrupoTerritorio(
    nombre="Cataluña",
    nivel="CCAA",
    codigos=COD_CATALUNYA
)

GRUPOS_CATALUNYA_PROVS: list[GrupoTerritorio] = [
    GrupoTerritorio(
        nombre="Barcelona",
        nivel="PROV",
        codigos=8
    ),
    GrupoTerritorio(
        nombre="Girona",
        nivel="PROV",
        codigos=17
    ),
    GrupoTerritorio(
        nombre="Lleida",
        nivel="PROV",
        codigos=COD_LLEIDA_PROV
    ),
    GrupoTerritorio(
        nombre="Tarragona",
        nivel="PROV",
        codigos=COD_TARRAGONA_PROV
    )
]
"""Provincias de Cataluña (sin prefijo "provincia de")."""


# Santa Coloma de Gramenet

GRUPO_SANTA_COLOMA_PJUD = GrupoTerritorio(
    nombre="Santa Coloma de Gramanet",
    nivel="PJUD",
    codigos=COD_SANTA_COLOMA_PJUD
)


# Lleida

GRUPO_LLEIDA_PROV = GrupoTerritorio(
    nombre="Provincia de Lleida",
    nivel="PROV",
    codigos=COD_LLEIDA_PROV
)

GRUPOS_PROYECTO_LLEIDA: list[GrupoTerritorio] = [
    GRUPO_LLEIDA_PROV,
    GRUPO_CATALUNYA,
    GRUPO_ESPANYA,
]
"""Lleida (PROV), Cataluña y España."""


# Tenerife

GRUPO_CANARIAS = GrupoTerritorio(
    nombre="Canarias",
    nivel="CCAA",
    codigos=COD_CANARIAS
)

GRUPOS_TENERIFE_ISLAS: list[GrupoTerritorio] = [
    GrupoTerritorio(
        nombre="Isla de Tenerife",
        nivel="PJUD",
        codigos=PARTIDOS_JUDICIALES_TENERIFE,
    ),
    GrupoTerritorio(
        nombre="Isla de Gran Canaria",
        nivel="PJUD",
        codigos=PARTIDOS_JUDICIALES_GRAN_CANARIA,
    ),
    GRUPO_CANARIAS,
    GRUPO_ESPANYA,
]
"""Isla de Tenerife, Isla de Gran Canaria, Canarias, España"""

GRUPOS_TENERIFE_PROVINCIAS: list[GrupoTerritorio] = [
    GrupoTerritorio(
        nombre="Provincia de Las Palmas",
        nivel="PROV",
        codigos=COD_LAS_PALMAS,
    ),
    GrupoTerritorio(
        nombre="Provincia de Santa Cruz de Tenerife",
        nivel="PROV",
        codigos=COD_SC_TENERIFE,
    ),
    GRUPO_CANARIAS,
    GRUPO_ESPANYA,
]
"""Provincias de Canarias, CCAA y España.
Útil cuando no se tienen los datos desagregados por PJUD."""


# Reus

GRUPO_REUS_PJUD = GrupoTerritorio(
    nombre="Reus (partido judicial)",
    nivel="PJUD",
    codigos=COD_REUS_PJUD
)

GRUPOS_PROYECTO_REUS: list[GrupoTerritorio] = [
    GRUPO_REUS_PJUD,
    GrupoTerritorio(
        nombre="Provincia de Tarragona",
        nivel="PROV",
        codigos=COD_TARRAGONA_PROV
    ),
    GRUPO_CATALUNYA,
]
"""Reus (PJUD), Tarragona (PROV) y Cataluña (CCAA)."""