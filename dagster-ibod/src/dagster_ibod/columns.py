# columns.py
"""Definición de columnas estándar y sus especificaciones
para el schema matching."""

from dataclasses import dataclass
from typing import Any, Literal

from dagster_ibod.config import MIN_RATIO_SCHEMA_MATCHING


ColumnKind = Literal["int", "float", "str", "datetime", "bool", "any"]


@dataclass(frozen=True)
class SimpleColumnSpec:
    """Clase para describir a una columna mediante su nombre, tipo, alias y nulos."""

    name: str
    """Nombre canónico final que tendrá la columna en el dataset de salida."""

    kind: ColumnKind
    """ "int", "float", "str", "datetime", "bool", "any" """

    aliases: tuple[str, ...] = () # tuple de strs (inmutable, no como una lista)
    """Alias (se normalizarán) en orden de prioridad."""

    min_ratio: float = MIN_RATIO_SCHEMA_MATCHING
    """Umbral mínimo de similitud de texto (0.0 a 1.0) para la capa de no exactitud."""

    allow_nans: bool = True
    """Si es False, los NaN deben resolverse usando `nan_value` o fallar si `nan_value=None`."""

    nan_value: Any = None
    """Valor de sustitución para NaN cuando `allow_nans=False` (si es None, no sustituye)."""


# Columnas estándar ____________________________________________________________________________________________
"""
Nos interesa que estas columnas:
- Siempre se llamen igual.
- Que tengan los mismos tipos.
- Algunas, que tengan unos valores ya esperados.
"""
TIMESTAMP = "Descarga"

ANYO = "Año"
ANYO_CAT = "Any"

TERRITORIO = "Territorio"
TERRITORIO_CAT = "Territori"

CCAA = "Comunidad autónoma"
CCAA_CAT = "Comunitat autònoma"

PROV = "Provincia"
PROV_CAT = "Província"

MUNI = "Municipio"
MUNI_CAT = "Municipi"

PJUD = "Partido judicial"
PJUD_CAT = "Partit judicial"

AMBIT_CAT = "Àmbit territorial"

COMARCA = "Comarca" # No necesita traducción

COD_CCAA = "Código de comunidad autónoma"
COD_CCAA_CAT = "Codi de comunitat autònoma"

COD_PROV = "Código de provincia"
COD_PROV_CAT = "Codi de província"

COD_MUNI = "Código de municipio"
COD_MUNI_CAT = "Codi de municipi"

COD_PJUD = "Código de partido judicial"
COD_PJUD_CAT = "Codi de partit judicial"

COD_AMBIT_CAT = "Codi d'àmbit territorial"

COD_COMARCA_CAT = "Codi de comarca"

TOTAL = "Total"

CALCULO = "Resultado del cálculo"

# Columnas del Portal de la Delegación del Gobierno contra la VG -----------------------------------------------

# Feminicidios y huérfanos

DENUNCIA = "Denuncia -2-"
FEMINICIDIOS = "Feminicidios pareja o expareja"
HUERFANOS = "Huérfanas y huérfanos menores de edad -1-"

# Víctimas menores

VICTIMAS_MENORES = "Víctimas mortales menores"

# Denuncias

DENUNCIAS = "Número de denuncias por violencia de género"

# Órdenes de protección

INCOADAS_RESUELTAS = "Incoadas-Resueltas"
ORDENES = "Número de órdenes de protección" # También usado en f_3 d_3 (CGPJ)

# ATENPRO

USUARIAS = "Usuarias activas"

# Columnas de la BBDD del CGPJ ---------------------------------------------------------------------------------

ID_CCAA_JVM = "id_ccaa_jvm"
ID_PROV_JVM = "id_prov_jvm"
ID_PJUD_JVM = "id_pjud_jvm"

CCAA_JVM = f"{CCAA} JVM"
PROV_JVM = f"{PROV} JVM"
PJUD_JVM = f"{PJUD} JVM"

# Raw (descarga)
ORGJUD = "ORGJUD"
PROCEDIMIENTOS = "Procedimiento"

# Forma terminación procedimientos

SENTENCIA_ABSOLUTORIA = "Absoluciones"
SENTENCIA_CONDENATORIA = "Condenas"

# Asuntos penales - JVM

ASUNTO_PENAL = "Asunto penal"
INGRESADOS_DIRECTAMENTE = "Ingresados directamente"

# Órdenes de protección: relación de víctima y denunciado

RELACION_VIC_DEN = "Relación entre la víctima y el denunciado"

# Medidas judiciales

MEDIDA_PROTECCION = "Medida de protección"

# Columnas de INEBase ------------------------------------------------------------------------------------------

NOMBRE = "Nombre"
VALOR = "Valor"
EDAD = "Grupo de edad"
ID = "Id"
VARIABLE_ID = "Variable.Id"
SEXO = "Sexo"

# Columnas de Dades Obertes Catalunya --------------------------------------------------------------------------

SEXO_CAT = "Sexe"
EDAD_CAT = "Grup d'edat"
NIVELL_FORMACIO = "Nivell de formació"

# Atenciones SIAD

SIAD = "SIAD"
ATENCIO = "Primera o altres atencions"
DETECCIO_VM = "Detecció de violència masclista"

SITUACIO_ECONOMICA = "Situació econòmica"
TIPUS_FAMILIA = "Tipus de família"
ESTAT_CIVIL = "Estat civil"
SITUACIO_LABORAL = "Situació laboral"
LLOC_NAIXEMENT = "Lloc de naixement de la persona atesa"
SERVEI = "Servei que atén"

# Atenciones teléfono VM

PERSONA_QUE_TRUCA = "Persona que truca"
DETALL_PERSONA_QUE_TRUCA = "Detall de la persona que truca"
RELACIO_AGRESSOR = "Relació amb l'agressor"
TEMPS_RELACIO = "Temps de relació"

# Columnas del IGN ---------------------------------------------------------------------------------------------

GEOMETRY = "geometry"


# Especificaciones para el schema matching _____________________________________________________________________
"""
Esto facilita los mapeos desde las columnas desargadas.
Los alias se estandarizan (no se distinguen mayúsculas ni otras cosas).

Nota: importante poner una coma si solo hay un alias para que siga siendo una tupla.
"""
COLUMNS_SPECS: dict[str, SimpleColumnSpec] = {

    # Transversales ------------------------------

    ANYO: SimpleColumnSpec(
        name=ANYO,
        kind="int",
        aliases=("año", "anyo", "anno", "ano", "year", "any", "ANNOS")
    ),
    ANYO_CAT: SimpleColumnSpec(
        name=ANYO_CAT,
        kind="int",
        aliases=("any", )
    ),
    TOTAL: SimpleColumnSpec(
        name=TOTAL,
        kind="int",
        aliases=("Total", )
    ),
    
    # Territoriales ------------------------------

    CCAA: SimpleColumnSpec(
        name=CCAA,
        kind="str",
        aliases=("ccaa", "comunidad autonoma", "autonomia", "comunidad o ciudad autonoma")
    ),
    PROV: SimpleColumnSpec(
        name=PROV,
        kind="str",
        aliases=("provincia", )
    ),
    PROV_CAT: SimpleColumnSpec(
        name=PROV_CAT,
        kind="str",
        aliases=("Nom província", )
    ),
    PJUD: SimpleColumnSpec(
        name=PJUD,
        kind="str",
        aliases=("nom", "partido judicial", "pj", "pjud")
    ),
    AMBIT_CAT: SimpleColumnSpec(
        name=AMBIT_CAT,
        kind="str",
        aliases=("Nom àmbit", "ambit")
    ),
    COMARCA: SimpleColumnSpec(
        name=COMARCA,
        kind="str",
        aliases=("Nom comarca", "comarca")
    ),
    MUNI_CAT: SimpleColumnSpec(
        name=MUNI_CAT,
        kind="str",
        aliases=("Nom municipi", )
    ),

    # Códigos

    COD_CCAA: SimpleColumnSpec(
        name=COD_CCAA,
        kind="int",
        aliases=("CODLEY", )
    ),
    COD_PROV: SimpleColumnSpec(
        name=COD_PROV,
        kind="int",
        aliases=("CPRO", "Codigo")
    ),
    COD_PROV_CAT: SimpleColumnSpec(
        name=COD_PROV_CAT,
        kind="int",
        aliases=("Codi província", )
    ),
    COD_AMBIT_CAT: SimpleColumnSpec(
        name=COD_AMBIT_CAT,
        kind="str",                     # Alerta: els codis d'àmbit contenen lletres
        aliases=("Codi àmbit", )
    ),
    COD_COMARCA_CAT: SimpleColumnSpec(
        name=COD_COMARCA_CAT,
        kind="int",
        aliases=("Codi comarca", )
    ),
    COD_PJUD: SimpleColumnSpec(
        name=COD_PJUD,
        kind="int",
        aliases=("PJ", )
    ),
    COD_MUNI: SimpleColumnSpec(
        name=COD_MUNI,
        kind="int",
        aliases=("CODM", )
    ),  
    COD_MUNI_CAT: SimpleColumnSpec(
        name=COD_MUNI_CAT,
        kind="int",
        aliases=("Codi municipi", )
    ),

    # Portal Delegación VG ------------------------------

    # Feminicidios y huérfanos

    DENUNCIA: SimpleColumnSpec(
        name=DENUNCIA,
        kind="str",
        aliases=("denuncia -2-", "denuncia")
    ),
    FEMINICIDIOS: SimpleColumnSpec(
        name=FEMINICIDIOS,
        kind="int",
        aliases=("Feminicidios pareja o expareja", "feminicidios")
    ),
    HUERFANOS: SimpleColumnSpec(
        name=HUERFANOS,
        kind="int",
        aliases=("Huérfanas y huérfanos menores de edad -1-", "huerfanos")
    ),

    # Víctimas menores

    VICTIMAS_MENORES: SimpleColumnSpec(
        name=VICTIMAS_MENORES,
        kind="int",
        aliases=("Víctimas mortales menores", "Menores víctimas mortales vdg", "menores víctimas")
    ),

    # Denuncias

    DENUNCIAS: SimpleColumnSpec(
        name=DENUNCIAS,
        kind="int",
        aliases=(
            "Número de denuncias por violencia de género", "numero de denuncias", 
            "denuncias por vg", "denuncias")
    ),

    # Órdenes de protección

    INCOADAS_RESUELTAS: SimpleColumnSpec(
        name=INCOADAS_RESUELTAS,
        kind="str",
        aliases=("Incoadas-Resueltas", )
    ),
    ORDENES: SimpleColumnSpec(
        name=ORDENES,
        kind="int",
        aliases=(
            "Número de órdenes de protección", "ordenes de proteccion", 
            "numero de ordenes", "ordenes")
    ),

    # ATENPRO

    USUARIAS: SimpleColumnSpec(
        name=USUARIAS,
        kind="int",
        aliases=("Usuarias activas", "usuarias")
    ),

    # BBDD del CGPJ ------------------------------

    ORGJUD: SimpleColumnSpec(
        name=ORGJUD,
        kind="str",
        aliases=("ORGJUD", )
    ),
    PROCEDIMIENTOS: SimpleColumnSpec(
        name=PROCEDIMIENTOS,
        kind="str",
        aliases=("PROCEDIMIENTOS", )
    ),

    # Forma de terminación procedimientos

    SENTENCIA_ABSOLUTORIA: SimpleColumnSpec(
        name=SENTENCIA_ABSOLUTORIA,
        kind="int",
        aliases=("Por Sentencia Absolutoria", "absolutoria")
    ),
    SENTENCIA_CONDENATORIA: SimpleColumnSpec(
        name=SENTENCIA_CONDENATORIA,
        kind="int",
        aliases=("Por Sentencia Condenatoria", "condenatoria")
    ),

    # Asuntos penales - JVM

    INGRESADOS_DIRECTAMENTE: SimpleColumnSpec(
        name=INGRESADOS_DIRECTAMENTE,
        kind="int",
        aliases=("Ingresados directamente", )
    ),

    # INEBase ------------------------------

    NOMBRE: SimpleColumnSpec(
        name=NOMBRE,
        kind="str",
        aliases=("Nombre", )
    ),
    VALOR: SimpleColumnSpec(
        name=VALOR,
        kind="int",
        aliases=("Valor", )
    ),
    EDAD: SimpleColumnSpec(
        name=EDAD,
        kind="str",
        aliases=("Edades", "Grupo de edad")
    ),
    ID: SimpleColumnSpec(
        name=ID,
        kind="str",
        aliases=("Id", )
    ),
    VARIABLE_ID: SimpleColumnSpec(
        name=VARIABLE_ID,
        kind="str",
        aliases=("Variable.Id", )
    ),

    # Dades Obertes Catalunya ------------------------------

    SEXO_CAT: SimpleColumnSpec(
        name=SEXO_CAT,
        kind="str",
        aliases=("Sexe", "sexe")
    ),
    EDAD_CAT: SimpleColumnSpec(
        name=EDAD_CAT,
        kind="str",
        aliases=("Grup d'edat", "edat", "Edat") 
    ),
    NIVELL_FORMACIO: SimpleColumnSpec(
        name=NIVELL_FORMACIO,
        kind="str",
        aliases=("Nivell de formació", "nivelldeformacio", "formacio", "Formació") 
    ),

    # Atenciones SIAD

    SIAD: SimpleColumnSpec(
        name=SIAD,
        kind="str",
        aliases=("SIAD", "siad")
    ),
    ATENCIO: SimpleColumnSpec(
        name=ATENCIO,
        kind="str",
        aliases=("Primera o altres atencions", "atencionsodones", "Atencions")
    ),
    DETECCIO_VM: SimpleColumnSpec(
        name=DETECCIO_VM,
        kind="str",
        aliases=(
            "Detecció de violència masclista", "deteccioviolenciamasclista", "Detecció violència masclista"
        )
    ),
    SITUACIO_ECONOMICA: SimpleColumnSpec(
        name=SITUACIO_ECONOMICA,
        kind="str",
        aliases=("Situació econòmica", "situacioeconomica") 
    ),
    TIPUS_FAMILIA: SimpleColumnSpec(
        name=TIPUS_FAMILIA,
        kind="str",
        aliases=("Tipus de família", "tipusdefamilia") 
    ),
    ESTAT_CIVIL: SimpleColumnSpec(
        name=ESTAT_CIVIL,
        kind="str",
        aliases=("Estat civil", "estatcivil") 
    ),
    SITUACIO_LABORAL: SimpleColumnSpec(
        name=SITUACIO_LABORAL,
        kind="str",
        aliases=("Situació laboral", "situaciolaboral") 
    ),
    LLOC_NAIXEMENT: SimpleColumnSpec(
        name=LLOC_NAIXEMENT,
        kind="str",
        aliases=("Lloc de naixement de la persona atesa", "llocdenaixement", "Lloc de naixement") 
    ),
    SERVEI: SimpleColumnSpec(
        name=SERVEI,
        kind="str",
        aliases=("Servei que atén", "servei_que_at_n") 
    ),

    # Atenciones teléfono VM
    PERSONA_QUE_TRUCA: SimpleColumnSpec(
        name=PERSONA_QUE_TRUCA,
        kind="str",
        aliases=("Persona que truca", "personaquetruca") 
    ),
    DETALL_PERSONA_QUE_TRUCA: SimpleColumnSpec(
        name=DETALL_PERSONA_QUE_TRUCA,
        kind="str",
        aliases=(
            "Detall de la persona que truca", "detallfamiliarpersonaquetruca", 
            "Detall familiar o persona propera"
        ) 
    ),
    RELACIO_AGRESSOR: SimpleColumnSpec(
        name=RELACIO_AGRESSOR,
        kind="str",
        aliases=("Relació amb l'agressor", "relacioagressor", "Relació agressor") 
    ),
    TEMPS_RELACIO: SimpleColumnSpec(
        name=TEMPS_RELACIO,
        kind="str",
        aliases=("Temps de relació", "tempsderelacio") 
    ),
}

