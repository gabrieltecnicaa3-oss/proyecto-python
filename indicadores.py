"""Cálculo único de kilos, avance físico y horas.

Las pantallas deben consumir estas funciones para mostrar el mismo número.
Solo lee `procesos`, `ordenes_trabajo` y `partes_trabajo`; no escribe en la base.
"""
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from proceso_utils import (
    _esquema_sin_pintura,
    _estado_control_aprueba,
    _extraer_ciclos_reinspeccion,
    _proceso_aprobado,
    _tipo_hallazgo_control,
)

# Puntos porcentuales por proceso. El orden de las claves es el orden obligatorio.
PESOS_AVANCE = {
    "PINTADA": {"ARMADO": 70.0, "SOLDADURA": 10.0, "PINTURA": 15.0, "DESPACHO": 5.0},
    "SIN_PINTURA": {"ARMADO": 70.0, "SOLDADURA": 25.0, "DESPACHO": 5.0},
    "INSERTO": {"ARMADO": 95.0, "DESPACHO": 5.0},
}

# Al cargar el Excel, ot_routes crea una fila por unidad (C1-1, C1-2...) para estos
# prefijos, y cada fila conserva la cantidad total de la posición.
PREFIJOS_POR_INSTANCIA = ("V", "C", "PU", "INS")
_SUFIJO_INSTANCIA = re.compile(r"^(.+)-(\d+)$")


@dataclass
class Pieza:
    ot_id: int
    posicion: str
    tipo: str
    unidades: float
    peso_unitario: float
    revisar_unidades: bool = False
    aprobados: dict = field(default_factory=dict)  # proceso -> fecha de la primera aprobación

    @property
    def kg(self):
        return self.peso_unitario * self.unidades

    @property
    def avance(self):
        return self.avance_al()

    @property
    def proceso_pendiente(self):
        """Próximo proceso de la pieza, o None si está completa."""
        return next((p for p in PESOS_AVANCE[self.tipo] if p not in self.aprobados), None)

    def avance_al(self, hasta=None):
        """Avance con lo aprobado hasta una fecha; sin fecha, todo lo aprobado."""
        return sum(
            PESOS_AVANCE[self.tipo][proceso] for proceso, dia in self.aprobados.items()
            if hasta is None or dia is None or dia <= hasta
        )


def _num(value):
    try:
        return float(str(value).strip().replace(",", "."))
    except ValueError:
        return 0.0


def parse_fecha(value):
    try:
        return datetime.strptime(str(value or "").strip()[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def _en_periodo(dia, desde, hasta):
    if desde is None and hasta is None:
        return True
    if dia is None:
        return False
    return (desde is None or dia >= desde) and (hasta is None or dia <= hasta)


def _aprobados(filas, pesos):
    """Procesos aprobados en secuencia, sin saltos, con su primera fecha."""
    fechas = {}
    for proceso, estado, reinspeccion, reproceso, fecha in filas:
        proceso = str(proceso or "").strip().upper()
        if proceso == "P/DESPACHO":
            proceso = "DESPACHO"
        if proceso not in pesos:
            continue
        etapa = str(reproceso or "").upper()
        if proceso == "PINTURA" and ("ETAPA:SUPERFICIE" in etapa or "ETAPA:FONDO" in etapa):
            continue
        if not _proceso_aprobado(estado, reinspeccion):
            continue
        if not _estado_control_aprueba(estado):
            # Aprobado por reinspección: vale la fecha del último ciclo.
            fecha = _extraer_ciclos_reinspeccion(reinspeccion)[-1].get("fecha") or fecha
        dia = parse_fecha(fecha)
        previo = fechas.get(proceso)
        fechas[proceso] = min(previo, dia) if previo and dia else previo or dia

    aprobados = {}
    for proceso in pesos:
        if proceso not in fechas:
            break
        aprobados[proceso] = fechas[proceso]
    return aprobados


def cargar_piezas(db, ot_ids=None):
    """Devuelve (piezas, controles_sin_ot): una Pieza por (OT, posición) no eliminada.

    Con `ot_ids` solo lee las obras de esas OT y devuelve sus piezas.
    """
    ots = {
        int(ot_id): (str(obra or "").strip(), _esquema_sin_pintura(esquema))
        for ot_id, obra, esquema in db.execute(
            "SELECT id, COALESCE(obra,''), COALESCE(esquema_pintura,'') FROM ordenes_trabajo"
        ).fetchall()
    }
    filtro, params = "", []
    if ot_ids is not None:
        ot_ids = {int(x) for x in ot_ids}
        obras = sorted({ots[x][0] for x in ot_ids if x in ots and ots[x][0]})
        condiciones = [f"ot_id IN ({','.join('?' * len(ot_ids))})"] if ot_ids else ["1 = 0"]
        params = list(ot_ids)
        if obras:
            condiciones.append(f"TRIM(COALESCE(obra,'')) IN ({','.join('?' * len(obras))})")
            params += obras
        filtro = f" AND ({' OR '.join(condiciones)})"
    filas = db.execute(
        "SELECT ot_id, TRIM(COALESCE(posicion,'')), TRIM(COALESCE(obra,'')), COALESCE(eliminado,0),"
        " cantidad, peso, descripcion, proceso, estado, re_inspeccion, reproceso, fecha"
        f" FROM procesos WHERE TRIM(COALESCE(posicion,'')) <> ''{filtro} ORDER BY id",
        params,
    ).fetchall()

    ots_de_pieza = {}
    for ot_id, pos, obra, *_ in filas:
        if ot_id is not None:
            ots_de_pieza.setdefault((obra, pos), set()).add(int(ot_id))

    grupos = {}
    controles_sin_ot = 0
    for fila in filas:
        ot_id, pos, obra, eliminado = fila[:4]
        if ot_id is None:
            # Controles guardados sin OT: se asignan solo si no hay ambigüedad.
            candidatas = ots_de_pieza.get((obra, pos), set())
            if len(candidatas) != 1:
                if str(fila[7] or "").strip() and not int(eliminado or 0):
                    controles_sin_ot += 1
                continue
            ot_id = next(iter(candidatas))
        grupos.setdefault((int(ot_id), pos), []).append(fila)

    # Incluye filas eliminadas: una instancia sigue siéndolo si borraron a sus hermanas.
    hermanas = {}
    for ot_id, pos in grupos:
        match = _SUFIJO_INSTANCIA.match(pos)
        if match:
            clave = (ot_id, match.group(1))
            hermanas[clave] = hermanas.get(clave, 0) + 1

    piezas = []
    for (ot_id, pos), filas_pieza in grupos.items():
        activas = [f for f in filas_pieza if not int(f[3] or 0)]
        if ot_id not in ots or not activas or (ot_ids is not None and ot_id not in ot_ids):
            continue
        cantidad = max(1.0, max(_num(f[4]) for f in activas))
        descripcion = next((str(f[6]).strip() for f in reversed(activas) if str(f[6] or "").strip()), "")

        if pos.upper().startswith("INS") or "INSERTO" in descripcion.upper():
            tipo = "INSERTO"
        elif ots[ot_id][1]:
            tipo = "SIN_PINTURA"
        else:
            tipo = "PINTADA"

        unidades = cantidad
        revisar = cantidad > 1 and (ot_id, pos) in hermanas  # base cargada junto a sus instancias
        match = _SUFIJO_INSTANCIA.match(pos)
        if (
            match
            and cantidad > 1
            and pos.upper().startswith(PREFIJOS_POR_INSTANCIA)
            and 1 <= int(match.group(2)) <= cantidad
        ):
            total_hermanas = hermanas[(ot_id, match.group(1))]
            if total_hermanas > 1:
                unidades = 1.0
                revisar = total_hermanas > cantidad
            else:
                revisar = True

        piezas.append(Pieza(
            ot_id=ot_id,
            posicion=pos,
            tipo=tipo,
            unidades=unidades,
            peso_unitario=max(_num(f[5]) for f in activas),
            revisar_unidades=revisar,
            aprobados=_aprobados([f[7:12] for f in activas], PESOS_AVANCE[tipo]),
        ))
    return piezas, controles_sin_ot


def avance(piezas, hasta=None):
    """% de avance físico ponderado por kg; si ninguna pieza tiene peso, por unidades."""
    piezas = list(piezas)
    base = [(p.kg, p.avance_al(hasta)) for p in piezas if p.kg > 0]
    base = base or [(p.unidades, p.avance_al(hasta)) for p in piezas]
    total = sum(peso for peso, _ in base)
    return sum(peso * pct for peso, pct in base) / total if total else 0.0


def kg_totales(piezas):
    return sum(p.kg for p in piezas)


def kg_fabricados(piezas, desde=None, hasta=None, proceso="ARMADO"):
    """Kg con el proceso aprobado; con período, según la fecha de la primera aprobación."""
    return sum(
        p.kg for p in piezas
        if proceso in p.aprobados and _en_periodo(p.aprobados[proceso], desde, hasta)
    )


def periodo_comparable(clave, hoy, desde=None, hasta=None):
    """Período elegido y el anterior equivalente.

    Un período en curso se compara contra los mismos días del anterior.
    """
    lunes = hoy - timedelta(days=hoy.weekday())
    semana = timedelta(days=7)
    if clave == "semana":
        d, h = lunes, hoy
        prev_d, prev_h = d - semana, h - semana
    elif clave == "semana_anterior":
        d, h = lunes - semana, lunes - timedelta(days=1)
        prev_d, prev_h = d - semana, h - semana
    elif clave == "mes_anterior":
        h = hoy.replace(day=1) - timedelta(days=1)
        d = h.replace(day=1)
        prev_h = d - timedelta(days=1)
        prev_d = prev_h.replace(day=1)
    elif clave == "custom" and desde and hasta:
        d, h = sorted((desde, hasta))
        h = min(h, hoy)
        d = min(d, h)
        prev_h = d - timedelta(days=1)
        prev_d = prev_h - (h - d)
    else:
        clave = "mes"
        d, h = hoy.replace(day=1), hoy
        fin_previo = d - timedelta(days=1)
        prev_d = fin_previo.replace(day=1)
        prev_h = prev_d.replace(day=min(hoy.day, fin_previo.day))
    return {"clave": clave, "desde": d, "hasta": h, "anterior_desde": prev_d,
            "anterior_hasta": prev_h, "en_curso": h >= hoy}


def variacion(actual, anterior, en_curso=False):
    """% contra el período anterior; None si no hay base comparable.

    En un período en curso, un valor en cero es falta de carga, no una caída del 100%.
    """
    if actual is None or anterior is None or anterior <= 0 or (en_curso and actual <= 0):
        return None
    return (actual - anterior) / anterior * 100.0


PROCESOS_TALLER = (("ARMADO", "Armado"), ("SOLDADURA", "Soldadura"),
                   ("PINTURA", "Pintura"), ("DESPACHO", "Predespacho"))


def comparar_periodo(piezas, registros, ot_ids, periodo):
    """KG armados, HH y KG/HH de esas OT en el período y en el anterior."""
    piezas = [p for p in piezas if p.ot_id in ot_ids]

    def kpis(desde, hasta):
        kg = kg_fabricados(piezas, desde, hasta)
        hh = horas(registros, desde, hasta, ot_ids)
        return {"kg": kg, "hh": hh, "kg_hh": kg / hh if hh > 0 else None}

    actual = kpis(periodo["desde"], periodo["hasta"])
    anterior = kpis(periodo["anterior_desde"], periodo["anterior_hasta"])
    return {
        "actual": actual,
        "anterior": anterior,
        "variacion": {k: variacion(actual[k], anterior[k], periodo["en_curso"]) for k in actual},
    }


def kg_por_proceso(piezas_periodo, piezas_abiertas, desde, hasta):
    """Kg aprobados en cada proceso en el período y kg de OT abiertas que esperan ese proceso.

    Una pieza pasa por varios procesos: estos kg no se suman como producción.
    """
    filas = [
        {
            "proceso": nombre,
            "kg": kg_fabricados(piezas_periodo, desde, hasta, proceso),
            "pendiente": sum(p.kg for p in piezas_abiertas if p.proceso_pendiente == proceso),
        }
        for proceso, nombre in PROCESOS_TALLER
    ]
    actividad = sum(f["kg"] for f in filas)
    for fila in filas:
        fila["pct"] = fila["kg"] / actividad * 100.0 if actividad else 0.0
    return filas


def estado_atraso(real, plan, entrega, hoy):
    """'Entrega vencida', 'Atrasada' (más de 5 pts contra el plan) o None."""
    if entrega and entrega < hoy and real < 99.9:
        return "Entrega vencida"
    if plan is not None and real + 5.0 < plan:
        return "Atrasada"
    return None


def agrupar_por_ot(piezas):
    grupos = {}
    for pieza in piezas:
        grupos.setdefault(pieza.ot_id, []).append(pieza)
    return grupos


def controles_calidad(db, desde, hasta):
    """Controles de fabricación del período:
    (ot_id, obra, proceso, posición, hallazgo 'NC'/'OBS'/'OM' o None, tuvo re-inspección)."""
    # El fondo de pintura se guarda como un proceso aparte.
    nombres = {"PINTURA_FONDO": "PINTURA", "P/DESPACHO": "DESPACHO"}
    filas = db.execute(
        "SELECT ot_id, TRIM(COALESCE(obra,'')), UPPER(TRIM(proceso)), TRIM(COALESCE(posicion,'')),"
        " estado, COALESCE(re_inspeccion,'') FROM procesos"
        " WHERE fecha IS NOT NULL AND TRIM(fecha) <> '' AND fecha >= ? AND fecha <= ?"
        " AND UPPER(TRIM(proceso)) IN ('ARMADO','SOLDADURA','PINTURA','PINTURA_FONDO','DESPACHO','P/DESPACHO')"
        " AND estado IS NOT NULL AND TRIM(estado) <> '' AND COALESCE(eliminado,0) = 0",
        (desde.isoformat(), hasta.isoformat()),
    ).fetchall()
    return [
        (ot_id, obra, nombres.get(proceso, proceso), posicion,
         _tipo_hallazgo_control(estado, reinspeccion), bool(_extraer_ciclos_reinspeccion(reinspeccion)))
        for ot_id, obra, proceso, posicion, estado, reinspeccion in filas
    ]


def cargar_programacion(db):
    """{ot_id: (inicio, fin)} con el rango completo de cada OT programada."""
    rangos = {}
    for ot_id, inicio, fin in db.execute(
        "SELECT ot_id, fecha_inicio, fecha_fin FROM programacion"
    ).fetchall():
        inicio, fin = parse_fecha(inicio), parse_fecha(fin)
        if ot_id is None or not inicio or not fin:
            continue
        inicio, fin = min(inicio, fin), max(inicio, fin)
        previo = rangos.get(int(ot_id))
        rangos[int(ot_id)] = (min(previo[0], inicio), max(previo[1], fin)) if previo else (inicio, fin)
    return rangos


def avance_planificado(inicio, fin, dia):
    """% lineal según el cronograma, contando los dos extremos."""
    if dia < inicio:
        return 0.0
    if dia >= fin:
        return 100.0
    return ((dia - inicio).days + 1) / ((fin - inicio).days + 1) * 100.0


def real_contra_plan(piezas, programacion, dia):
    """Real y planificado sobre las mismas OT (solo las programadas), ponderados por kg.

    `cobertura` es el % de los kg que tienen programación.
    """
    piezas = list(piezas)
    programadas = {ot: grupo for ot, grupo in agrupar_por_ot(piezas).items() if ot in programacion}
    base = sum(kg_totales(grupo) for grupo in programadas.values())
    if not base:
        return {"real": 0.0, "plan": 0.0, "desvio": 0.0, "cobertura": 0.0}
    real = sum(kg_totales(g) * avance(g, dia) for g in programadas.values()) / base
    plan = sum(kg_totales(g) * avance_planificado(*programacion[ot], dia) for ot, g in programadas.items()) / base
    total = kg_totales(piezas)
    return {"real": real, "plan": plan, "desvio": real - plan, "cobertura": base / total * 100.0}


def eficiencia_hs(piezas, hs_previstas, registros, hasta=None):
    """(horas ganadas, horas reales) acumuladas de las OT que tienen piezas y horas previstas."""
    grupos = agrupar_por_ot(piezas)
    ots = {ot for ot, hs in hs_previstas.items() if hs and hs > 0 and ot in grupos}
    ganadas = sum(avance(grupos[ot], hasta) / 100.0 * hs_previstas[ot] for ot in ots)
    return ganadas, horas(registros, hasta=hasta, ot_ids=ots)


def cargar_horas(db):
    """Devuelve tuplas (ot_id, día, horas, estimada), una por día trabajado.

    El parte se guarda con el lunes de la semana; las horas se llevan a cada día con
    las columnas lun..sab. Sin detalle diario se reparten de lunes a viernes.
    """
    registros = []
    for fecha, ot_id, total, *dias in db.execute(
        "SELECT fecha, ot_id, horas, lun, mar, mie, jue, vie, sab FROM partes_trabajo"
    ).fetchall():
        try:
            ot_id = int(ot_id)
        except (TypeError, ValueError):
            ot_id = None
        dias = [_num(h) for h in dias]
        suma = sum(dias)
        total = _num(total) or suma
        if total <= 0:
            continue
        dia = parse_fecha(fecha)
        if dia is None:
            registros.append((ot_id, None, total, True))
            continue
        lunes = dia - timedelta(days=dia.weekday())
        estimada = suma <= 0
        if estimada:
            dias, suma = [1.0] * 5, 5.0
        for desplazamiento, horas_dia in enumerate(dias):
            if horas_dia:
                registros.append(
                    (ot_id, lunes + timedelta(days=desplazamiento), total * horas_dia / suma, estimada)
                )
    return registros


def ots_productivas(db):
    """OT que no son de mantenimiento, abiertas o cerradas."""
    return {
        int(r[0])
        for r in db.execute(
            "SELECT id FROM ordenes_trabajo WHERE COALESCE(es_mantenimiento,0) = 0"
        ).fetchall()
    }


def horas(registros, desde=None, hasta=None, ot_ids=None):
    return sum(
        h for ot_id, dia, h, _ in registros
        if (ot_ids is None or ot_id in ot_ids) and _en_periodo(dia, desde, hasta)
    )
