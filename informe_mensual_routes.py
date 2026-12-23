"""Informe mensual para el directorio: cuatro hojas A4 apaisadas, para ver en pantalla e imprimir.

Usa los mismos cálculos que Estado de Producción (`indicadores`) y el dashboard económico
(`economia`). Para un mes cerrado toma solo lo cargado hasta su último día; para el mes en
curso, lo cargado hasta hoy.
"""
import json
from datetime import date, timedelta

from flask import Blueprint, request

import economia as eco
import indicadores as ind
from db_utils import get_db
from economico_routes import (
    _E, _color_indice, _conclusion, _ensure_schema, _get_config_obra, _idx, _js_linea_hoy,
    _m, _meses_sin_gastos, _mg, _mes_corto, _semaforo,
)
from reportes_routes import _MESES, _n, _signo

informe_bp = Blueprint("informe_mensual", __name__)

MAX_OBRAS = 20
MAX_OT = 6
_VERDE, _ROJO, _NARANJA, _GRIS = "#15803d", "#b91c1c", "#c2410c", "#475569"


def meses_disponibles(hoy):
    meses = [eco.mes_de(hoy)]
    for _ in range(11):
        meses.append(eco.mes_de(date(int(meses[-1][:4]), int(meses[-1][5:7]), 1) - timedelta(days=1)))
    return meses


def _nombre_mes(mes):
    return f"{_MESES[int(mes[5:7]) - 1]} {mes[:4]}"


def _primer_dia(mes):
    return date(int(mes[:4]), int(mes[5:7]), 1)


def _ultimos_meses(mes, cantidad=6):
    meses = [mes]
    while len(meses) < cantidad:
        meses.insert(0, eco.mes_de(_primer_dia(meses[0]) - timedelta(days=1)))
    return meses


def _ot_abiertas(db, corte, en_curso):
    """OT que no son de mantenimiento y estaban sin cerrar al corte."""
    abiertas = {}
    for ot_id, obra, titulo, estado, entrega, cierre, creada in db.execute(
        "SELECT id, TRIM(COALESCE(obra,'')), COALESCE(titulo,''), estado, fecha_entrega, fecha_cierre,"
        " fecha_creacion FROM ordenes_trabajo WHERE COALESCE(es_mantenimiento,0) = 0"
    ).fetchall():
        if en_curso:
            # Igual que Estado de Producción.
            if cierre is not None or estado == "Finalizada":
                continue
        else:
            cerrada = ind.parse_fecha(cierre)
            if (cerrada and cerrada <= corte) or (not cerrada and estado == "Finalizada"):
                continue
        abiertas[int(ot_id)] = {
            "obra": obra or "Sin obra", "titulo": titulo, "entrega": ind.parse_fecha(entrega),
            "creada": ind.parse_fecha(creada),
        }
    return abiertas


def datos_produccion(db, corte, hoy):
    en_curso = eco.mes_de(corte) == eco.mes_de(hoy)
    periodo = (ind.periodo_comparable("mes", hoy) if en_curso
               else ind.periodo_comparable("mes_anterior", corte + timedelta(days=1)))
    desde, hasta = periodo["desde"], periodo["hasta"]
    productivas = ind.ots_productivas(db)
    todas = ind.cargar_piezas(db)[0]
    registros = ind.cargar_horas(db)
    piezas_prod = [p for p in todas if p.ot_id in productivas]

    tendencia = []
    for mes in _ultimos_meses(eco.mes_de(corte)):
        d1, d2 = _primer_dia(mes), min(eco.fin_de_mes(mes), corte)
        kg = ind.kg_fabricados(piezas_prod, d1, d2)
        hh = ind.horas(registros, d1, d2, productivas)
        tendencia.append((mes, kg, hh, kg / hh if hh > 0 else None))

    por_ot = ind.agrupar_por_ot(piezas_prod)
    abiertas = _ot_abiertas(db, corte, en_curso)
    if not en_curso:
        abiertas = {
            k: v for k, v in abiertas.items()
            if not (v["creada"] and v["creada"] > corte and not ind.avance(por_ot.get(k, []), corte))
        }
    piezas_abiertas = [p for p in piezas_prod if p.ot_id in abiertas]
    programacion = ind.cargar_programacion(db)

    atencion, entregas = [], []
    for ot_id, ot in abiertas.items():
        grupo = por_ot.get(ot_id, [])
        real = ind.avance(grupo, corte)
        plan = ind.avance_planificado(*programacion[ot_id], corte) if ot_id in programacion else None
        estado = ind.estado_atraso(real, plan, ot["entrega"], corte)
        fila = {"ot": ot_id, "obra": ot["obra"], "titulo": ot["titulo"], "entrega": ot["entrega"],
                "real": real, "plan": plan, "estado": estado}
        if estado:
            atencion.append(fila)
        if ot["entrega"] and corte < ot["entrega"] <= corte + timedelta(days=45) and real < 99.9:
            entregas.append(fila)
    atencion.sort(key=lambda f: f["real"] - f["plan"] if f["plan"] is not None else f["real"] - 100.0)
    entregas.sort(key=lambda f: f["entrega"])

    controles = [c for c in ind.controles_calidad(db, desde, hasta) if c[0] is None or c[0] in productivas]
    nc = sum(1 for c in controles if c[4] == "NC")
    formales = db.execute(
        "SELECT fecha_hallazgo, estado_tratamiento FROM hallazgos_calidad"
        " WHERE UPPER(TRIM(COALESCE(tipo_hallazgo,''))) = 'NC'"
    ).fetchall()
    nc_mes = sum(1 for f, _ in formales if (d := ind.parse_fecha(f)) and desde <= d <= hasta)
    nc_abiertas = sum(1 for _, e in formales if str(e or "").strip().upper() in ("", "ABIERTO", "EN PROCESO"))

    avance = avance_delta = None
    if piezas_abiertas:
        avance = ind.avance(piezas_abiertas, corte)
        avance_delta = avance - ind.avance(piezas_abiertas, desde - timedelta(days=1))

    return {
        "en_curso": en_curso, "periodo": periodo,
        "kpis": ind.comparar_periodo(piezas_prod, registros, productivas, periodo),
        "tendencia": tendencia,
        "procesos": ind.kg_por_proceso(piezas_prod, piezas_abiertas, desde, hasta),
        "abiertas": len(abiertas), "avance": avance, "avance_delta": avance_delta,
        "plan": ind.real_contra_plan(piezas_abiertas, programacion, corte),
        "atencion": atencion, "entregas": entregas,
        "sin_programacion": sum(1 for k in abiertas if k not in programacion),
        "calidad": {
            "controles": len(controles), "nc": nc,
            "obs": sum(1 for c in controles if c[4] == "OBS"),
            "om": sum(1 for c in controles if c[4] == "OM"),
            "reinspecciones": sum(1 for c in controles if c[5]),
            "indice": (1 - nc / len(controles)) * 100.0 if controles else None,
            "nc_mes": nc_mes, "nc_abiertas": nc_abiertas,
        },
        "revisar_unidades": sum(1 for p in piezas_abiertas if p.revisar_unidades),
    }


def datos_economia(db, corte, en_curso):
    datos = eco.cargar(db, lambda obra: _get_config_obra(db, obra), corte=None if en_curso else corte)
    obras = {}
    for o in datos["ots"].values():
        if not o["mant"]:
            obras.setdefault(o["obra"], []).append(o)
    ots = [o for grupo in obras.values() for o in grupo]
    total = eco.resumen(ots)
    mes = eco.mes_de(corte)
    flujo = {m: v for m, v in eco.flujo_mensual(datos).items() if m <= mes and v["total"]}
    meses = _ultimos_meses(mes)
    filas = []
    for obra, grupo in obras.items():
        agg = eco.resumen(grupo)
        filas.append({
            "obra": obra, "cliente": grupo[0]["cliente"], "agg": agg, "semaforo": _semaforo(agg),
            "ganancia": agg["p"]["pv"] - agg["p"]["imp"] - agg["proy"]["cd"],
        })
    anterior = eco.mes_de(_primer_dia(mes) - timedelta(days=1))
    return {
        "total": total, "cifras": eco.cifras(total, ots), "filas": filas, "ots": ots,
        "ev": eco.evm(ots), "serie": eco.series_evm(ots, hoy=corte),
        "flujo": flujo, "meses": meses, "venta_mes": eco.venta_por_mes(ots, meses),
        "egreso_mes": flujo.get(mes, {}).get("total", 0.0),
        "egreso_anterior": flujo.get(anterior, {}).get("total", 0.0),
        "sin_gastos": _meses_sin_gastos(flujo, datos["gastos_fijos_mes"], mes),
        "sin_piezas": [o for o in ots if o["p"]["pv"] > 0 and not o["piezas"]],
    }


# ── Presentación ─────────────────────────────────────────────────────────────

def _pct(parte, base):
    return parte / base * 100.0 if base else 0.0


def _dinero(valor):
    return ("−" if valor < 0 else "") + _m(abs(valor))


def _millones(valor):
    return ("−" if valor < 0 else "") + f"$ {_n(abs(valor) / 1e6, 1)} M"


def _variacion(valor, sube_es_bueno=True, sufijo="vs mes anterior"):
    if valor is None:
        return "sin datos comparables"
    color = _GRIS if sube_es_bueno is None else (_VERDE if (valor >= 0) == sube_es_bueno else _ROJO)
    return f'<b style="color:{color};">{"▲" if valor > 0 else "▼" if valor < 0 else "="} {_signo(valor)}%</b> {sufijo}'


def _kpi(titulo, valor, sub, color="#1e293b"):
    return (f'<div class="kpi"><div class="t">{titulo}</div><div class="v" style="color:{color};">{valor}</div>'
            f'<div class="s">{sub}</div></div>')


def _tabla(cabecera, filas, clase=""):
    head = "".join(f'<th class="{c}">{t}</th>' for t, c in cabecera)
    return f'<table class="{clase}"><thead><tr>{head}</tr></thead><tbody>{filas}</tbody></table>'


def _lista_ot(filas, limite=5):
    nombres = ", ".join(f"OT {f['ot']} ({_E(f['obra'])})" for f in filas[:limite])
    return nombres + (f" y {len(filas) - limite} más" if len(filas) > limite else "")


def _pct0(valor):
    return "–" if valor is None else f"{valor:.0f}%"


def _semaforo_general(area, estado, motivo):
    color, fondo = {"En control": (_VERDE, "#f0fdf4"), "Atención": (_NARANJA, "#fff7ed"),
                    "Crítico": (_ROJO, "#fef2f2")}[estado]
    return (f'<div class="semaforo" style="background:{fondo};border-color:{color};"><i style="background:{color};"></i>'
            f'<div><em>{area}</em><b style="color:{color};">{estado}</b><span>{motivo}</span></div></div>')


def _pagina_resumen(mes, prod, econ, corte):
    kpis, total, c = prod["kpis"], econ["total"], econ["cifras"]
    pv = total["p"]["pv"]
    desvio = prod["plan"]["desvio"] if prod["plan"]["cobertura"] else None
    vencidas = sum(1 for f in prod["atencion"] if f["estado"] == "Entrega vencida")
    criticas = [f["obra"] for f in econ["filas"] if f["semaforo"][3] == "Crítico"]
    venta_mes = econ["venta_mes"][-1]

    tarjetas_prod = (
        _kpi("Kg fabricados en el mes", _n(kpis["actual"]["kg"]), _variacion(kpis["variacion"]["kg"]))
        + _kpi("Productividad", _n(kpis["actual"]["kg_hh"], 2) + " <small>kg/HH</small>",
               _variacion(kpis["variacion"]["kg_hh"]))
        + _kpi("Avance físico · OT en curso", "—" if prod["avance"] is None else _n(prod["avance"], 1) + "%",
               "" if prod["avance_delta"] is None else f"{_signo(prod['avance_delta'])} pts en el mes")
        + _kpi("Desvío contra programa", "—" if desvio is None else f"{_signo(desvio)} pts",
               "OT programadas", _GRIS if desvio is None else (_ROJO if desvio < -5 else _VERDE))
    )
    tarjetas_econ = (
        _kpi("Precio de venta", _millones(pv), f"{len(econ['filas'])} obras")
        + _kpi("Venta ejecutada", _millones(c["venta_ejecutada"]),
               f"{_pct(c['venta_ejecutada'], pv):.0f}% según avance", "#0e7490")
        + _kpi("Egresos del mes", _millones(econ["egreso_mes"]),
               _variacion(ind.variacion(econ["egreso_mes"], econ["egreso_anterior"]), None), _NARANJA)
        + _kpi("Resultado proyectado", _millones(c["resultado"]), f"{_pct(c['resultado'], pv):.1f}% de las ventas",
               _VERDE if c["resultado"] >= 0 else _ROJO)
    )

    if desvio is not None and desvio < -10:
        estado_p, motivo_p = "Crítico", f"Producción {_n(-desvio, 1)} pts por debajo del programa."
    elif prod["atencion"] or (desvio is not None and desvio < -5):
        estado_p = "Atención"
        motivo_p = f"{len(prod['atencion'])} OT atrasadas o con entrega vencida ({vencidas} vencidas)."
    else:
        estado_p, motivo_p = "En control", "Sin OT atrasadas."
    margen = _pct(c["resultado"], pv)
    if c["resultado"] < 0:
        estado_e, motivo_e = "Crítico", "El resultado proyectado del taller es negativo."
    elif margen < 10 or criticas:
        estado_e = "Atención"
        motivo_e = (f"Obras con costo crítico: {_E(', '.join(criticas[:4]))}."
                    if criticas else f"Resultado menor al 10% de las ventas ({margen:.1f}%).")
    else:
        estado_e, motivo_e = "En control", f"Resultado {margen:.1f}% de las ventas."

    hechos = [
        f"Se fabricaron <b>{_n(kpis['actual']['kg'])} kg</b> con <b>{_n(kpis['actual']['hh'])} HH</b>.",
        f"Venta ejecutada en el mes: <b>{_millones(venta_mes)}</b>; egresos: <b>{_millones(econ['egreso_mes'])}</b>.",
        (f"{len(prod['atencion'])} OT requieren atención: {_lista_ot(prod['atencion'], 3)}."
         if prod["atencion"] else "Ninguna OT atrasada ni vencida."),
    ]
    cal = prod["calidad"]
    if cal["controles"]:
        hechos.append(f"Calidad: {cal['controles']} controles, {cal['nc']} No Conforme "
                      f"(índice {cal['indice']:.1f}%).")

    decisiones = []
    if prod["atencion"]:
        decisiones.append(f"Plan de recuperación para {_lista_ot(prod['atencion'], 3)}.")
    if criticas:
        decisiones.append(f"Revisar costos de {', '.join(_E(o) for o in criticas[:4])}.")
    if econ["sin_gastos"]:
        decisiones.append(f"Cargar gastos fijos de {', '.join(_mes_corto(m) for m in econ['sin_gastos'])}.")
    if total["sin_ppto"]:
        decisiones.append("Completar presupuesto de " + ", ".join(f"OT {x}" for x in total["sin_ppto"][:5]) + ".")
    sugeridas = "<br>".join(f"• {d}" for d in decisiones) or "• Sin decisiones pendientes."

    titulo, detalle = _conclusion(total, c, ", ".join(_mes_corto(m) for m in econ["sin_gastos"]))
    color = _VERDE if c["resultado"] >= 0 else _ROJO
    return f"""
  <div class="bloque">Producción</div>
  <div class="kpis">{tarjetas_prod}</div>
  <div class="bloque">Economía</div>
  <div class="kpis">{tarjetas_econ}</div>
  <div class="dos">
    {_semaforo_general("Producción", estado_p, motivo_p)}
    {_semaforo_general("Economía", estado_e, motivo_e)}
  </div>
  <div class="conclusion" style="border-left-color:{color};"><b style="color:{color};">{titulo}</b><span>{detalle}</span></div>
  <div class="dos">
    <div class="caja"><h3>Hechos del mes</h3><ul>{''.join(f'<li>{h}</li>' for h in hechos)}</ul></div>
    <div class="caja"><h3>Decisiones requeridas</h3>
      <div id="decisiones" contenteditable="true" data-clave="informe_decisiones_{mes}">{sugeridas}</div>
      <button type="button" class="no-print restaurar" id="restaurar">Restaurar sugerencias</button></div>
  </div>"""


def _pagina_produccion(prod, corte):
    kpis, cal = prod["kpis"], prod["calidad"]
    tarjetas = (
        _kpi("Kg fabricados", _n(kpis["actual"]["kg"]), f"anterior: {_n(kpis['anterior']['kg'])}")
        + _kpi("Horas hombre", _n(kpis["actual"]["hh"]), f"anterior: {_n(kpis['anterior']['hh'])}")
        + _kpi("Productividad", _n(kpis["actual"]["kg_hh"], 2) + " <small>kg/HH</small>",
               f"anterior: {_n(kpis['anterior']['kg_hh'], 2)}")
        + _kpi("OT en curso", str(prod["abiertas"]), f"{len(prod['atencion'])} atrasadas o vencidas",
               _ROJO if prod["atencion"] else _VERDE)
    )
    col_pendiente = prod["en_curso"]
    procesos = "".join(
        f'<tr><td>{f["proceso"]}</td><td class="num">{_n(f["kg"])}</td>'
        + (f'<td class="num">{_n(f["pendiente"])}</td>' if col_pendiente else "") + "</tr>"
        for f in prod["procesos"]
    )
    cabecera_proc = [("Proceso", ""), ("Kg del mes", "num")] + ([("Kg que esperan", "num")] if col_pendiente else [])
    indice = "s/d" if cal["indice"] is None else f"{cal['indice']:.1f}%"
    calidad = "".join(f'<tr><td>{n}</td><td class="num">{v}</td></tr>' for n, v in (
        ("Controles del mes", cal["controles"]), ("No Conforme", cal["nc"]),
        ("Observaciones / Oport. de mejora", f"{cal['obs']} / {cal['om']}"),
        ("Re-inspeccionados", cal["reinspecciones"]), ("Índice sin No Conforme", indice),
        ("NC formales abiertas en el mes / sin cerrar hoy", f"{cal['nc_mes']} / {cal['nc_abiertas']}"),
    ))
    filas_ot = "".join(
        f'<tr><td>OT {f["ot"]}</td><td>{_E(f["obra"])}</td><td class="corto">{_E(f["titulo"])}</td>'
        f'<td class="num">{f["entrega"].strftime("%d/%m/%Y") if f["entrega"] else "–"}</td>'
        f'<td class="num">{_pct0(f["real"])}</td><td class="num">{_pct0(f["plan"])}</td>'
        f'<td style="color:{_ROJO if f["estado"] == "Entrega vencida" else _NARANJA};font-weight:700;">{f["estado"]}</td></tr>'
        for f in prod["atencion"][:MAX_OT]
    ) or '<tr><td colspan="7">Ninguna OT atrasada ni vencida al corte.</td></tr>'
    resto = len(prod["atencion"]) - MAX_OT
    return f"""
  <div class="kpis">{tarjetas}</div>
  <div class="caja"><h3>Kg fabricados y productividad por mes</h3><canvas id="g_prod" width="1010" height="138"></canvas></div>
  <div class="dos">
    <div class="caja"><h3>Kg aprobados por proceso</h3>{_tabla(cabecera_proc, procesos)}
      <p class="nota">Cada pieza pasa por varios procesos: estos kg no se suman.</p></div>
    <div class="caja"><h3>Calidad</h3>{_tabla([("Indicador", ""), ("Valor", "num")], calidad)}</div>
  </div>
  <div class="caja"><h3>OT que requieren atención</h3>
    {_tabla([("OT", ""), ("Obra", ""), ("Descripción", ""), ("Entrega", "num"), ("Avance", "num"), ("Programado", "num"), ("Estado", "")], filas_ot)}
    {f'<p class="nota">Y {resto} OT más.</p>' if resto > 0 else ""}</div>"""


def _pagina_economia(econ):
    total, c = econ["total"], econ["cifras"]
    p, proy, gastado = total["p"], total["proy"], total["r"]["cd"]
    tarjetas = (
        _kpi("Costo directo previsto", _millones(p["cd"]), "presupuesto")
        + _kpi("Costo directo ejecutado", _millones(gastado), f"{_pct(gastado, p['cd']):.0f}% del previsto", "#0369a1")
        + _kpi("Costo directo proyectado", _millones(proy["cd"]),
               f"{_signo(total['sobrecosto'])}% contra lo previsto", _ROJO if total["sobrecosto"] > 0.05 else _VERDE)
        + _kpi("Margen de obra proyectado", _mg(total["margen_obra"]), "venta − impuestos − costo directo",
               _VERDE if c["beneficio"] >= 0 else _ROJO)
    )

    def prioridad(f):
        return (f["semaforo"][3] not in ("Crítico", "Atención") and f["ganancia"] >= 0, -f["agg"]["p"]["pv"])

    elegidas = sorted(econ["filas"], key=prioridad)
    # Si sobran obras, las sin desvíos más chicas se agrupan en una fila.
    cupo = len(elegidas) if len(elegidas) <= MAX_OBRAS else MAX_OBRAS - 1
    visibles, resto = elegidas[:cupo], elegidas[cupo:]
    visibles.sort(key=lambda f: f["ganancia"])

    def fila(nombre, avance, previsto, real, proyectado, ganancia, estado, color):
        return (f'<tr><td>{nombre}</td><td class="num">{avance:.0f}%</td><td class="num">{_m(previsto)}</td>'
                f'<td class="num">{_m(real)}</td><td class="num">{_m(proyectado)}</td>'
                f'<td class="num" style="color:{_VERDE if ganancia >= 0 else _ROJO};font-weight:700;">{_dinero(ganancia)}</td>'
                f'<td style="color:{color};font-weight:700;">{estado}</td></tr>')

    filas = "".join(
        fila(f'<b>{_E(f["obra"])}</b> <span class="chico">{_E(f["cliente"])}</span>', f["agg"]["avf"],
             f["agg"]["p"]["cd"], f["agg"]["r"]["cd"], f["agg"]["proy"]["cd"], f["ganancia"],
             f["semaforo"][3], f["semaforo"][2])
        for f in visibles
    )
    if resto:
        agg = eco.resumen(o for o in econ["ots"] if o["obra"] in {f["obra"] for f in resto})
        filas += fila(f"Otras {len(resto)} obras sin desvíos", agg["avf"], agg["p"]["cd"], agg["r"]["cd"],
                      agg["proy"]["cd"], sum(f["ganancia"] for f in resto), "", _GRIS)
    filas += (f'<tr class="total"><td>Total</td><td class="num">{total["avf"]:.0f}%</td><td class="num">{_m(p["cd"])}</td>'
              f'<td class="num">{_m(gastado)}</td><td class="num">{_m(proy["cd"])}</td>'
              f'<td class="num">{_dinero(c["beneficio"])}</td><td></td></tr>')

    rubros = "".join(
        f'<tr><td>{nombre}</td><td class="num">{_m(p[k])}</td><td class="num">{_m(total["r"][k])}</td>'
        f'<td class="num">{_m(proy[k])}</td><td class="num" style="color:{_ROJO if proy[k] - p[k] > 0.5 else _GRIS};">'
        f'{_dinero(proy[k] - p[k])}</td></tr>'
        for k, nombre in eco.RUBROS if p[k] or total["r"][k] or proy[k]
    )
    return f"""
  <div class="kpis">{tarjetas}</div>
  <div class="caja"><h3>Resultado por obra</h3>
    {_tabla([("Obra", ""), ("Avance", "num"), ("Costo previsto", "num"), ("Gastado", "num"), ("Proyectado", "num"), ("Gana / pierde", "num"), ("Estado", "")], filas, "densa")}
  </div>
  <div class="caja"><h3>Costo directo por rubro</h3>
    {_tabla([("Rubro", ""), ("Previsto", "num"), ("Gastado", "num"), ("Proyectado", "num"), ("Desvío al cierre", "num")], rubros, "densa")}
  </div>"""


def _pagina_proyeccion(prod, econ, corte):
    ev, total = econ["ev"], econ["total"]
    tarjetas = (
        _kpi("SPI · plazo", _idx(ev["spi"]), "1.00 = en tiempo", _color_indice(ev["spi"]))
        + _kpi("CPI · mano de obra", _idx(ev["cpi"]), "1.00 = según lo previsto", _color_indice(ev["cpi"]))
        + _kpi("Costo estimado al cierre", _millones(ev["eac"]), f"presupuesto {_millones(ev['bac'])}")
        + _kpi("Desvío estimado al cierre", _millones(ev["vac"]), "positivo = ahorro",
               _VERDE if ev["vac"] >= 0 else _ROJO)
    )
    entregas = "".join(
        f'<tr><td>OT {f["ot"]}</td><td>{_E(f["obra"])}</td><td class="num">{f["entrega"].strftime("%d/%m")}</td>'
        f'<td class="num">{f["real"]:.0f}%</td></tr>'
        for f in prod["entregas"][:6]
    ) or '<tr><td colspan="4">Sin entregas en los próximos 45 días.</td></tr>'
    datos = []
    if econ["sin_gastos"]:
        datos.append(f"Faltan gastos fijos de {', '.join(_mes_corto(m) for m in econ['sin_gastos'])}: "
                     "el resultado real es menor.")
    if total["sin_ppto"]:
        datos.append("OT con costos y sin presupuesto: " + ", ".join(f"OT {x}" for x in total["sin_ppto"][:6]) + ".")
    if econ["sin_piezas"]:
        datos.append(f"{len(econ['sin_piezas'])} OT con precio y sin piezas cargadas "
                     f"({_millones(sum(o['p']['pv'] for o in econ['sin_piezas']))}) figuran sin avance.")
    if prod["sin_programacion"]:
        datos.append(f"{prod['sin_programacion']} OT en curso sin programación: no entran en el desvío ni en el SPI.")
    if prod["revisar_unidades"]:
        datos.append(f"{prod['revisar_unidades']} posiciones con cantidades a revisar.")
    datos = datos or ["Sin observaciones."]
    return f"""
  <div class="kpis">{tarjetas}</div>
  <div class="dos">
    <div class="caja"><h3>Curva S · valor ganado</h3><canvas id="g_curva" width="495" height="230"></canvas></div>
    <div class="caja"><h3>Venta ejecutada contra egresos</h3><canvas id="g_flujo" width="495" height="230"></canvas></div>
  </div>
  <div class="dos">
    <div class="caja"><h3>Entregas de los próximos 45 días</h3>
      {_tabla([("OT", ""), ("Obra", ""), ("Entrega", "num"), ("Avance", "num")], entregas)}</div>
    <div class="caja"><h3>Calidad de los datos</h3><ul>{''.join(f'<li>{d}</li>' for d in datos)}</ul>
      <p class="nota">Avance físico ponderado por kg; venta ejecutada ponderada por precio. Venta ejecutada no es cobranza.
        Costos sin impuestos.</p></div>
  </div>
  <div class="firmas">
    <div><img src="/firma-supervisor/002-Dani.png" alt="Firma Daniel Hereñu"><i></i><span>Jefe de Producción</span><b>Daniel Hereñu</b></div>
    <div><img src="/firma-supervisor/003-Gabi.png" alt="Firma Gabriel Ibarra"><i></i><span>Coordinador de Proyectos</span><b>Gabriel Ibarra</b></div>
  </div>"""


def _graficos(prod, econ, corte, en_curso):
    serie = econ["serie"]
    etiquetas = [_mes_corto(m) for m, *_ in prod["tendencia"]]
    flujo = econ["flujo"]
    egresos = {k: [round(flujo.get(m, {}).get(k, 0.0)) for m in econ["meses"]] for k in ("mo", "compras", "estructura")}
    rotulo = "HOY" if en_curso else "CORTE"
    return f"""
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<script>
(function(){{
  Chart.defaults.responsive = false;
  Chart.defaults.animation = false;
  Chart.defaults.devicePixelRatio = 2;
  Chart.defaults.font.size = 10;
  const millones = v => '$' + (v / 1000000).toLocaleString('es-AR', {{maximumFractionDigits: 0}}) + 'M';
  const leyenda = {{ position: 'top', labels: {{ boxWidth: 10 }} }};
  new Chart(document.getElementById('g_prod'), {{
    data: {{ labels: {json.dumps(etiquetas)}, datasets: [
      {{type: 'bar', label: 'Kg fabricados', data: {json.dumps([round(t[1]) for t in prod["tendencia"]])}, backgroundColor: '#2563eb', yAxisID: 'y'}},
      {{type: 'line', label: 'kg/HH', data: {json.dumps([None if t[3] is None else round(t[3], 2) for t in prod["tendencia"]])}, borderColor: '#f59e0b', backgroundColor: '#f59e0b', borderWidth: 2.5, yAxisID: 'y1'}}
    ]}},
    options: {{ plugins: {{ legend: leyenda }}, scales: {{ y: {{ beginAtZero: true }},
      y1: {{ position: 'right', beginAtZero: true, grid: {{ display: false }} }} }} }}
  }});
  const linea = (label, data, color, extra) => Object.assign(
    {{label, data, borderColor: color, backgroundColor: color, borderWidth: 2, pointRadius: 0, tension: .3}}, extra);
  new Chart(document.getElementById('g_curva'), {{
    type: 'line', data: {{ labels: {json.dumps([_mes_corto(m) for m in serie["meses"]])}, datasets: [
      linea('Planificado', {json.dumps(serie["pv"])}, '#6366f1'),
      linea('Ganado', {json.dumps(serie["ev"])}, '#0891b2'),
      linea('Gastado', {json.dumps(serie["ac"])}, '#dc2626'),
      linea('Proyección', {json.dumps(serie["eac"])}, '#f59e0b', {{borderDash: [6, 4]}})
    ]}},
    options: {{ plugins: {{ legend: leyenda }}, scales: {{ y: {{ beginAtZero: true, ticks: {{ callback: millones }} }} }} }},
    plugins: [{_js_linea_hoy(serie["hoy"], corte, rotulo)}]
  }});
  new Chart(document.getElementById('g_flujo'), {{
    type: 'bar', data: {{ labels: {json.dumps([_mes_corto(m) for m in econ["meses"]])}, datasets: [
      {{label: 'Venta ejecutada', data: {json.dumps([round(v) for v in econ["venta_mes"]])}, backgroundColor: '#16a34a', stack: 'v'}},
      {{label: 'Mano de obra', data: {json.dumps(egresos["mo"])}, backgroundColor: '#0891b2', stack: 'e'}},
      {{label: 'Compras', data: {json.dumps(egresos["compras"])}, backgroundColor: '#6366f1', stack: 'e'}},
      {{label: 'Estructura', data: {json.dumps(egresos["estructura"])}, backgroundColor: '#f59e0b', stack: 'e'}}
    ]}},
    options: {{ plugins: {{ legend: leyenda }}, scales: {{ x: {{ stacked: true }},
      y: {{ stacked: true, beginAtZero: true, ticks: {{ callback: millones }} }} }} }}
  }});

  const caja = document.getElementById('decisiones'), clave = caja.dataset.clave;
  const sugeridas = caja.innerHTML;
  const guardado = localStorage.getItem(clave);
  if (guardado !== null) caja.innerText = guardado;
  caja.addEventListener('input', () => localStorage.setItem(clave, caja.innerText));
  document.getElementById('restaurar').addEventListener('click', () => {{
    localStorage.removeItem(clave); caja.innerHTML = sugeridas;
  }});
  const ajustar = () => {{ document.getElementById('hojas').style.zoom = Math.min(1, (window.innerWidth - 16) / 1123); }};
  window.addEventListener('resize', ajustar); ajustar();
}})();
</script>"""


_CSS = """
*{box-sizing:border-box;margin:0;padding:0;}
body{font-family:Arial,Helvetica,sans-serif;background:#cbd5e1;color:#1f2937;font-size:11px;}
.barra{position:sticky;top:0;z-index:5;display:flex;gap:10px;align-items:center;flex-wrap:wrap;background:#1e293b;color:#fff;padding:9px 14px;}
.barra a,.barra button,.barra select{font-size:12px;font-weight:700;border-radius:6px;border:none;padding:6px 12px;}
.barra a{color:#fff;background:rgba(255,255,255,.15);text-decoration:none;}
.barra button{background:#e36c09;color:#fff;cursor:pointer;}
.barra span{font-size:11px;color:#cbd5e1;}
#hojas{padding:8px 0;}
.hoja{width:297mm;height:210mm;margin:0 auto 8mm;background:#fff;padding:8mm 10mm;display:flex;flex-direction:column;gap:2.6mm;overflow:hidden;box-shadow:0 4px 18px rgba(15,23,42,.25);}
.cab{display:flex;align-items:center;gap:10px;border-bottom:3px solid #e36c09;padding-bottom:2mm;}
.cab img{height:30px;}.cab h1{font-size:16px;}.cab .sub{font-size:10px;color:#64748b;}
.cab .sec{margin-left:auto;text-align:right;}.cab .sec b{display:block;font-size:13px;color:#e36c09;text-transform:uppercase;}
.pie{margin-top:auto;display:flex;justify-content:space-between;font-size:9px;color:#94a3b8;border-top:1px solid #e5e7eb;padding-top:1.5mm;}
.bloque{font-size:10px;font-weight:800;letter-spacing:.1em;text-transform:uppercase;color:#64748b;}
.kpis{display:grid;grid-template-columns:repeat(4,1fr);gap:2.6mm;}
.kpi{border:1px solid #e2e8f0;border-top:3px solid #1e293b;border-radius:6px;padding:2mm 3mm;}
.kpi .t{font-size:9px;font-weight:700;color:#64748b;text-transform:uppercase;}
.kpi .v{font-size:21px;font-weight:800;margin:1mm 0;white-space:nowrap;}.kpi .v small{font-size:11px;color:#64748b;}
.kpi .s{font-size:9px;color:#64748b;}
.dos{display:grid;grid-template-columns:1fr 1fr;gap:2.6mm;}
.semaforo{display:flex;gap:8px;align-items:center;border:1px solid;border-radius:6px;padding:2mm 3mm;}
.semaforo i{width:14px;height:14px;border-radius:50%;flex:none;}
.semaforo em{display:block;font-style:normal;font-size:9px;color:#64748b;text-transform:uppercase;font-weight:700;}
.semaforo b{display:block;font-size:13px;}.semaforo span{font-size:10px;}
.conclusion{border:1px solid #e2e8f0;border-left:5px solid;border-radius:6px;padding:2.5mm 3mm;}
.conclusion b{display:block;font-size:16px;margin-bottom:1mm;}.conclusion span{font-size:11px;line-height:1.45;}
.caja{border:1px solid #e2e8f0;border-radius:6px;padding:2mm 3mm;min-width:0;}
.caja h3{font-size:10px;text-transform:uppercase;color:#9a3412;margin-bottom:1.5mm;}
.caja ul{padding-left:4mm;line-height:1.55;}
#decisiones{min-height:22mm;line-height:1.55;outline:1px dashed transparent;white-space:pre-wrap;}
#decisiones:hover,#decisiones:focus{outline-color:#e36c09;}
.restaurar{margin-top:1mm;font-size:9px;background:none;border:none;color:#9a3412;cursor:pointer;}
table{width:100%;border-collapse:collapse;font-size:10px;}
th{text-align:left;font-size:8.5px;text-transform:uppercase;color:#64748b;border-bottom:1px solid #cbd5e1;padding:1mm 1.5mm;}
td{padding:1mm 1.5mm;border-bottom:1px solid #f1f5f9;}
th.num,td.num{text-align:right;white-space:nowrap;}
table.densa td{padding:.35mm 1.5mm;font-size:9.5px;}
td.corto{max-width:60mm;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
tr.total td{font-weight:800;border-top:2px solid #94a3b8;background:#f8fafc;}
.chico{font-size:8.5px;color:#94a3b8;}
.nota{font-size:8.5px;color:#94a3b8;margin-top:1mm;}
canvas{display:block;max-width:100%;}
.firmas{display:flex;justify-content:space-around;margin-top:auto;text-align:center;}
.firmas div{display:flex;flex-direction:column;align-items:center;width:60mm;}
.firmas img{height:11mm;object-fit:contain;}.firmas i{width:100%;border-top:1px solid #374151;margin:1mm 0;}
.firmas span{font-size:9px;color:#64748b;}
.firmas + .pie{margin-top:0;}
@media print{
  @page{size:A4 landscape;margin:0;}
  *{-webkit-print-color-adjust:exact!important;print-color-adjust:exact!important;}
  body{background:#fff;}
  #hojas{zoom:1!important;padding:0;}
  .hoja{margin:0;box-shadow:none;break-after:page;page-break-after:always;}
  .hoja:last-child{break-after:auto;page-break-after:auto;}
  .no-print{display:none!important;}
}
"""


@informe_bp.route("/modulo/economico/informe-mensual")
def informe_mensual():
    db = get_db(); _ensure_schema(db)
    hoy = date.today()
    meses = meses_disponibles(hoy)
    mes = request.args.get("mes", "")
    # Por defecto, el último mes cerrado.
    mes = mes if mes in meses else meses[1]
    corte = min(eco.fin_de_mes(mes), hoy)
    en_curso = mes == eco.mes_de(hoy)
    prod = datos_produccion(db, corte, hoy)
    econ = datos_economia(db, corte, en_curso)
    if not econ["filas"]:
        return "<p>Sin datos de obras para el informe.</p><a href='/modulo/economico'>← Volver</a>"

    titulo = f"Informe mensual de gestión · {_nombre_mes(mes)}" + (" (parcial)" if en_curso else "")
    paginas = (
        ("Resumen ejecutivo", _pagina_resumen(mes, prod, econ, corte)),
        ("Producción", _pagina_produccion(prod, corte)),
        ("Economía", _pagina_economia(econ)),
        ("Proyección y riesgos", _pagina_proyeccion(prod, econ, corte)),
    )
    hojas = "".join(
        f'<div class="hoja"><div class="cab"><img src="/logo-a3" alt="A3"><div><h1>{titulo}</h1>'
        f'<div class="sub">A3 Servicios Constructivos</div></div>'
        f'<div class="sec"><b>{seccion}</b><div class="sub">Corte al {corte:%d/%m/%Y}</div></div></div>'
        f'{cuerpo}<div class="pie"><span>Uso interno — Directorio</span>'
        f'<span>Emitido {hoy:%d/%m/%Y} · Página {i} de {len(paginas)}</span></div></div>'
        for i, (seccion, cuerpo) in enumerate(paginas, 1)
    )
    opciones = "".join(
        f'<option value="{m}" {"selected" if m == mes else ""}>{_nombre_mes(m)}'
        f'{" (en curso)" if m == meses[0] else ""}</option>'
        for m in meses
    )
    return f"""<!DOCTYPE html><html lang="es"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{titulo}</title><style>{_CSS}</style></head><body>
<div class="barra no-print">
  <a href="/modulo/economico">← Módulo Económico</a>
  <form method="get"><select name="mes" onchange="this.form.submit()">{opciones}</select></form>
  <button type="button" onclick="window.print()">🖨 Imprimir / Guardar PDF</button>
  <span>En el diálogo: destino «Guardar como PDF», horizontal, sin márgenes. Las decisiones se pueden editar antes de imprimir.</span>
</div>
<div id="hojas">{hojas}</div>
{_graficos(prod, econ, corte, en_curso)}
</body></html>"""
