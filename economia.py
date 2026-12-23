"""Cálculo único de costos, proyección, márgenes, valor ganado (EVM) y flujo.

Las pantallas económicas consumen estas funciones para mostrar el mismo número.
Todos los costos son sin impuestos. Solo lee la base.
"""
import calendar
from datetime import date, timedelta

import indicadores as ind

RUBROS = (
    ("mat", "Materiales"), ("pintura", "Pintura"), ("fletes", "Fletes"), ("sub", "Subcontratos"),
    ("mo", "Mano de Obra"), ("cons", "Consumibles"), ("ing", "Ingeniería"),
)
CLAVES = tuple(clave for clave, _ in RUBROS)
MANO_DE_OBRA = ("mo", "cons")
# Conceptos de la carga mensual de compras.
CONCEPTOS = {nombre: clave for clave, nombre in RUBROS if clave not in MANO_DE_OBRA}


def proyectar(previsto, real, avance, cerrada):
    """Costo al cierre por rubro.

    Cerrada económicamente o fabricada al 100%: el real. Abierta: en compras el mayor entre
    real y previsto (lo ya comprado no se extrapola); en mano de obra y consumibles, el real
    más lo previsto para el trabajo que falta.
    """
    if cerrada or avance >= 99.95:
        return dict(real)
    pendiente = 1.0 - min(max(avance, 0.0), 100.0) / 100.0
    return {
        r: real[r] + previsto[r] * pendiente if r in MANO_DE_OBRA else max(real[r], previsto[r])
        for r in real
    }


def margenes(pv, impuestos, costo_proyectado, estructura):
    """(margen de obra %, margen neto %); (None, None) sin precio de venta."""
    if pv <= 0:
        return None, None
    obra = (pv - impuestos - costo_proyectado) / pv * 100.0
    return obra, obra - estructura / pv * 100.0


def mes_de(dia):
    return f"{dia.year}-{dia.month:02d}"


def fin_de_mes(mes):
    anio, numero = int(mes[:4]), int(mes[5:7])
    return date(anio, numero, calendar.monthrange(anio, numero)[1])


def meses_entre(primero, ultimo):
    meses = [primero]
    while meses[-1] < ultimo:
        meses.append(mes_de(fin_de_mes(meses[-1]) + timedelta(days=1)))
    return meses


def repartir_por_mes(monto, inicio, fin):
    """{mes: parte} lineal por días, contando los dos extremos; suma exactamente `monto`."""
    total = (fin - inicio).days + 1
    partes, desde, asignado = {}, inicio, 0.0
    while monto and desde <= fin:
        hasta = min(fin_de_mes(mes_de(desde)), fin)
        parte = monto - asignado if hasta == fin else monto * ((hasta - desde).days + 1) / total
        partes[mes_de(desde)] = parte
        asignado += parte
        desde = hasta + timedelta(days=1)
    return partes


def fechas_plan(programada, primer_parte, entrega):
    """Rango del valor planificado. Sin programación va del primer parte a la entrega,
    o todo a la fecha de entrega."""
    if programada:
        return programada
    if not entrega:
        return None
    return (primer_parte, entrega) if primer_parte and primer_parte < entrega else (entrega, entrega)


def cargar(db, tarifas, hoy=None, corte=None):
    """Datos económicos de todas las OT.

    `tarifas(obra)` devuelve precio_hora_mo y precio_hora_cons.
    Con `corte` se toma solo lo cargado hasta esa fecha: compras, horas, avance, gastos fijos
    y cierres; se excluyen las OT creadas después y sin actividad.
    """
    hoy = corte or hoy or date.today()
    mes_corte = mes_de(corte) if corte else None
    piezas = ind.agrupar_por_ot(ind.cargar_piezas(db)[0])
    programacion = ind.cargar_programacion(db)

    presupuestos = {
        int(fila[0]): [float(v or 0) for v in fila[1:]]
        for fila in db.execute(
            "SELECT ot_id, mat_previsto, pintura_previsto, fletes_previsto, subcontratos_previsto,"
            " mo_previsto, consumibles_previsto, ingenieria_previsto, gastos_gen_previsto,"
            " impuestos_previsto, beneficio_previsto FROM economico_presupuesto"
        ).fetchall()
    }
    compras = {}
    for ot_id, mes, concepto, monto in db.execute(
        "SELECT ot_id, mes, concepto, SUM(monto) FROM economico_costos_reales_mensual"
        " GROUP BY ot_id, mes, concepto"
    ).fetchall():
        if concepto in CONCEPTOS and not (mes_corte and str(mes or "") > mes_corte):
            compras.setdefault(int(ot_id), []).append((str(mes or ""), CONCEPTOS[concepto], float(monto or 0)))
    horas = {}
    for ot_id, dia, hs, _ in ind.cargar_horas(db):
        if not (corte and dia and dia > corte):
            horas.setdefault(ot_id, []).append((dia, hs))

    ots, tarifas_obra = {}, {}
    for fila in db.execute(
        "SELECT id, cliente, obra, titulo, tipo_estructura, estado, fecha_entrega,"
        " COALESCE(es_mantenimiento,0), fecha_cierre_economico, fecha_creacion"
        " FROM ordenes_trabajo ORDER BY obra, id"
    ).fetchall():
        ot_id, cliente, obra, titulo, tipo, estado, entrega, mant, fce, creada = fila
        ot_id, obra = int(ot_id), str(obra or "").strip() or "Sin obra"
        grupo = piezas.get(ot_id, [])
        avance = ind.avance(grupo, corte)
        if corte:
            creada = ind.parse_fecha(creada)
            if creada and creada > corte and not (compras.get(ot_id) or horas.get(ot_id) or avance):
                continue
            if fce and (ind.parse_fecha(fce) or corte) > corte:
                fce = None
        if obra not in tarifas_obra:
            tarifas_obra[obra] = tarifas(obra)
        precio_mo = tarifas_obra[obra]["precio_hora_mo"]
        precio_cons = tarifas_obra[obra]["precio_hora_cons"]

        valores = presupuestos.get(ot_id, [0.0] * 10)
        previsto = dict(zip(("mat", "pintura", "fletes", "sub", "mo", "cons", "ing"), valores))
        gg, imp, ben = valores[7:10]
        cd_previsto = sum(previsto.values())

        real = dict.fromkeys(CLAVES, 0.0)
        meses = {}
        for mes, rubro, monto in compras.get(ot_id, []):
            real[rubro] += monto
            meses.setdefault(mes, {"compras": 0.0, "mo": 0.0})["compras"] += monto
        hh = 0.0
        for dia, hs in horas.get(ot_id, []):
            hh += hs
            if dia:
                meses.setdefault(mes_de(dia), {"compras": 0.0, "mo": 0.0})["mo"] += hs * (precio_mo + precio_cons)
        real["mo"], real["cons"] = hh * precio_mo, hh * precio_cons

        dias_con_horas = [dia for dia, _ in horas.get(ot_id, []) if dia]
        fechas = fechas_plan(
            programacion.get(ot_id), min(dias_con_horas, default=None), ind.parse_fecha(entrega)
        )
        fraccion = ind.avance_planificado(*fechas, hoy) / 100.0 if fechas else 0.0
        proyectado = proyectar(previsto, real, avance, bool(fce))
        plan = {r: previsto[r] * fraccion for r in CLAVES}
        for grupo_rubros in (real, proyectado, plan):
            grupo_rubros["cd"] = sum(grupo_rubros[r] for r in CLAVES)

        ots[ot_id] = {
            "ot_id": ot_id, "cliente": cliente or "", "obra": obra,
            "titulo": titulo or "", "tipo": tipo or "", "estado": estado or "",
            "mant": bool(mant), "fce": fce, "entrega": str(entrega or "")[:10],
            "piezas": grupo, "kg": ind.kg_totales(grupo), "avf": avance, "hh": hh,
            "p": {**previsto, "gg": gg, "imp": imp, "ben": ben, "cd": cd_previsto,
                  "pv": cd_previsto + gg + imp + ben},
            "r": real, "proy": proyectado, "plan": plan,
            "meses": meses, "fechas": fechas, "programada": ot_id in programacion,
            "estructura": 0.0, "estructura_hoy": 0.0,
        }

    gastos_fijos = {
        str(mes): float(monto or 0)
        for mes, monto in db.execute(
            "SELECT mes, SUM(monto) FROM economico_gastos_fijos GROUP BY mes"
        ).fetchall()
        if not (mes_corte and str(mes) > mes_corte)
    }
    estructura = asignar_estructura(ots.values(), sum(gastos_fijos.values()))
    return {"ots": ots, "gastos_fijos_mes": gastos_fijos, "estructura": estructura}


def cifras(total, ots):
    """Resultado del portfolio a partir de `resumen(ots)`: lo mismo en el dashboard y en el informe."""
    p, proy = total["p"], total["proy"]
    beneficio = p["pv"] - p["imp"] - proy["cd"]
    return {
        "venta_ejecutada": sum(o["p"]["pv"] * o["avf"] / 100.0 for o in ots),
        "beneficio_prev": p["pv"] - p["imp"] - p["cd"],
        "beneficio": beneficio,
        "resultado": beneficio - total["estructura"],
    }


def asignar_estructura(ots, gastos_fijos):
    """Reparte la estructura entre las OT productivas.

    Al cierre: gastos fijos cargados + costo de mantenimiento + gastos generales previstos
    para el trabajo que falta en las OT abiertas, según el costo proyectado.
    A hoy: gastos fijos + mantenimiento, según lo gastado.
    """
    ots = list(ots)
    productivas = [o for o in ots if not o["mant"]]
    mantenimiento = sum(o["r"]["cd"] for o in ots if o["mant"])
    pendiente = sum(o["p"]["gg"] * (1.0 - o["avf"] / 100.0) for o in productivas if not o["fce"])
    total = gastos_fijos + mantenimiento + pendiente
    base = sum(o["proy"]["cd"] for o in productivas)
    gastado = sum(o["r"]["cd"] for o in productivas)
    for o in productivas:
        o["estructura"] = total * o["proy"]["cd"] / base if base else 0.0
        o["estructura_hoy"] = (gastos_fijos + mantenimiento) * o["r"]["cd"] / gastado if gastado else 0.0
    return {
        "gastos_fijos": gastos_fijos, "mantenimiento": mantenimiento,
        "real": gastos_fijos + mantenimiento, "pendiente": pendiente, "total": total,
    }


def resumen(ots):
    """Totales de un grupo de OT (una obra, un tipo o todo el portfolio).

    Si el grupo mezcla OT productivas y de mantenimiento, suma solo las productivas:
    el mantenimiento ya está repartido como estructura.
    """
    ots = list(ots)
    ots = [o for o in ots if not o["mant"]] or ots
    res = {
        grupo: {clave: sum(o[grupo][clave] for o in ots) for clave in claves}
        for grupo, claves in (
            ("p", CLAVES + ("gg", "imp", "ben", "cd", "pv")),
            ("r", CLAVES + ("cd",)),
            ("proy", CLAVES + ("cd",)),
            ("plan", CLAVES + ("cd",)),
        )
    }
    for clave in ("kg", "hh", "estructura"):
        res[clave] = sum(o[clave] for o in ots)
    if res["kg"]:
        res["avf"] = sum(o["avf"] * o["kg"] for o in ots) / res["kg"]
    else:
        res["avf"] = sum(o["avf"] for o in ots) / len(ots) if ots else 0.0
    res["ave"] = res["r"]["cd"] / res["p"]["cd"] * 100.0 if res["p"]["cd"] else 0.0
    res["margen_obra"], res["margen_neto"] = margenes(
        res["p"]["pv"], res["p"]["imp"], res["proy"]["cd"], res["estructura"]
    )
    # Resultado con lo gastado a hoy: solo OT con gastos, para que las no empezadas
    # no aparezcan como ganancia.
    con_gasto = [o for o in ots if o["r"]["cd"] > 0]
    res["estructura_hoy"] = sum(o["estructura_hoy"] for o in con_gasto)
    res["pv_hoy"] = sum(o["p"]["pv"] for o in con_gasto)
    res["imp_hoy"] = sum(o["p"]["imp"] for o in con_gasto)
    res["margen_obra_hoy"], res["margen_neto_hoy"] = margenes(
        res["pv_hoy"], res["imp_hoy"], sum(o["r"]["cd"] for o in con_gasto), res["estructura_hoy"]
    )
    presupuestadas = [o for o in ots if o["p"]["cd"] > 0]
    previsto = sum(o["p"]["cd"] for o in presupuestadas)
    res["sobrecosto"] = (
        (sum(o["proy"]["cd"] for o in presupuestadas) - previsto) / previsto * 100.0 if previsto else 0.0
    )
    res["sin_ppto"] = [o["ot_id"] for o in ots if o["p"]["pv"] <= 0 and o["r"]["cd"] > 0]
    return res


def evm(ots):
    """Valor ganado a hoy. Los índices son None cuando no se pueden calcular.

    El SPI usa solo las OT con programación. El CPI usa solo mano de obra y
    consumibles, porque los materiales se compran por adelantado.
    """
    ots = list(ots)
    bac = sum(o["p"]["cd"] for o in ots)
    ev = sum(o["avf"] / 100.0 * o["p"]["cd"] for o in ots)
    programadas = [o for o in ots if o["programada"]]
    bac_prog = sum(o["p"]["cd"] for o in programadas)
    pv_prog = sum(o["plan"]["cd"] for o in programadas)
    ev_prog = sum(o["avf"] / 100.0 * o["p"]["cd"] for o in programadas)

    con_mo = [o for o in ots if o["p"]["mo"] + o["p"]["cons"] > 0]
    bac_mo = sum(o["p"]["mo"] + o["p"]["cons"] for o in con_mo)
    ev_mo = sum(o["avf"] / 100.0 * (o["p"]["mo"] + o["p"]["cons"]) for o in con_mo)
    ac_mo = sum(o["r"]["mo"] + o["r"]["cons"] for o in con_mo)
    eac = sum(o["proy"]["cd"] for o in ots)
    return {
        "bac": bac, "ev": ev, "pv": sum(o["plan"]["cd"] for o in ots),
        "ac": sum(o["r"]["cd"] for o in ots), "eac": eac, "vac": bac - eac,
        "avance": ev / bac * 100.0 if bac else 0.0,
        "sv": ev_prog - pv_prog,
        "spi": ev_prog / pv_prog if pv_prog else None,
        "cobertura_spi": bac_prog / bac * 100.0 if bac else 0.0,
        "bac_mo": bac_mo, "ev_mo": ev_mo, "ac_mo": ac_mo, "cv": ev_mo - ac_mo,
        "cpi": ev_mo / ac_mo if ac_mo else None,
        "tcpi": (bac_mo - ev_mo) / (bac_mo - ac_mo) if bac_mo > ac_mo else None,
        "compras_prev": sum(o["p"]["cd"] - o["p"]["mo"] - o["p"]["cons"] for o in ots),
        "compras_real": sum(o["r"]["cd"] - o["r"]["mo"] - o["r"]["cons"] for o in ots),
    }


def series_evm(ots, hoy=None):
    """Curva S acumulada por mes: {meses, pv, ev, ac, eac, hoy}.

    Después del mes actual solo siguen el PV y la proyección hasta el EAC.
    """
    hoy = hoy or date.today()
    mes_hoy = mes_de(hoy)
    ots = list(ots)
    pv_mes, ac_mes = {}, {}
    finales = [hoy]
    for o in ots:
        if o["fechas"]:
            for mes, monto in repartir_por_mes(o["p"]["cd"], *o["fechas"]).items():
                pv_mes[mes] = pv_mes.get(mes, 0.0) + monto
            if not o["fce"]:
                finales.append(o["fechas"][1])
        for mes, valores in o["meses"].items():
            if mes:
                clave = min(mes, mes_hoy)
                ac_mes[clave] = ac_mes.get(clave, 0.0) + valores["compras"] + valores["mo"]

    primero = min([mes_hoy, *pv_mes, *ac_mes])
    ultimo = max([mes_de(max(finales)), *pv_mes])
    if ultimo <= mes_hoy:
        ultimo = mes_de(fin_de_mes(mes_hoy) + timedelta(days=1))
    meses = meses_entre(primero, ultimo)
    indice_hoy = meses.index(mes_hoy)

    actual = evm(ots)
    pv, ev, ac, eac = [], [], [], []
    pv_acum = ac_acum = 0.0
    for i, mes in enumerate(meses):
        pv_acum += pv_mes.get(mes, 0.0)
        pv.append(round(actual["pv"] if i == indice_hoy else pv_acum))
        if i > indice_hoy:
            ev.append(None)
            ac.append(None)
            avance = (i - indice_hoy) / (len(meses) - 1 - indice_hoy)
            eac.append(round(actual["ac"] + (actual["eac"] - actual["ac"]) * avance))
            continue
        ac_acum += ac_mes.get(mes, 0.0)
        if i == indice_hoy:
            ev.append(round(actual["ev"]))
            ac.append(round(actual["ac"]))
            eac.append(round(actual["ac"]))
        else:
            corte = fin_de_mes(mes)
            ev.append(round(sum(
                ind.avance(o["piezas"], hasta=corte) / 100.0 * o["p"]["cd"] for o in ots if o["p"]["cd"]
            )))
            ac.append(round(ac_acum))
            eac.append(None)
    return {"meses": meses, "pv": pv, "ev": ev, "ac": ac, "eac": eac, "hoy": indice_hoy}


def venta_por_mes(ots, meses, hoy=None):
    """Venta ejecutada en cada mes: precio de venta por el avance físico logrado en ese mes.

    Es lo producido según avance, no lo cobrado. El mes actual toma todo lo aprobado.
    """
    if not meses:
        return []
    hoy = hoy or date.today()
    mes_hoy = mes_de(hoy)

    def acumulada(corte):
        return sum(o["p"]["pv"] * ind.avance(o["piezas"], hasta=corte) / 100.0 for o in ots)

    anterior = acumulada(date(int(meses[0][:4]), int(meses[0][5:7]), 1) - timedelta(days=1))
    valores = []
    for mes in meses:
        actual = acumulada(None if mes >= mes_hoy else fin_de_mes(mes))
        valores.append(actual - anterior)
        anterior = actual
    return valores


def flujo_mensual(datos):
    """{mes: compras, mo, ejecutado, estructura, total, previsto}, sin contar nada dos veces.

    Compras y mano de obra son de las OT productivas; mantenimiento va en estructura.
    """
    meses = {}

    def fila(mes):
        return meses.setdefault(mes, {"compras": 0.0, "mo": 0.0, "estructura": 0.0, "previsto": 0.0})

    for o in datos["ots"].values():
        for mes, valores in o["meses"].items():
            if not mes:
                continue
            if o["mant"]:
                fila(mes)["estructura"] += valores["compras"] + valores["mo"]
            else:
                fila(mes)["compras"] += valores["compras"]
                fila(mes)["mo"] += valores["mo"]
        if not o["mant"] and o["fechas"]:
            for mes, monto in repartir_por_mes(o["p"]["cd"], *o["fechas"]).items():
                fila(mes)["previsto"] += monto
    for mes, monto in datos["gastos_fijos_mes"].items():
        fila(mes)["estructura"] += monto
    for valores in meses.values():
        valores["ejecutado"] = valores["compras"] + valores["mo"]
        valores["total"] = valores["ejecutado"] + valores["estructura"]
    return dict(sorted(meses.items()))
