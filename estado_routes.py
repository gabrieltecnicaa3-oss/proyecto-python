from datetime import date, timedelta, datetime

from flask import Blueprint, request, jsonify, session

from db_utils import get_db
import indicadores as ind
from produccion_routes import calcular_avance_ot

estado_bp = Blueprint("estado", __name__)

PROCESOS_TALLER = (("ARMADO", "Armado"), ("SOLDADURA", "Soldadura"),
                   ("PINTURA", "Pintura"), ("DESPACHO", "Predespacho"))


def _es_usuario_obra():
    return str(session.get("user_role") or "").strip().lower() == "obra"


def _safe_float(value, default=0.0):
    try:
        return float(value)
    except Exception:
        return float(default)


def _reglas_tipo_estructura(tipo_estructura):
    tipo = str(tipo_estructura or "").strip().upper()
    reglas = {
        "TIPO I": {
            "desvio_ok_min": -5.0,
            "desvio_alerta_min": -10.0,
            "proy_ok_min": 98.0,
            "proy_alerta_min": 93.0,
            "descripcion": "Ritmo alto esperado. Control estricto del desvio.",
        },
        "TIPO II": {
            "desvio_ok_min": -8.0,
            "desvio_alerta_min": -14.0,
            "proy_ok_min": 96.0,
            "proy_alerta_min": 88.0,
            "descripcion": "Ritmo intermedio. Tolerancia moderada de desvio.",
        },
        "TIPO III": {
            "desvio_ok_min": -12.0,
            "desvio_alerta_min": -18.0,
            "proy_ok_min": 93.0,
            "proy_alerta_min": 82.0,
            "descripcion": "Ritmo variable por series. Mayor ventana de tolerancia.",
        },
    }
    base = reglas.get(tipo)
    if base is None:
        return {
            "tipo": "GENERAL",
            "desvio_ok_min": -8.0,
            "desvio_alerta_min": -14.0,
            "proy_ok_min": 96.0,
            "proy_alerta_min": 88.0,
            "descripcion": "Regla general sin filtro de tipo.",
        }
    return {"tipo": tipo, **base}


def _clasificar_tendencia(tipo_estructura, desvio_hoy, proj_fin):
    reglas = _reglas_tipo_estructura(tipo_estructura)
    desvio = _safe_float(desvio_hoy, 0.0)
    proy = _safe_float(proj_fin, 0.0)

    if desvio >= reglas["desvio_ok_min"] and proy >= reglas["proy_ok_min"]:
        return {
            "codigo": "OK",
            "label": "En objetivo",
            "color": "#166534",
            "bg": "#dcfce7",
            "border": "#86efac",
            "reglas": reglas,
        }
    if desvio >= reglas["desvio_alerta_min"] and proy >= reglas["proy_alerta_min"]:
        return {
            "codigo": "ALERTA",
            "label": "Desvio controlado",
            "color": "#9a3412",
            "bg": "#ffedd5",
            "border": "#fdba74",
            "reglas": reglas,
        }
    return {
        "codigo": "CRITICO",
        "label": "Accion requerida",
        "color": "#991b1b",
        "bg": "#fee2e2",
        "border": "#fecaca",
        "reglas": reglas,
    }


def _calcular_tendencia_programacion(
    db,
    ots,
    prog_rows,
    tipo_estructura="",
    avance_by_ot=None,
    kg_prev_by_ot=None,
    real_avance_by_ot=None,
):
    reglas = _reglas_tipo_estructura(tipo_estructura)
    avance_by_ot = avance_by_ot or {}
    kg_prev_by_ot = kg_prev_by_ot or {}

    if not ots or not prog_rows:
        return {
            "habilitado": False,
            "motivo": "Sin programacion cargada",
            "tipo_estructura": reglas["tipo"],
            "reglas": reglas,
        }

    avance_by_ot_calc = {}
    hs_prev_by_ot = {}
    for row in ots:
        ot_id = int(row[0] or 0)
        hs_prev_by_ot[ot_id] = max(0.0, _safe_float(row[3], 0.0))
        avance_by_ot_calc[ot_id] = max(0.0, min(100.0, _safe_float(avance_by_ot.get(ot_id, 0.0), 0.0)))

    prog_by_ot = {}
    for pr in prog_rows:
        try:
            ot_id = int(pr[0] or 0)
            fi = datetime.strptime(str(pr[1])[:10], "%Y-%m-%d").date()
            ff = datetime.strptime(str(pr[2])[:10], "%Y-%m-%d").date()
        except Exception:
            continue
        if ot_id not in avance_by_ot:
            continue
        if ff < fi:
            fi, ff = ff, fi
        curr = prog_by_ot.get(ot_id)
        if curr is None:
            prog_by_ot[ot_id] = (fi, ff)
        else:
            prog_by_ot[ot_id] = (min(curr[0], fi), max(curr[1], ff))

    if not prog_by_ot:
        return {
            "habilitado": False,
            "motivo": "Sin programacion valida",
            "tipo_estructura": reglas["tipo"],
            "reglas": reglas,
        }

    ot_ids_prog = list(prog_by_ot.keys())
    date_start = min(v[0] for v in prog_by_ot.values())
    date_end = max(v[1] for v in prog_by_ot.values())
    if date_end <= date_start:
        date_end = date_start + timedelta(days=1)

    # Prioridad de ponderacion: KG previstos (igual criterio de Produccion),
    # luego HS previstas, y finalmente ponderacion uniforme si no hay base.
    kg_weight_sum = sum(max(0.0, _safe_float(kg_prev_by_ot.get(oid, 0.0), 0.0)) for oid in ot_ids_prog)
    hs_weight_sum = sum(max(0.0, _safe_float(hs_prev_by_ot.get(oid, 0.0), 0.0)) for oid in ot_ids_prog)
    use_kg = kg_weight_sum > 0
    use_hs = (not use_kg) and hs_weight_sum > 0
    if use_kg:
        weight_sum = kg_weight_sum
    elif use_hs:
        weight_sum = hs_weight_sum
    else:
        weight_sum = float(max(len(ot_ids_prog), 1))

    def _w(oid):
        if use_kg:
            return max(0.0, _safe_float(kg_prev_by_ot.get(oid, 0.0), 0.0))
        if use_hs:
            return max(0.0, _safe_float(hs_prev_by_ot.get(oid, 0.0), 0.0))
        return 1.0

    def _plan_pct(day_ref):
        acc = 0.0
        for oid in ot_ids_prog:
            fi, ff = prog_by_ot[oid]
            den = max((ff - fi).days, 1)
            elapsed = max(0, min((day_ref - fi).days, den))
            acc += _w(oid) * (elapsed / den * 100.0)
        return round(acc / weight_sum, 1) if weight_sum > 0 else 0.0

    # real_now: ponderado por KG previsto.
    # Si ya tenemos avance real por OT precalculado en esta misma request,
    # lo reutilizamos para evitar recalcular calcular_avance_ot varias veces.
    all_ot_ids = list(avance_by_ot_calc.keys())

    real_avances = {}
    if real_avance_by_ot:
        for oid in all_ot_ids:
            real_avances[oid] = max(
                0.0,
                min(100.0, _safe_float(real_avance_by_ot.get(oid, avance_by_ot_calc.get(oid, 0.0)), 0.0)),
            )
    else:
        for oid in all_ot_ids:
            try:
                real_avances[oid] = max(0.0, min(100.0, float(calcular_avance_ot(db, oid))))
            except Exception:
                real_avances[oid] = avance_by_ot_calc.get(oid, 0.0)
    
    kg_all_sum = sum(max(0.0, _safe_float(kg_prev_by_ot.get(oid, 0.0), 0.0)) for oid in all_ot_ids)
    if kg_all_sum > 0:
        real_now = round(
            sum(real_avances.get(oid, 0.0) * max(0.0, _safe_float(kg_prev_by_ot.get(oid, 0.0), 0.0)) for oid in all_ot_ids) / kg_all_sum,
            1,
        )
    else:
        real_now = round(sum(real_avances.values()) / max(len(all_ot_ids), 1), 1) if all_ot_ids else 0.0

    today_d = date.today()
    today_clamped = min(max(today_d, date_start), date_end)
    plan_now = _plan_pct(today_clamped)
    desvio_now = round(real_now - plan_now, 1)

    elapsed_days = max((today_clamped - date_start).days, 1)
    rem_days = max((date_end - today_clamped).days, 0)
    vel_real = real_now / elapsed_days if elapsed_days > 0 else 0.0
    proj_end = round(min(180.0, real_now + vel_real * rem_days), 1)

    fecha_objetivo = "Sin tendencia"
    if vel_real > 0:
        dias_hasta_100 = int(round((100.0 - real_now) / vel_real)) if real_now < 100 else 0
        fecha_objetivo = (today_clamped + timedelta(days=max(dias_hasta_100, 0))).strftime("%d-%m-%Y")

    semaforo = _clasificar_tendencia(reglas["tipo"], desvio_now, proj_end)
    if plan_now <= 0 and real_now <= 0:
        semaforo.update(codigo="SIN INICIO", label="Aun no inicia segun programacion",
                        color="#475569", bg="#f1f5f9", border="#cbd5e1")

    return {
        "habilitado": True,
        "tipo_estructura": reglas["tipo"],
        "reglas": reglas,
        "inicio_label": date_start.strftime("%d-%m"),
        "hoy_label": today_clamped.strftime("%d-%m"),
        "fin_label": date_end.strftime("%d-%m"),
        "plan_inicio": 0.0,
        "plan_hoy": plan_now,
        "plan_fin": 100.0,
        "real_inicio": 0.0,
        "real_hoy": real_now,
        "proj_fin": proj_end,
        "desvio_hoy": desvio_now,
        "fecha_objetivo": fecha_objetivo,
        "ot_programadas": len(ot_ids_prog),
        "semaforo": semaforo,
    }


def _resumen_tipos_estructura(db, ots, prog_rows, avance_by_ot=None, piezas=None, kg_prev_by_ot=None,
                             kg_prod_by_ot=None, hs_cargadas_by_ot=None, registros=None):
    avance_by_ot = avance_by_ot or {}
    piezas = piezas or []
    kg_prev_by_ot = kg_prev_by_ot or {}
    kg_prod_by_ot = kg_prod_by_ot or {}
    hs_cargadas_by_ot = hs_cargadas_by_ot or {}
    registros = registros or []
    tipos = ["TIPO I", "TIPO II", "TIPO III"]
    salida = []
    for tipo in tipos:
        ots_tipo = [row for row in ots if str(row[6] or "").strip().upper() == tipo]
        ot_ids_tipo = {int(row[0]) for row in ots_tipo if row and row[0] is not None}
        prog_tipo = [pr for pr in prog_rows if int(pr[0] or 0) in ot_ids_tipo]
        avance_pesado = 0.0
        peso_total = 0.0
        for row in ots_tipo:
            ot_id = int(row[0] or 0)
            peso = _safe_float(kg_prev_by_ot.get(ot_id), 0.0)
            avance = max(0.0, min(100.0, _safe_float(avance_by_ot.get(ot_id, 0.0), 0.0)))
            avance_pesado += peso * avance
            peso_total += peso

        if peso_total <= 0:
            peso_total = float(max(len(ots_tipo), 1))
            avance_pesado = sum(max(0.0, min(100.0, _safe_float(avance_by_ot.get(int(row[0] or 0), 0.0), 0.0))) for row in ots_tipo)

        avance_acumulado = round(avance_pesado / peso_total, 1) if peso_total > 0 else 0.0
        tendencia = _calcular_tendencia_programacion(
            db,
            ots_tipo,
            prog_tipo,
            tipo,
            avance_by_ot,
            kg_prev_by_ot,
            avance_by_ot,
        )

        hs_previstas_by_ot = {int(r[0]): _safe_float(r[3], 0.0) for r in ots_tipo}
        hs_previstas = round(sum(hs_previstas_by_ot.values()), 1)
        hs_cargadas = round(sum(hs_cargadas_by_ot.get(oid, 0.0) for oid in ot_ids_tipo), 1)
        # Eficiencia acumulada: horas ganadas por avance / horas reales de las mismas OT.
        con_horas = {oid for oid, hs in hs_previstas_by_ot.items() if hs > 0}
        hs_segun_avance = round(sum(_safe_float(avance_by_ot.get(oid), 0.0) / 100.0 * hs_previstas_by_ot[oid] for oid in con_horas), 1)
        hs_reales = ind.horas(registros, ot_ids=con_horas)
        eficiencia = round(hs_segun_avance / hs_reales * 100.0, 1) if hs_reales > 0 else 0.0

        # Calcular KGs para este tipo
        kg_por_estacion_tipo, kg_despacho_tipo = _calcular_kg_por_estacion_y_despachados(
            [p for p in piezas if p.ot_id in ot_ids_tipo]
        )
        kg_previstos_tipo = sum(_safe_float(kg_prev_by_ot.get(oid, 0.0), 0.0) for oid in ot_ids_tipo)
        kg_producidos_tipo = sum(_safe_float(kg_prod_by_ot.get(oid, 0.0), 0.0) for oid in ot_ids_tipo)
        if kg_previstos_tipo > 0:
            kg_producidos_tipo = min(kg_previstos_tipo, kg_producidos_tipo)
        kg_despacho = kg_por_estacion_tipo.get("P/DESPACHO", 0.0)

        salida.append({
            "tipo": tipo,
            "descripcion": _reglas_tipo_estructura(tipo)["descripcion"],
            "ots_activas": len(ots_tipo),
            "hs_previstas": hs_previstas,
            "hs_cargadas": hs_cargadas,
            "eficiencia_hs": eficiencia,
            "avance_acumulado": avance_acumulado,
            "hs_segun_avance": hs_segun_avance,
            "tendencia": tendencia,
            "kg_total": round(_safe_float(kg_producidos_tipo, 0.0), 2),
            "kg_previstos": round(_safe_float(kg_previstos_tipo, 0.0), 2),
            "kg_despacho": kg_despacho,
        })
    return salida


def _calcular_kg_por_estacion_y_despachados(piezas):
    # Reglas pedidas:
    # - Si SOLDADURA esta aprobada, la pieza cuenta en PINTURA.
    # - Si DESPACHO esta aprobado, la pieza cuenta en P/DESPACHO y en KG despachados.
    kg_por_estacion = {"ARMADO Y SOLDADURA": 0.0, "PINTURA": 0.0, "P/DESPACHO": 0.0}
    for pieza in piezas:
        if "DESPACHO" in pieza.aprobados:
            estacion = "P/DESPACHO"
        elif "SOLDADURA" in pieza.aprobados:
            estacion = "PINTURA"
        else:
            estacion = "ARMADO Y SOLDADURA"
        kg_por_estacion[estacion] += pieza.kg

    kg_despachados = round(kg_por_estacion["P/DESPACHO"], 2)
    kg_por_estacion = {k: round(v, 2) for k, v in kg_por_estacion.items()}
    return kg_por_estacion, kg_despachados


def _kg_por_proceso(piezas_periodo, piezas_abiertas, desde, hasta):
    """Kg aprobados en cada proceso en el período y kg de OT abiertas que esperan ese proceso.

    Una pieza pasa por varios procesos: estos kg no se suman como producción.
    """
    filas = [
        {
            "proceso": nombre,
            "kg": ind.kg_fabricados(piezas_periodo, desde, hasta, proceso),
            "pendiente": sum(p.kg for p in piezas_abiertas if p.proceso_pendiente == proceso),
        }
        for proceso, nombre in PROCESOS_TALLER
    ]
    actividad = sum(f["kg"] for f in filas)
    for fila in filas:
        fila["pct"] = fila["kg"] / actividad * 100.0 if actividad else 0.0
    return filas


def _ots_criticas(ots, piezas_por_ot, programacion, hoy):
    """OT con más de 5 puntos de atraso o con la entrega vencida (criterio del Tablero Ejecutivo)."""
    criticas = []
    for row in ots:
        ot_id = int(row[0])
        piezas = piezas_por_ot.get(ot_id, [])
        real = ind.avance(piezas)
        plan = ind.avance_planificado(*programacion[ot_id], hoy) if ot_id in programacion else None
        entrega = ind.parse_fecha(row[7])
        vencida = bool(entrega and entrega < hoy and real < 99.9)
        atrasada = plan is not None and real + 5.0 < plan
        if not (vencida or atrasada):
            continue
        criticas.append({
            "ot": ot_id,
            "obra": row[2] or "Sin obra",
            "tipo": row[6] or "",
            "real": real if piezas else None,
            "plan": plan,
            "desvio": real - plan if plan is not None else None,
            "estado": "Entrega vencida" if vencida else "Atrasada",
            "dias_vencida": (hoy - entrega).days if vencida else None,
            "url": f"/modulo/produccion?ot_id={ot_id}",
        })
    # Sin cronograma, el atraso se mide contra el 100% que debía estar a la fecha de entrega.
    criticas.sort(key=lambda c: c["desvio"] if c["desvio"] is not None else (c["real"] or 0.0) - 100.0)
    return criticas


@estado_bp.route("/api/dashboard-estado")
def api_dashboard_estado():
    hoy = date.today()
    tipo_obra = (request.args.get("tipo_obra") or "").strip().upper()
    obra = (request.args.get("obra") or "").strip()
    periodo = ind.periodo_comparable(
        request.args.get("periodo", "mes"),
        hoy,
        ind.parse_fecha(request.args.get("fecha_inicio")),
        ind.parse_fecha(request.args.get("fecha_fin")),
    )
    desde, hasta = periodo["desde"], periodo["hasta"]
    db = get_db()

    tipo_sql, tipo_params = "", []
    if tipo_obra:
        tipo_sql = " AND UPPER(TRIM(COALESCE(ot.tipo_estructura, ''))) = ?"
        tipo_params = [tipo_obra]
    obra_sql, obra_params = "", []
    if obra:
        obra_sql = " AND LOWER(TRIM(ot.obra)) = LOWER(?)"
        obra_params = [obra]
    filtro_sql = tipo_sql + obra_sql
    filtro_params = tuple(tipo_params + obra_params)

    abierta_sql = (
        "ot.fecha_cierre IS NULL AND (ot.estado IS NULL OR ot.estado != 'Finalizada')"
        " AND (ot.es_mantenimiento IS NULL OR ot.es_mantenimiento = 0)"
    )
    ots = db.execute(
        "SELECT ot.id, '' AS nombre, TRIM(COALESCE(ot.obra, '')), COALESCE(ot.hs_previstas, 0),"
        " 0 AS hs_cargadas, 0 AS estado_avance, UPPER(TRIM(COALESCE(ot.tipo_estructura, ''))),"
        " ot.fecha_entrega"
        f" FROM ordenes_trabajo ot WHERE {abierta_sql}{filtro_sql} ORDER BY ot.id DESC",
        filtro_params,
    ).fetchall()
    obras_disponibles = [
        str(r[0]) for r in db.execute(
            "SELECT DISTINCT TRIM(COALESCE(ot.obra, '')) AS obra FROM ordenes_trabajo ot"
            f" WHERE {abierta_sql} AND TRIM(COALESCE(ot.obra, '')) <> ''{tipo_sql} ORDER BY obra",
            tuple(tipo_params),
        ).fetchall()
    ]
    # KG y HH del período incluyen las OT cerradas, para que el historial no cambie al cerrarlas.
    productivas = {
        int(r[0]) for r in db.execute(
            "SELECT ot.id FROM ordenes_trabajo ot WHERE COALESCE(ot.es_mantenimiento, 0) = 0" + filtro_sql,
            filtro_params,
        ).fetchall()
    }

    registros = ind.cargar_horas(db)
    todas = ind.cargar_piezas(db)[0]
    piezas_periodo = [p for p in todas if p.ot_id in productivas]

    def _kpis(d1, d2):
        kg = ind.kg_fabricados(piezas_periodo, d1, d2)
        hh = ind.horas(registros, d1, d2, productivas)
        return {"kg": kg, "hh": hh, "kg_hh": kg / hh if hh > 0 else None}

    actual = _kpis(desde, hasta)
    anterior = _kpis(periodo["anterior_desde"], periodo["anterior_hasta"])
    variaciones = {
        clave: ind.variacion(actual[clave], anterior[clave], periodo["en_curso"])
        for clave in ("kg", "hh", "kg_hh")
    }

    ids_abiertas = {int(row[0]) for row in ots}
    piezas_abiertas = [p for p in todas if p.ot_id in ids_abiertas]
    avance_global = {"valor": None, "delta": None}
    if piezas_abiertas:
        avance_global["valor"] = ind.avance(piezas_abiertas)
        avance_global["delta"] = (
            ind.avance(piezas_abiertas, hasta) - ind.avance(piezas_abiertas, desde - timedelta(days=1))
        )

    por_ot = ind.agrupar_por_ot(piezas_abiertas)
    avance_por_ot, kg_prev_by_ot, kg_prod_by_ot, hs_by_ot = {}, {}, {}, {}
    for ot_id in ids_abiertas:
        piezas_ot = por_ot.get(ot_id, [])
        avance_ot = ind.avance(piezas_ot)
        kg_ot = ind.kg_totales(piezas_ot)
        avance_por_ot[ot_id] = int(max(0, min(100, int(round(avance_ot)))))
        kg_prev_by_ot[ot_id] = round(kg_ot, 2)
        kg_prod_by_ot[ot_id] = round(kg_ot * avance_ot / 100.0, 2)
        hs_by_ot[ot_id] = round(ind.horas(registros, desde, hasta, {ot_id}), 1)

    prog_rows = []
    if ids_abiertas:
        marcas = ",".join(["?"] * len(ids_abiertas))
        prog_rows = db.execute(
            f"SELECT ot_id, fecha_inicio, fecha_fin FROM programacion WHERE ot_id IN ({marcas})"
            " ORDER BY ot_id, fecha_inicio",
            tuple(ids_abiertas),
        ).fetchall()
    resumen_tipos = _resumen_tipos_estructura(
        db, ots, prog_rows, avance_por_ot, [p for p in piezas_abiertas if p.aprobados],
        kg_prev_by_ot, kg_prod_by_ot, hs_by_ot, registros,
    )

    return jsonify({
        "periodo": {k: v.isoformat() if isinstance(v, date) else v for k, v in periodo.items()},
        "obras_disponibles": obras_disponibles,
        "kpis": {"actual": actual, "anterior": anterior, "variacion": variaciones},
        "avance": avance_global,
        "resumen_tipos": resumen_tipos,
        "procesos": _kg_por_proceso(piezas_periodo, piezas_abiertas, desde, hasta),
        "criticas": _ots_criticas(ots, por_ot, ind.cargar_programacion(db), hoy),
    })


_PAGINA = """<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Estado de Producción</title>
<script src="https://cdn.jsdelivr.net/npm/html2canvas@1.4.1/dist/html2canvas.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/jspdf@2.5.1/dist/jspdf.umd.min.js"></script>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body { font-family: 'Segoe UI', Arial, sans-serif; background: #fff7ed; color: #1f2937; padding: 16px; }
.container { max-width: 1200px; margin: 0 auto; }
.card { background: #fff; border: 1px solid #fed7aa; border-radius: 12px; padding: 16px 18px; margin-bottom: 14px; }
h3 { color: #7c2d12; font-size: 1.02em; margin-bottom: 12px; }
h3 small { color: #9ca3af; font-weight: normal; font-size: 0.8em; margin-left: 6px; }
.top-bar { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; }
.top-title { display: flex; align-items: center; gap: 12px; }
.top-title img { width: 58px; height: 34px; object-fit: contain; }
.top-title h2 { color: #7c2d12; font-size: 1.35em; }
.btn { display: inline-block; background: #f97316; color: #fff; padding: 8px 16px; border-radius: 8px; text-decoration: none; font-weight: bold; font-size: 0.88em; border: none; cursor: pointer; }
.btn-pdf { background: #7c2d12; }
.filtros { display: flex; flex-wrap: wrap; gap: 10px 18px; align-items: center; }
.filtros label { color: #9a3412; font-weight: bold; font-size: 0.88em; display: flex; align-items: center; gap: 6px; }
.filtros select, .filtros input { padding: 7px 9px; border: 1px solid #fdba74; border-radius: 8px; background: #fff; color: #7c2d12; }
#rango-custom { display: none; gap: 8px; align-items: center; }
.kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 14px; }
.kpi { background: #fff; border: 1px solid #fed7aa; border-top: 4px solid #f97316; border-radius: 12px; padding: 14px 16px; }
.kpi.acumulado { border-top-color: #475569; border-color: #cbd5e1; }
.kpi-titulo { font-size: 0.74em; font-weight: 800; color: #6b7280; text-transform: uppercase; letter-spacing: .04em; }
.kpi-valor { font-size: 2.2em; font-weight: 800; color: #111827; margin: 4px 0; }
.kpi-valor span { font-size: 0.42em; color: #6b7280; margin-left: 4px; }
.kpi-ref, .nota { font-size: 0.76em; color: #6b7280; }
.kpi-var { margin-top: 8px; font-size: 0.8em; color: #6b7280; }
.var { font-weight: 800; color: #374151; }
.var.baja { color: #b91c1c; }
.var.nodata { font-weight: normal; color: #9ca3af; }
.tipos { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.tipo { border: 1px solid #e5e7eb; border-radius: 10px; padding: 12px; }
.tipo.alerta { border-color: #fdba74; background: #fffbf5; }
.tipo.critico { border-color: #fca5a5; background: #fef2f2; }
.tipo-head { display: flex; justify-content: space-between; align-items: center; }
.tipo-head strong { font-size: 0.95em; }
.badge { font-size: 0.68em; font-weight: 800; padding: 3px 8px; border-radius: 999px; text-transform: uppercase; background: #f3f4f6; color: #4b5563; }
.badge.ok { background: #dcfce7; color: #166534; }
.badge.alerta { background: #ffedd5; color: #9a3412; }
.badge.critico { background: #fee2e2; color: #991b1b; }
.tipo-avance { font-size: 1.8em; font-weight: 800; margin: 6px 0 4px; }
.tipo-avance span { font-size: 0.42em; color: #6b7280; margin-left: 6px; font-weight: normal; }
.barra { position: relative; height: 10px; background: #f3f4f6; border-radius: 6px; margin-bottom: 8px; }
.barra > i { display: block; height: 100%; border-radius: 6px; background: #f97316; }
.barra > b { position: absolute; top: -3px; width: 3px; height: 16px; background: #111827; border-radius: 2px; }
.detalle-btn { background: none; border: none; color: #9a3412; font-size: 0.76em; font-weight: bold; cursor: pointer; margin-top: 6px; }
.detalle { display: none; margin-top: 8px; font-size: 0.76em; color: #4b5563; }
.detalle.abierto { display: block; }
.detalle div { display: flex; justify-content: space-between; padding: 2px 0; border-bottom: 1px dashed #e5e7eb; }
.doble { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
table { width: 100%; border-collapse: collapse; font-size: 0.88em; }
th { text-align: left; color: #6b7280; font-size: 0.78em; text-transform: uppercase; padding: 6px 8px; border-bottom: 2px solid #fed7aa; }
td { padding: 8px; border-bottom: 1px solid #f3f4f6; }
td.num, th.num { text-align: right; white-space: nowrap; }
.tabla { overflow-x: auto; }
.proceso { display: grid; grid-template-columns: 90px 1fr 120px; gap: 10px; align-items: center; margin-bottom: 12px; font-size: 0.86em; }
.proceso .barra { margin: 0; height: 14px; }
.proceso .valor { text-align: right; font-weight: 700; }
.proceso .pend { grid-column: 2 / 4; margin-top: -10px; font-size: 0.82em; color: #9ca3af; }
.vacio { text-align: center; padding: 18px; color: #6b7280; font-style: italic; }
a.ot { color: #9a3412; font-weight: bold; white-space: nowrap; }
.pdf-export .top-actions { display: none !important; }
@media (max-width: 900px) {
    .kpis { grid-template-columns: 1fr 1fr; }
    .tipos, .doble { grid-template-columns: 1fr; }
    .doble { gap: 0; }
}
@media (max-width: 520px) { .kpis { grid-template-columns: 1fr; } body { padding: 10px; } }
</style>
</head>
<body>
<div class="container">

  <div class="card top-bar">
    <div class="top-title"><img src="/logo-a3" alt="Logo empresa"><h2>Estado de Producción</h2></div>
    <div class="top-actions">__BTN_PDF_HTML__ <a href="/" class="btn">⬅️ Volver</a></div>
  </div>

  <div class="card filtros">
    <label>Período
      <select id="f-periodo">
        <option value="mes">Mes actual</option>
        <option value="mes_anterior">Mes anterior</option>
        <option value="semana">Semana actual</option>
        <option value="semana_anterior">Semana anterior</option>
        <option value="custom">Rango personalizado</option>
      </select>
    </label>
    <span id="rango-custom">
      <input type="date" id="f-desde"> <input type="date" id="f-hasta">
      <button type="button" class="btn" id="f-aplicar">Aplicar</button>
    </span>
    <label>Tipo
      <select id="f-tipo">
        <option value="">Todos</option>
        <option value="TIPO I">TIPO I</option>
        <option value="TIPO II">TIPO II</option>
        <option value="TIPO III">TIPO III</option>
      </select>
    </label>
    <label>Obra <select id="f-obra"><option value="">Todas</option></select></label>
    <span class="nota" id="estado-carga"></span>
  </div>

  <div class="kpis" id="kpis"></div>

  <div class="card">
    <h3>Avance por tipo de estructura <small>a hoy · la marca negra es lo programado</small></h3>
    <div class="tipos" id="tipos"></div>
  </div>

  <div class="doble">
    <div class="card">
      <h3>Productividad: comparación de períodos</h3>
      <div class="tabla" id="comparacion"></div>
      <p class="nota" id="comparacion-nota" style="margin-top:8px;"></p>
    </div>
    <div class="card">
      <h3>KG procesados por proceso <small id="procesos-ref"></small></h3>
      <div id="procesos"></div>
      <p class="nota">Cada pieza pasa por varios procesos: estos kg no se suman como producción.</p>
    </div>
  </div>

  <div class="card">
    <h3>OT que requieren atención <small>más de 5 pts de atraso o entrega vencida · a hoy</small></h3>
    <div class="tabla" id="criticas"></div>
  </div>

</div>

<script>
const NOMBRES = {mes: 'Mes actual', mes_anterior: 'Mes anterior', semana: 'Semana actual',
                 semana_anterior: 'Semana anterior', custom: 'Rango'};
const $ = id => document.getElementById(id);
let pedido = 0;

const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
const fmt = (v, dec) => v === null || v === undefined ? '—'
    : Number(v).toLocaleString('es-AR', {minimumFractionDigits: dec, maximumFractionDigits: dec});
const signo = (v, dec) => (v > 0 ? '+' : '') + fmt(v, dec);
const fecha = iso => iso.slice(8, 10) + '/' + iso.slice(5, 7);
const rango = (d, h) => d === h ? fecha(d) : fecha(d) + '–' + fecha(h);

function chip(v, neutro) {
    if (v === null) return '<span class="var nodata">Sin datos comparables</span>';
    const clase = !neutro && v < 0 ? 'var baja' : 'var';
    const flecha = v > 0 ? '▲' : (v < 0 ? '▼' : '=');
    return '<span class="' + clase + '">' + flecha + ' ' + signo(v, 1) + '%</span>';
}

function renderKpis(data) {
    const p = data.periodo, k = data.kpis, a = data.avance;
    const ref = NOMBRES[p.clave] + ' · ' + rango(p.desde, p.hasta) + (p.en_curso ? ' (en curso)' : '');
    const vs = ' vs ' + rango(p.anterior_desde, p.anterior_hasta);
    const sinHoras = p.en_curso && k.actual.hh === 0;
    const tarjeta = (titulo, valor, unidad, referencia, pie, clase) =>
        '<div class="kpi ' + (clase || '') + '"><div class="kpi-titulo">' + titulo + '</div>' +
        '<div class="kpi-valor">' + valor + '<span>' + unidad + '</span></div>' +
        '<div class="kpi-ref">' + referencia + '</div><div class="kpi-var">' + pie + '</div></div>';
    $('kpis').innerHTML =
        tarjeta('KG producidos', fmt(k.actual.kg, 0), 'kg armados', ref, chip(k.variacion.kg) + vs) +
        tarjeta('HH consumidas', fmt(k.actual.hh, 1), 'HH', ref,
                sinHoras ? 'Partes todavía sin cargar' : chip(k.variacion.hh, true) + vs) +
        tarjeta('Productividad', fmt(k.actual.kg_hh, 2), 'kg/HH', ref,
                sinHoras ? 'Falta cargar las HH' : chip(k.variacion.kg_hh) + vs) +
        tarjeta('Avance físico global', fmt(a.valor, 1), '%', 'Acumulado a hoy · OT abiertas',
                a.delta === null ? '' : '<span class="var">' + signo(a.delta, 1) + ' pts</span> en el período', 'acumulado');
}

function renderTipos(tipos) {
    const desvio = t => t.tendencia.habilitado ? t.tendencia.desvio_hoy : Infinity;
    const ordenados = [...tipos].sort((a, b) => desvio(a) - desvio(b));
    $('tipos').innerHTML = ordenados.map(t => {
        const tend = t.tendencia, sem = tend.semaforo || {}, reglas = sem.reglas || tend.reglas || {};
        const codigo = sem.codigo || '';
        const clase = {OK: 'ok', ALERTA: 'alerta', CRITICO: 'critico'}[codigo] || '';
        const etiqueta = {OK: 'En objetivo', ALERTA: 'Alerta', CRITICO: 'Crítico', 'SIN INICIO': 'Sin inicio'}[codigo]
            || (t.ots_activas ? 'Sin programación' : 'Sin OT activas');
        const marca = tend.habilitado ? '<b style="left:calc(' + Math.min(100, tend.plan_hoy) + '% - 1px)"></b>' : '';
        const lineaDesvio = tend.habilitado
            ? 'Desvío <strong>' + signo(tend.desvio_hoy, 1) + ' pts</strong> · programado ' + fmt(tend.plan_hoy, 1) + '%' +
              (tend.ot_programadas < t.ots_activas ? ' (' + tend.ot_programadas + ' de ' + t.ots_activas + ' OT)' : '')
            : 'Sin programación para comparar';
        const fila = (nombre, valor) => '<div><span>' + nombre + '</span><span>' + valor + '</span></div>';
        return '<div class="tipo ' + (clase === 'ok' ? '' : clase) + '">' +
            '<div class="tipo-head"><strong title="' + esc(t.descripcion) + '">' + esc(t.tipo) + '</strong>' +
            '<span class="badge ' + clase + '">' + etiqueta + '</span></div>' +
            '<div class="tipo-avance">' + (t.ots_activas ? fmt(t.avance_acumulado, 1) + '%' : '—') +
            '<span>' + t.ots_activas + ' OT · ' + fmt(t.kg_previstos, 0) + ' kg</span></div>' +
            '<div class="barra"><i style="width:' + Math.min(100, t.avance_acumulado) + '%"></i>' + marca + '</div>' +
            '<div class="nota">' + lineaDesvio + '</div>' +
            '<button type="button" class="detalle-btn" onclick="this.nextElementSibling.classList.toggle(\\'abierto\\')">Ver detalle</button>' +
            '<div class="detalle">' +
            fila('Eficiencia HS (acumulada)', fmt(t.eficiencia_hs, 1) + '%') +
            fila('HS previstas', fmt(t.hs_previstas, 1)) +
            fila('HS consumidas en el período', fmt(t.hs_cargadas, 1)) +
            fila('HS según avance', fmt(t.hs_segun_avance, 1)) +
            fila('Proyección al fin del plan', tend.habilitado ? fmt(tend.proj_fin, 1) + '%' : '—') +
            fila('KG avanzados (ponderados)', fmt(t.kg_total, 0)) +
            fila('KG en predespacho', fmt(t.kg_despacho, 0)) +
            (reglas.desvio_ok_min !== undefined
                ? '<p style="margin-top:6px">En objetivo: desvío ≥ ' + reglas.desvio_ok_min + ' pts y proyección ≥ ' + reglas.proy_ok_min +
                  '%. Alerta: desvío ≥ ' + reglas.desvio_alerta_min + ' pts y proyección ≥ ' + reglas.proy_alerta_min + '%.</p>'
                : '') +
            '</div></div>';
    }).join('');
}

function renderComparacion(data) {
    const p = data.periodo, k = data.kpis;
    const fila = (nombre, clave, dec, neutro) =>
        '<tr><td><strong>' + nombre + '</strong></td><td class="num">' + fmt(k.actual[clave], dec) + '</td>' +
        '<td class="num">' + fmt(k.anterior[clave], dec) + '</td><td class="num">' + chip(k.variacion[clave], neutro) + '</td></tr>';
    $('comparacion').innerHTML =
        '<table><thead><tr><th></th><th class="num">' + rango(p.desde, p.hasta) + '</th>' +
        '<th class="num">' + rango(p.anterior_desde, p.anterior_hasta) + '</th><th class="num">Variación</th></tr></thead><tbody>' +
        fila('KG producidos', 'kg', 0) + fila('HH consumidas', 'hh', 1, true) + fila('KG/HH', 'kg_hh', 2) +
        '</tbody></table>';
    $('comparacion-nota').textContent = p.en_curso
        ? 'Período en curso: se compara contra los mismos días del período anterior.'
        : 'Períodos completos.';
}

function renderProcesos(data) {
    const maximo = Math.max(1, ...data.procesos.map(f => f.kg));
    $('procesos-ref').textContent = rango(data.periodo.desde, data.periodo.hasta);
    $('procesos').innerHTML = data.procesos.map(f =>
        '<div class="proceso"><span>' + f.proceso + '</span>' +
        '<div class="barra"><i style="width:' + (f.kg / maximo * 100) + '%"></i></div>' +
        '<span class="valor">' + fmt(f.kg, 0) + ' kg <span class="nota">' + fmt(f.pct, 0) + '%</span></span>' +
        '<span class="pend">Esperan este proceso hoy: ' + fmt(f.pendiente, 0) + ' kg</span></div>'
    ).join('');
}

function renderCriticas(filas) {
    if (!filas.length) {
        $('criticas').innerHTML = '<div class="vacio">Ninguna OT con desvíos relevantes.</div>';
        return;
    }
    $('criticas').innerHTML =
        '<table><thead><tr><th>OT</th><th>Obra</th><th>Tipo</th><th class="num">Avance real</th>' +
        '<th class="num">Programado</th><th class="num">Desvío</th><th>Estado</th></tr></thead><tbody>' +
        filas.map(c =>
            '<tr><td><a class="ot" href="' + esc(c.url) + '">OT ' + c.ot + ' →</a></td><td>' + esc(c.obra) + '</td>' +
            '<td>' + esc(c.tipo || '—') + '</td>' +
            '<td class="num">' + (c.real === null ? 'sin piezas' : fmt(c.real, 1) + '%') + '</td>' +
            '<td class="num">' + (c.plan === null ? 'sin cronograma' : fmt(c.plan, 1) + '%') + '</td>' +
            '<td class="num">' + (c.desvio === null ? '—' : signo(c.desvio, 1) + ' pts') + '</td>' +
            '<td><span class="badge ' + (c.dias_vencida === null ? 'alerta' : 'critico') + '">' + c.estado +
            (c.dias_vencida === null ? '' : ' (' + c.dias_vencida + ' d)') + '</span></td></tr>'
        ).join('') + '</tbody></table>';
}

function actualizarObras(obras) {
    const sel = $('f-obra'), actual = sel.value;
    const lista = actual && !obras.includes(actual) ? [...obras, actual] : obras;
    sel.innerHTML = '<option value="">Todas</option>' +
        lista.map(o => '<option value="' + esc(o) + '">' + esc(o) + '</option>').join('');
    sel.value = actual;
}

async function cargar() {
    const params = new URLSearchParams({periodo: $('f-periodo').value, tipo_obra: $('f-tipo').value, obra: $('f-obra').value});
    if ($('f-periodo').value === 'custom') {
        if (!$('f-desde').value || !$('f-hasta').value) return;
        params.set('fecha_inicio', $('f-desde').value);
        params.set('fecha_fin', $('f-hasta').value);
    }
    const numero = ++pedido;
    $('estado-carga').textContent = 'Cargando…';
    try {
        const res = await fetch('/api/dashboard-estado?' + params.toString());
        if (!res.ok) throw new Error(res.status);
        const data = await res.json();
        if (numero !== pedido) return;
        actualizarObras(data.obras_disponibles);
        renderKpis(data);
        renderTipos(data.resumen_tipos);
        renderComparacion(data);
        renderProcesos(data);
        renderCriticas(data.criticas);
        $('estado-carga').textContent = '';
    } catch (err) {
        console.error(err);
        if (numero === pedido) $('estado-carga').textContent = 'No se pudieron cargar los datos.';
    }
}

async function exportarVistaPDF() {
    const btn = $('btn-pdf');
    const objetivo = document.querySelector('.container');
    const textoOriginal = btn.textContent;
    btn.textContent = '⏳ Generando...';
    objetivo.classList.add('pdf-export');
    try {
        const canvas = await html2canvas(objetivo, {scale: 2, useCORS: true, backgroundColor: '#fff7ed'});
        const pdf = new window.jspdf.jsPDF({
            orientation: canvas.width > canvas.height ? 'landscape' : 'portrait', unit: 'mm', format: 'a4'
        });
        const margen = 8;
        const maxW = pdf.internal.pageSize.getWidth() - margen * 2;
        const maxH = pdf.internal.pageSize.getHeight() - margen * 2;
        const escala = Math.min(maxW / canvas.width, maxH / canvas.height);
        const ancho = canvas.width * escala, alto = canvas.height * escala;
        pdf.addImage(canvas.toDataURL('image/png', 1.0), 'PNG', margen + (maxW - ancho) / 2, margen, ancho, alto, undefined, 'FAST');
        const hoy = new Date();
        pdf.save('estado_produccion_' + $('f-periodo').value + '_' + hoy.getFullYear() +
                 String(hoy.getMonth() + 1).padStart(2, '0') + String(hoy.getDate()).padStart(2, '0') + '.pdf');
    } catch (err) {
        alert('No se pudo generar el PDF de pantalla.');
        console.error(err);
    } finally {
        objetivo.classList.remove('pdf-export');
        btn.textContent = textoOriginal;
    }
}

$('f-periodo').addEventListener('change', () => {
    $('rango-custom').style.display = $('f-periodo').value === 'custom' ? 'inline-flex' : 'none';
    cargar();
});
$('f-tipo').addEventListener('change', cargar);
$('f-obra').addEventListener('change', cargar);
$('f-aplicar').addEventListener('click', cargar);
cargar();
</script>
</body>
</html>
"""


@estado_bp.route("/modulo/estado")
def estado_produccion():
    btn_pdf = "" if _es_usuario_obra() else (
        '<a id="btn-pdf" href="#" onclick="exportarVistaPDF(); return false;" class="btn btn-pdf">📄 Generar reporte PDF</a>'
    )
    return _PAGINA.replace("__BTN_PDF_HTML__", btn_pdf)
