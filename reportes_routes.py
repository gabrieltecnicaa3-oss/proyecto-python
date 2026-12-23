from flask import Blueprint, request, Response, redirect, url_for
from db_utils import get_db
from datetime import date, timedelta, datetime
import indicadores as ind

reportes_bp = Blueprint("reportes", __name__)

# ── Constantes de proceso ─────────────────────────────────────────────────────
STAGES  = ["ARMADO", "SOLDADURA", "PINTURA", "DESPACHO"]
ST_LBL  = {"ARMADO": "Armado", "SOLDADURA": "Soldadura", "PINTURA": "Pintura", "DESPACHO": "Despacho"}

_OK     = ("OK", "APROBADO", "OBS", "OBSERVACION", "OBSERVACIÓN", "OM", "OP MEJORA", "OPORTUNIDAD DE MEJORA")
_OK_PH  = "(" + ",".join("?" * len(_OK)) + ")"
_MESES  = ("Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto",
           "Septiembre", "Octubre", "Noviembre", "Diciembre")

# Primero lo que requiere atención; las completadas al final.
_ORDEN_ESTADO = {"Entrega vencida": 0, "Atrasada": 1, "En proceso": 2, "Sin iniciar": 3,
                 "Por despachar": 4, "Completada": 5}
_CLASE_ESTADO = {"Entrega vencida": "critico", "Atrasada": "alerta", "Completada": "ok"}
_FABRICADA = ("Por despachar", "Completada")


# ── Helpers pequeños ──────────────────────────────────────────────────────────
def _week_range(y: int, w: int):
    d = date.fromisocalendar(y, w, 1)
    return d, d + timedelta(days=6)


def _pct(n, t):
    return round(n / t * 100) if t else 0


def _e(s):
    if s is None:
        return "–"
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _n(valor, dec=0):
    if valor is None:
        return "—"
    return f"{valor:,.{dec}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _signo(valor, dec=1):
    return ("+" if valor > 0 else "") + _n(valor, dec)


def _rango(desde, hasta):
    if desde == hasta:
        return desde.strftime("%d/%m")
    return f"{desde.strftime('%d/%m')}–{hasta.strftime('%d/%m')}"


def _periodo_reporte(periodo_tipo, fin, hoy):
    """Período del informe y el anterior equivalente, igual que en Estado de Producción."""
    base = "mes" if periodo_tipo == "MENSUAL" else "semana"
    if fin >= hoy:
        return ind.periodo_comparable(base, hoy)
    return ind.periodo_comparable(base + "_anterior", fin + timedelta(days=1))


# ── Recolección de datos ──────────────────────────────────────────────────────
def _collect(db, obra, week, week_start, week_end, periodo_tipo="SEMANAL"):

    # OTs de una obra puntual o de todas las obras
    if obra:
      ots = db.execute(
        "SELECT id, titulo, tipo_estructura, fecha_entrega, cliente, hs_previstas, obra "
        "FROM ordenes_trabajo WHERE obra=? AND estado != 'INACTIVO' "
        "AND fecha_cierre IS NULL AND (es_mantenimiento IS NULL OR es_mantenimiento = 0) "
        "ORDER BY fecha_entrega ASC, id ASC",
        (obra,)
      ).fetchall()
    else:
      ots = db.execute(
        "SELECT id, titulo, tipo_estructura, fecha_entrega, cliente, hs_previstas, obra "
        "FROM ordenes_trabajo "
        "WHERE TRIM(COALESCE(obra,'')) != '' AND estado != 'INACTIVO' "
        "AND fecha_cierre IS NULL AND (es_mantenimiento IS NULL OR es_mantenimiento = 0) "
        "ORDER BY fecha_entrega ASC, id ASC"
      ).fetchall()

    if not ots:
        return None

    today_d = date.today()
    ot_ids  = [int(r[0]) for r in ots]
    ph      = ",".join("?" * len(ot_ids))
    obra_label = obra if obra else "TODAS LAS OBRAS"
    cliente = next((r[4] for r in ots if r[4]), obra_label)
    if not obra and len({str(r[4]).strip().upper() for r in ots if r[4]}) > 1:
        cliente = "Varios"

    # Piezas, kg y horas con el cálculo común
    todas = ind.cargar_piezas(db)[0]
    piezas = [p for p in todas if p.ot_id in set(ot_ids)]
    por_ot = ind.agrupar_por_ot(piezas)
    registros = ind.cargar_horas(db)

    # KG y HH del período: mismas reglas que Estado de Producción (incluye OT cerradas).
    filtro, params = "", ()
    if obra:
        filtro, params = " AND LOWER(TRIM(obra)) = LOWER(?)", (str(obra).strip(),)
    productivas = {
        int(r[0]) for r in db.execute(
            "SELECT id FROM ordenes_trabajo WHERE COALESCE(es_mantenimiento, 0) = 0" + filtro, params
        ).fetchall()
    }
    periodo = _periodo_reporte(periodo_tipo, week_end, today_d)
    piezas_periodo = [p for p in todas if p.ot_id in productivas]

    # Piezas listas para despacho (control P/DESPACHO o DESPACHO aprobado) y despachadas reales.
    desp_ready_rows = db.execute(
      f"SELECT ot_id, COUNT(DISTINCT TRIM(COALESCE(posicion, ''))) FROM procesos "
      f"WHERE ot_id IN ({ph}) "
      f"AND UPPER(TRIM(COALESCE(proceso, ''))) IN ('DESPACHO','P/DESPACHO') "
      f"AND UPPER(TRIM(COALESCE(estado, ''))) IN {_OK_PH} "
      f"AND TRIM(COALESCE(posicion, '')) <> '' "
      f"AND COALESCE(eliminado, 0)=0 "
      f"GROUP BY ot_id",
      ot_ids + list(_OK),
    ).fetchall()
    desp_done_rows = db.execute(
      f"SELECT ot_id, COUNT(DISTINCT TRIM(COALESCE(posicion, ''))) FROM procesos "
      f"WHERE ot_id IN ({ph}) "
      f"AND UPPER(TRIM(COALESCE(proceso, ''))) IN ('DESPACHO','P/DESPACHO') "
      f"AND UPPER(TRIM(COALESCE(estado_pieza, '')))='DESPACHADO' "
      f"AND TRIM(COALESCE(posicion, '')) <> '' "
      f"AND COALESCE(eliminado, 0)=0 "
      f"GROUP BY ot_id",
      ot_ids,
    ).fetchall()
    remitos_rows = db.execute(
      f"SELECT DISTINCT ot_id FROM remitos WHERE ot_id IN ({ph})",
      ot_ids,
    ).fetchall()
    desp_ready_by_ot = {int(r[0]): int(r[1] or 0) for r in desp_ready_rows}
    desp_done_by_ot = {int(r[0]): int(r[1] or 0) for r in desp_done_rows}
    ot_con_remito = {int(r[0]) for r in remitos_rows if int(r[0] or 0) > 0}

    programacion = {oid: rango for oid, rango in ind.cargar_programacion(db).items() if oid in set(ot_ids)}

    filas = []
    for ot_id, titulo, _tipo, fecha_entrega, _cliente, _hs, obra_ot in ots:
        ot_id = int(ot_id)
        grupo = por_ot.get(ot_id, [])
        total = len(grupo)
        etapas = {s: sum(1 for p in grupo if s in p.aprobados) for s in STAGES}
        ready = int(desp_ready_by_ot.get(ot_id, etapas["DESPACHO"]) or 0)
        done = int(desp_done_by_ot.get(ot_id, 0) or 0)
        if ot_id in ot_con_remito and total > 0 and ready >= total:
            done = max(done, ready)
        real = ind.avance(grupo)
        plan = ind.avance_planificado(*programacion[ot_id], today_d) if ot_id in programacion else None
        entrega = ind.parse_fecha(fecha_entrega)
        if total > 0 and max(ready, done) >= total:
            estado = "Por despachar" if ready > done else "Completada"
        else:
            estado = (ind.estado_atraso(real, plan, entrega, today_d)
                      or ("En proceso" if etapas["ARMADO"] else "Sin iniciar"))
        filas.append({
            "ot": ot_id, "obra": str(obra_ot or "").strip(), "titulo": titulo or "",
            "entrega": entrega, "piezas": total, "etapas": etapas,
            "avance": real, "plan": plan, "desvio": real - plan if plan is not None else None,
            "por_despachar": max(ready - done, 0), "estado": estado,
        })
    filas.sort(key=lambda f: (
        _ORDEN_ESTADO[f["estado"]],
        f["desvio"] if f["estado"] == "Atrasada" else 0,
        f["entrega"] or date.max,
        f["ot"],
    ))

    # Sincronizar estado_avance con el cálculo vivo para que Programación y Reporte muestren el mismo valor.
    avance_gantt_by_ot = {f["ot"]: max(0, min(100, int(round(f["avance"])))) for f in filas}
    guardados = dict(
        (int(r[0]), r[1]) for r in db.execute(
            f"SELECT id, COALESCE(estado_avance, 0) FROM ordenes_trabajo WHERE id IN ({ph})", ot_ids
        ).fetchall()
    )
    cambios = [(v, k) for k, v in avance_gantt_by_ot.items() if v != int(round(float(guardados.get(k) or 0)))]
    if cambios:
        for avance, ot_id in cambios:
            try:
                db.execute("UPDATE ordenes_trabajo SET estado_avance=? WHERE id=?", (avance, ot_id))
            except Exception:
                pass
        try:
            db.commit()
        except Exception:
            pass

    # Programación (Gantt): respetar orden manual del módulo Programación.
    prog_rows = db.execute(
        f"SELECT p.ot_id, p.fecha_inicio, p.fecha_fin, COALESCE(p.orden, p.id) AS orden_prog, p.id "
        f"FROM programacion p "
        f"WHERE p.ot_id IN ({ph}) "
        f"ORDER BY COALESCE(p.orden, p.id) ASC, p.id ASC",
        ot_ids
    ).fetchall()

    hs_previstas = {int(ot[0]): float(ot[5] or 0.0) for ot in ots}
    hs_ganadas, hs_reales = ind.eficiencia_hs(piezas, hs_previstas, registros, week_end)

    avance_delta = None
    if piezas:
        avance_delta = (ind.avance(piezas, periodo["hasta"])
                        - ind.avance(piezas, periodo["desde"] - timedelta(days=1)))
    kg_total = ind.kg_totales(piezas)

    return dict(
        obra=obra_label, cliente=cliente, all_obras=not obra,
        week=week, week_start=week_start, week_end=week_end, periodo=periodo,
        kpis=ind.comparar_periodo(piezas_periodo, registros, productivas, periodo),
        procesos=ind.kg_por_proceso(piezas_periodo, piezas, periodo["desde"], periodo["hasta"]),
        avance=ind.avance(piezas), avance_delta=avance_delta,
        plan_real=ind.real_contra_plan(piezas, programacion, today_d),
        kg_total=kg_total, kg_avanzado=kg_total * ind.avance(piezas) / 100.0,
        total_piezas=len(piezas), filas=filas,
        eficiencia=hs_ganadas / hs_reales * 100.0 if hs_reales else None,
        ots=ots, prog_rows=prog_rows, avance_gantt_by_ot=avance_gantt_by_ot,
    )


# ── SVG Gantt de programación ────────────────────────────────────────────────
def _svg_gantt(prog_rows, ots, avance_by_ot=None):
    """Genera SVG Gantt desde filas de programacion.
    prog_rows: list of (ot_id, fecha_inicio, fecha_fin)
    ots: list de OT tuples (id, titulo, tipo_est, fecha_entrega, ...)
    avance_by_ot: dict con porcentaje de avance por OT
    """
    if not prog_rows:
        return '<p style="color:#9ca3af;font-size:.85rem;margin:12px 0">Sin datos de programación para esta obra. Cargá fechas desde el módulo Programación.</p>'

    if avance_by_ot is None:
        avance_by_ot = {}
    
    ot_info = {ot[0]: ot for ot in ots}
    today   = date.today()

    fechas_i, fechas_f, valid_rows = [], [], []
    for r in prog_rows:
      try:
        fi = datetime.strptime(str(r[1])[:10], "%Y-%m-%d").date()
        ff = datetime.strptime(str(r[2])[:10], "%Y-%m-%d").date()
        fechas_i.append(fi)
        fechas_f.append(ff)
        # r esperado: (ot_id, fecha_inicio, fecha_fin, orden_prog?, prog_id?)
        orden_prog = r[3] if len(r) > 3 else len(valid_rows)
        prog_id = r[4] if len(r) > 4 else len(valid_rows)
        valid_rows.append((r[0], fi, ff, orden_prog, prog_id))
      except Exception:
        pass

    if not fechas_i:
        return '<p style="color:#9ca3af;font-size:.85rem;margin:12px 0">Sin datos de programación para esta obra.</p>'

    for ot in ots:
        if ot[3]:
            try:
                fe = datetime.strptime(str(ot[3])[:10], "%Y-%m-%d").date()
                fechas_f.append(fe)
            except Exception:
                pass

    date_min = min(fechas_i) - timedelta(days=3)
    date_max = max(fechas_f) + timedelta(days=10)
    total_days = max((date_max - date_min).days + 1, 1)

    ROW_H, LABEL_W, CHART_W, HEADER_H = 30, 180, 680, 28
    COLORS = ["#3b82f6", "#f97316", "#22c55e", "#a855f7", "#ec4899", "#14b8a6", "#f59e0b", "#6366f1"]

    n_rows = len(valid_rows)
    H = HEADER_H + n_rows * ROW_H + 24
    W = LABEL_W + CHART_W

    def day_x(d):
      return LABEL_W + int((d - date_min).days / total_days * CHART_W)

    grid = ""
    cur = date(date_min.year, date_min.month, 1)
    while cur <= date_max:
        x = day_x(cur)
        if x >= LABEL_W:
            grid += f'<line x1="{x}" y1="{HEADER_H}" x2="{x}" y2="{H-16}" stroke="#e5e7eb" stroke-width="1"/>'
            grid += f'<text x="{x+3}" y="{HEADER_H-6}" font-size="9" fill="#9ca3af">{_MESES[cur.month - 1][:3]} {cur.year}</text>'
        if cur.month == 12:
            cur = date(cur.year + 1, 1, 1)
        else:
            cur = date(cur.year, cur.month + 1, 1)

    if date_min <= today <= date_max:
        tx = day_x(today)
        grid += f'<line x1="{tx}" y1="{HEADER_H}" x2="{tx}" y2="{H-16}" stroke="#ef4444" stroke-width="2" stroke-dasharray="4,3"/>'
        grid += f'<text x="{tx+2}" y="{HEADER_H-6}" font-size="8" fill="#ef4444" font-weight="700">HOY</text>'

    bars = ""
    # Definir patrón rayado para subcontratos en <defs> del SVG
    defs = '<defs><pattern id="subhatch" x="0" y="0" width="8" height="8" patternUnits="userSpaceOnUse"><rect width="8" height="8" fill="#e2e8f0"/><line x1="0" y1="0" x2="8" y2="8" stroke="#94a3b8" stroke-width="1.5"/></pattern></defs>'

    for i, (ot_id, fi_row, ff_row, _orden_prog, _prog_id) in enumerate(valid_rows):
        y_base = HEADER_H + i * ROW_H
        ot     = ot_info.get(ot_id)
        titulo = _e(ot[1])[:28] if ot else f"OT {ot_id}"
        clr    = COLORS[i % len(COLORS)]
        # Subcontrato = hs_previstas == 0 (igual que en módulo Programación y OTs)
        es_subcontrato = float(ot[5] or 0) == 0 if ot else False

        bars += (f'<text x="4" y="{y_base + 13}" font-size="10" fill="#e36c09" font-weight="700">OT {ot_id}</text>'
                 f'<text x="4" y="{y_base + 24}" font-size="8" fill="#6b7280">{titulo}</text>')

        x1 = day_x(fi_row)
        x2 = day_x(ff_row + timedelta(days=1))
        bw = max(x2 - x1, 6)
        # Barra de programación (parte superior de la fila)
        bar_y   = y_base + 4
        bar_h   = 13
        prog_y  = y_base + 19  # barra de avance debajo
        prog_h  = 7
        if es_subcontrato:
          bars += f'<rect x="{x1}" y="{bar_y}" width="{bw}" height="{bar_h}" fill="url(#subhatch)" rx="3" stroke="#94a3b8" stroke-width="1"/>'
        else:
          bars += f'<rect x="{x1}" y="{bar_y}" width="{bw}" height="{bar_h}" fill="{clr}" rx="3" opacity="0.82"/>'

        # Barra de avance debajo de la barra de programación
        avance = avance_by_ot.get(ot_id, 0)
        # Track gris
        bars += f'<rect x="{x1}" y="{prog_y}" width="{bw}" height="{prog_h}" fill="#e5e7eb" rx="2"/>'
        if avance > 0:
          bw_avance = max(int(bw * avance / 100), 4)
          bars += f'<rect x="{x1}" y="{prog_y}" width="{bw_avance}" height="{prog_h}" fill="#22c55e" rx="2"/>'
          if bw_avance >= 18:
            bars += f'<text x="{x1 + bw_avance/2}" y="{prog_y + prog_h - 1}" text-anchor="middle" font-size="7" fill="#fff" font-weight="700">{int(avance)}%</text>'

        if ot and ot[3]:
            try:
                fe_d = datetime.strptime(str(ot[3])[:10], "%Y-%m-%d").date()
                if date_min <= fe_d <= date_max:
                    fx = day_x(fe_d)
                    fy = y_base + ROW_H // 2
                    bars += f'<polygon points="{fx},{fy-6} {fx+5},{fy} {fx},{fy+6} {fx-5},{fy}" fill="#dc2626"/>'
            except Exception:
                pass

        bars += f'<line x1="0" y1="{y_base + ROW_H}" x2="{W}" y2="{y_base + ROW_H}" stroke="#f3f4f6" stroke-width="1"/>'

    lx = LABEL_W + 10
    ly = H - 8
    legend = (f'<line x1="{lx}" y1="{ly-5}" x2="{lx}" y2="{ly+5}" stroke="#ef4444" stroke-width="2" stroke-dasharray="3,2"/>'
              f'<text x="{lx+6}" y="{ly+4}" font-size="9" fill="#6b7280">Hoy</text>'
              f'<polygon points="{lx+42},{ly-5} {lx+47},{ly} {lx+42},{ly+5} {lx+37},{ly}" fill="#dc2626"/>'
              f'<text x="{lx+51}" y="{ly+4}" font-size="9" fill="#6b7280">F. Entrega</text>')

    return (f'<svg viewBox="0 0 {W} {H}" xmlns="http://www.w3.org/2000/svg" '
            f'style="width:100%;display:block;overflow:visible">'
            f'{defs}{grid}{bars}{legend}</svg>')


# ── Renderizado del reporte ───────────────────────────────────────────────────
_CSS = """
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: Arial, Helvetica, sans-serif; background: #f8f9fa; color: #1f2937; font-size: 13px; }
.report-wrap { max-width: 960px; margin: 0 auto; padding: 20px 16px 40px; }
.rpt-header { background: #e36c09; color: #fff; border-radius: 10px 10px 0 0; padding: 16px 22px;
    display: flex; align-items: center; justify-content: space-between; gap: 12px; }
.rpt-header-left { display: flex; align-items: center; gap: 14px; }
.rpt-header-logo { height: 42px; background: #fff; border-radius: 6px; padding: 4px 8px; object-fit: contain; }
.rpt-title { font-size: 15px; font-weight: 700; }
.rpt-subtitle { font-size: 12px; opacity: .9; margin-top: 3px; }
.rpt-badge { display: inline-block; padding: 3px 10px; border-radius: 20px; font-size: 11px; font-weight: 700;
    background: rgba(255,255,255,.22); white-space: nowrap; }
.ficha { display: grid; grid-template-columns: repeat(3, 1fr); background: #fff; border: 1px solid #e5e7eb; border-top: none; }
.ficha div { padding: 8px 16px; border-bottom: 1px solid #f3f4f6; }
.ficha span { display: block; font-size: 10px; color: #6b7280; text-transform: uppercase; letter-spacing: .4px; }
.ficha b { font-size: 13px; }
.kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin: 12px 0 6px; }
.kpi { background: #fff; border: 1px solid #fed7aa; border-top: 4px solid #e36c09; border-radius: 8px; padding: 10px 12px; }
.kpi.acum { border-color: #cbd5e1; border-top-color: #475569; }
.kpi .t { font-size: 10px; font-weight: 700; color: #6b7280; text-transform: uppercase; }
.kpi .v { font-size: 26px; font-weight: 800; margin: 2px 0; }
.kpi .v small { font-size: 11px; color: #6b7280; margin-left: 3px; }
.kpi .r { font-size: 10px; color: #6b7280; }
.kpi .p { font-size: 11px; color: #6b7280; margin-top: 6px; }
.var { font-weight: 700; color: #374151; }
.var.baja { color: #b91c1c; }
.sin { color: #9ca3af; }
.linea { font-size: 11.5px; color: #374151; background: #fff; border: 1px solid #e5e7eb; border-radius: 8px; padding: 8px 12px; }
.section { background: #fff; border: 1px solid #e5e7eb; border-radius: 8px; margin-top: 12px; overflow: hidden; }
.section-header { background: #fff7ed; border-bottom: 1px solid #fed7aa; padding: 8px 14px; font-size: 12px;
    font-weight: 700; color: #9a3412; text-transform: uppercase; }
.section-body { padding: 10px 12px; }
table { width: 100%; border-collapse: collapse; font-size: 11.5px; }
th { background: #f3f4f6; color: #374151; padding: 6px 6px; font-size: 10px; text-transform: uppercase; text-align: center; }
td { padding: 5px 6px; border-bottom: 1px solid #f3f4f6; text-align: center; }
td.izq, th.izq { text-align: left; }
tfoot td { font-weight: 700; background: #f9fafb; }
tr.critico td { background: #fef2f2; }
tr.alerta td { background: #fff7ed; }
.estado { display: inline-block; padding: 2px 7px; border-radius: 4px; font-size: 10px; font-weight: 700;
    background: #f3f4f6; color: #4b5563; white-space: nowrap; }
.estado.ok { background: #dcfce7; color: #166534; }
.estado.alerta { background: #ffedd5; color: #9a3412; }
.estado.critico { background: #fee2e2; color: #991b1b; }
.barra { background: #f3f4f6; border-radius: 4px; height: 12px; width: 100%; }
.barra i { display: block; height: 100%; border-radius: 4px; background: #e36c09; }
.nota { font-size: 10px; color: #6b7280; padding: 6px 14px 8px; }
.obs-grid { display: grid; grid-template-columns: 1fr 1fr; }
.obs-col { padding: 10px 14px; }
.obs-col h4 { font-size: 11px; text-transform: uppercase; color: #9a3412; margin-bottom: 6px; }
.obs-col ul { padding-left: 16px; font-size: 11.5px; line-height: 1.5; }
.firma-row { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; max-width: 520px; margin: 28px auto 0; text-align: center; }
.firma-line { border-top: 1px solid #374151; margin: 0 10% 6px; }
.firma-cargo { font-size: 11px; color: #6b7280; }
.firma-nombre { font-size: 11.5px; font-weight: 600; }
.tabla-scroll { overflow-x: auto; }
@media screen and (max-width: 760px) {
  .kpis { grid-template-columns: 1fr 1fr; }
  .ficha, .obs-grid { grid-template-columns: 1fr; }
  .rpt-header { flex-direction: column; align-items: flex-start; }
}
@media print {
  @page { size: A4 landscape; margin: 10mm; }
  * { -webkit-print-color-adjust: exact !important; print-color-adjust: exact !important; }
  body { background: #fff; font-size: 11px; }
  .report-wrap { max-width: 100%; padding: 0; }
  .no-print { display: none !important; }
  .kpis, .firma-row, .rpt-header, .obs-grid, tr { break-inside: avoid; page-break-inside: avoid; }
  .section.junto { break-inside: avoid; page-break-inside: avoid; }
  .tabla-scroll { overflow: visible; }
}
"""


def _tarjeta(titulo, valor, unidad, referencia, pie="", clase=""):
    return (f'<div class="kpi {clase}"><div class="t">{titulo}</div>'
            f'<div class="v">{valor}<small>{unidad}</small></div>'
            f'<div class="r">{referencia}</div><div class="p">{pie}</div></div>')


def _chip(valor, neutro=False):
    if valor is None:
        return '<span class="sin">Sin datos comparables</span>'
    flecha = "▲" if valor > 0 else ("▼" if valor < 0 else "=")
    clase = "var baja" if valor < 0 and not neutro else "var"
    return f'<span class="{clase}">{flecha} {_signo(valor)}%</span>'


def _seccion(titulo, cuerpo, clase=""):
    return f'<div class="section {clase}"><div class="section-header">{titulo}</div>{cuerpo}</div>'


def _tabla_ot(d, interno):
    todas = d["all_obras"]
    cabecera = "<th>OT</th>" + ('<th class="izq">Obra</th>' if todas else "") + '<th class="izq">Descripción</th><th>Entrega</th>'
    cabecera += "".join(f"<th>{ST_LBL[s]}</th>" for s in STAGES) + "<th>Avance</th>"
    if interno:
        cabecera += "<th>Programado</th><th>Desvío</th><th>Por despachar</th>"
    cabecera += "<th>Estado</th>"

    filas = ""
    for f in d["filas"]:
        clase = _CLASE_ESTADO.get(f["estado"], "")
        fondo = clase if clase in ("critico", "alerta") else ""
        celdas = f'<td><b>{f["ot"]}</b></td>'
        if todas:
            celdas += f'<td class="izq">{_e(f["obra"])}</td>'
        celdas += f'<td class="izq">{_e(f["titulo"])}</td>'
        celdas += f'<td style="white-space:nowrap">{f["entrega"].strftime("%d/%m/%Y") if f["entrega"] else "–"}</td>'
        celdas += "".join(f'<td>{_pct(f["etapas"][s], f["piezas"])}%</td>' for s in STAGES)
        celdas += f'<td><b>{_n(f["avance"])}%</b></td>'
        if interno:
            celdas += f'<td>{"–" if f["plan"] is None else _n(f["plan"]) + "%"}</td>'
            celdas += f'<td>{"–" if f["desvio"] is None else _signo(f["desvio"], 0) + " pts"}</td>'
            celdas += f'<td>{str(f["por_despachar"]) + " pzas" if f["por_despachar"] else "–"}</td>'
        celdas += f'<td><span class="estado {clase}">{f["estado"]}</span></td>'
        filas += f'<tr class="{fondo}">{celdas}</tr>'

    total = d["total_piezas"]
    columnas = 4 if todas else 3
    pie = f'<td class="izq" colspan="{columnas}">Total ({total} piezas)</td>'
    pie += "".join(f'<td>{_pct(sum(f["etapas"][s] for f in d["filas"]), total)}%</td>' for s in STAGES)
    pie += f'<td>{_n(d["avance"])}%</td>' + ('<td colspan="4"></td>' if interno else "<td></td>")

    nota = "% de piezas que aprobaron cada proceso. El avance pondera por kg y por proceso."
    if interno:
        nota += " Atrasada: más de 5 pts por debajo del programa."
    return (f'<div class="tabla-scroll"><table><thead><tr>{cabecera}</tr></thead><tbody>{filas}</tbody>'
            f'<tfoot><tr>{pie}</tr></tfoot></table></div><p class="nota">{nota}</p>')


def _tabla_procesos(d):
    maximo = max([f["kg"] for f in d["procesos"]] + [1])
    filas = "".join(
        f'<tr><td class="izq">{f["proceso"]}</td>'
        f'<td style="width:50%"><div class="barra"><i style="width:{f["kg"] / maximo * 100:.1f}%"></i></div></td>'
        f'<td><b>{_n(f["kg"])} kg</b></td><td>{_n(f["pendiente"])} kg</td></tr>'
        for f in d["procesos"]
    )
    return ('<div class="section-body"><table><thead><tr><th class="izq">Proceso</th><th></th>'
            '<th>Aprobado en el período</th><th>Esperan hoy</th></tr></thead>'
            f'<tbody>{filas}</tbody></table></div>'
            '<p class="nota">Cada pieza pasa por varios procesos: estos kg no se suman como producción.</p>')


def _observaciones(d):
    hoy = date.today()
    pendientes = [f for f in d["filas"] if f["estado"] not in _FABRICADA]
    lista = lambda filas: ", ".join(f"OT {f['ot']}" for f in filas[:8]) + ("…" if len(filas) > 8 else "")
    vencidas = [f for f in pendientes if f["estado"] == "Entrega vencida"]
    atrasadas = [f for f in pendientes if f["estado"] == "Atrasada"]
    sin_iniciar = [f for f in pendientes if f["estado"] == "Sin iniciar"]
    por_despachar = [f for f in d["filas"] if f["por_despachar"]]
    proximas = [f for f in pendientes if f["entrega"] and 0 <= (f["entrega"] - hoy).days <= 15]
    sin_hs = d["periodo"]["en_curso"] and d["kpis"]["actual"]["hh"] == 0

    alertas, acciones = [], []
    if vencidas:
        alertas.append(f"Entrega vencida: {lista(vencidas)}.")
        acciones.append("Acordar nueva fecha y priorizar las OT con entrega vencida.")
    if atrasadas:
        alertas.append(f"Atrasadas contra el programa: {lista(atrasadas)}.")
        acciones.append("Recuperar el atraso de las OT atrasadas.")
    if proximas:
        alertas.append(f"Entregan en los próximos 15 días: {lista(proximas)}.")
    if sin_iniciar:
        alertas.append(f"Sin iniciar: {lista(sin_iniciar)}.")
    if por_despachar:
        piezas = sum(f["por_despachar"] for f in por_despachar)
        alertas.append(f"{piezas} piezas listas sin despachar ({lista(por_despachar)}).")
        acciones.append("Coordinar el despacho de las piezas listas.")
    if sin_hs:
        alertas.append("Partes de horas del período todavía sin cargar.")
        acciones.append("Cargar los partes de horas.")
    if not alertas:
        alertas.append("Sin alertas.")
    if not acciones:
        acciones.append("Continuar según la programación vigente.")

    li = lambda items: "".join(f"<li>{i}</li>" for i in items)
    return (f'<div class="obs-grid"><div class="obs-col"><h4>Alertas</h4><ul>{li(alertas)}</ul></div>'
            f'<div class="obs-col"><h4>Próximos pasos</h4><ul>{li(acciones)}</ul></div></div>')


def _render_html(d, tipo, periodo_tipo="SEMANAL"):
    interno = tipo == "INTERNO"
    obra = _e(d["obra"])
    periodo = d["periodo"]
    mensual = periodo_tipo == "MENSUAL"
    periodo_lbl = (f"{_MESES[d['week_start'].month - 1]} {d['week_start'].year}" if mensual
                   else f"Semana {d['week']}")
    titulo = "INFORME DE AVANCE " + ("MENSUAL" if mensual else "SEMANAL")
    tipo_label = "INFORME INTERNO" if interno else "INFORME PARA CLIENTE"
    hoy = date.today()

    completadas = sum(1 for f in d["filas"] if f["estado"] in _FABRICADA)
    atencion = sum(1 for f in d["filas"] if f["estado"] in ("Entrega vencida", "Atrasada"))
    plan_real = d["plan_real"]
    referencia = _rango(periodo["desde"], periodo["hasta"]) + (" (en curso)" if periodo["en_curso"] else "")
    contra = " vs " + _rango(periodo["anterior_desde"], periodo["anterior_hasta"])
    pie_avance = ("" if d["avance_delta"] is None
                  else f'<span class="var">{_signo(d["avance_delta"])} pts</span> en el período')

    ficha = f"""
<div class="ficha">
  <div><span>Obra / Proyecto</span><b>{obra}</b></div>
  <div><span>Cliente</span><b>{_e(d["cliente"])}</b></div>
  <div><span>Fecha de emisión</span><b>{hoy.strftime("%d/%m/%Y")}</b></div>
  <div><span>Período</span><b>{periodo_lbl} · {referencia}</b></div>
  <div><span>Órdenes de trabajo</span><b>{len(d["filas"])} OT · {d["total_piezas"]} piezas</b></div>
  <div><span>Peso total</span><b>{_n(d["kg_total"] / 1000, 2)} tn</b></div>
</div>"""

    avance = _tarjeta("Avance físico", _n(d["avance"], 1), "%", "Acumulado a hoy", pie_avance, "acum")
    if interno:
        kpis = d["kpis"]
        sin_hs = periodo["en_curso"] and kpis["actual"]["hh"] == 0
        tarjetas = (
            _tarjeta("KG producidos", _n(kpis["actual"]["kg"]), "kg armados", referencia,
                     _chip(kpis["variacion"]["kg"]) + contra)
            + _tarjeta("HH consumidas", _n(kpis["actual"]["hh"], 1), "HH", referencia,
                       "Partes todavía sin cargar" if sin_hs else _chip(kpis["variacion"]["hh"], True) + contra)
            + _tarjeta("Productividad", _n(kpis["actual"]["kg_hh"], 2), "kg/HH", referencia,
                       "Falta cargar las HH" if sin_hs else _chip(kpis["variacion"]["kg_hh"]) + contra)
            + avance
        )
        partes = []
        if plan_real["cobertura"]:
            partes.append(f"Contra programa (OT programadas): real <b>{_n(plan_real['real'], 1)}%</b>, "
                          f"programado <b>{_n(plan_real['plan'], 1)}%</b>, desvío <b>{_signo(plan_real['desvio'])} pts</b>")
        if d["eficiencia"] is not None:
            partes.append(f"Eficiencia HS acumulada <b>{_n(d['eficiencia'], 1)}%</b>")
        partes.append(f"OT fabricadas: <b>{completadas}</b> · requieren atención: <b>{atencion}</b>")
    else:
        programado = (_tarjeta("Programado a hoy", _n(plan_real["plan"], 1), "%", "Según cronograma (OT programadas)",
                               f"Real en esas OT: <b>{_n(plan_real['real'], 1)}%</b>")
                      if plan_real["cobertura"] else
                      _tarjeta("Programado a hoy", "—", "", "Sin cronograma cargado"))
        tarjetas = (
            avance
            + programado
            + _tarjeta("Peso avanzado", _n(d["kg_avanzado"] / 1000, 2), "tn", "Acumulado a hoy",
                       f"de {_n(d['kg_total'] / 1000, 2)} tn totales", "acum")
            + _tarjeta("OT fabricadas", f"{completadas}/{len(d['filas'])}", "", "Con o sin despacho",
                       f"{atencion} con atraso o entrega vencida" if atencion else "Sin atrasos", "acum")
        )
        partes = []
    linea = f'<div class="linea">{" &nbsp;·&nbsp; ".join(partes)}</div>' if partes else ""

    gantt = (f'<div class="section-body tabla-scroll">'
             f'{_svg_gantt(d["prog_rows"], d["ots"], d["avance_gantt_by_ot"])}'
             '<p class="nota">Barra superior: programación (rayado: subcontrato). Barra verde: avance. '
             'Rombo rojo: fecha de entrega.</p></div>')
    secciones = ""
    if interno:
        secciones += _seccion(f"KG por proceso · {_rango(periodo['desde'], periodo['hasta'])}", _tabla_procesos(d), "junto")
    secciones += _seccion("Estado de las órdenes de trabajo", _tabla_ot(d, interno))
    secciones += _seccion("Programación de fabricación", gantt, "junto")
    if interno:
        secciones += _seccion("Alertas y próximos pasos", _observaciones(d), "junto")

    firmas = """
<div class="firma-row">
  <div>
    <img src="/firma-supervisor/002-Dani.png" alt="Firma Daniel Hereñu" style="height:50px;object-fit:contain;margin-bottom:8px;">
    <div class="firma-line"></div>
    <div class="firma-cargo">Jefe de Producción</div>
    <div class="firma-nombre">Daniel Hereñu</div>
  </div>
  <div>
    <img src="/firma-supervisor/003-Gabi.png" alt="Firma Gabriel Ibarra" style="height:50px;object-fit:contain;margin-bottom:8px;">
    <div class="firma-line"></div>
    <div class="firma-cargo">Ing. Responsable</div>
    <div class="firma-nombre">Gabriel Ibarra</div>
  </div>
</div>"""

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Informe de Avance – {obra}</title>
  <style>{_CSS}</style>
</head>
<body>
<div class="report-wrap">
  <div class="no-print" style="display:flex;gap:10px;margin-bottom:12px;flex-wrap:wrap">
    <button onclick="window.print()" style="padding:8px 20px;background:#e36c09;color:#fff;border:none;border-radius:8px;font-weight:700;cursor:pointer;font-size:13px">🖨 Imprimir / PDF</button>
    <a href="/modulo/reportes" style="padding:8px 18px;background:#e36c09;color:#fff;border-radius:8px;font-size:13px;font-weight:700;text-decoration:none">← Volver</a>
  </div>
  <div class="rpt-header">
    <div class="rpt-header-left">
      <img src="/logo-a3" alt="A3" class="rpt-header-logo">
      <div>
        <div class="rpt-title">{titulo} – ESTRUCTURAS METÁLICAS</div>
        <div class="rpt-subtitle">{obra} · {periodo_lbl}</div>
      </div>
    </div>
    <span class="rpt-badge">{tipo_label}</span>
  </div>
  {ficha}
  <div class="kpis">{tarjetas}</div>
  {linea}
  {secciones}
  {firmas}
</div>
</body>
</html>"""


# ── Rutas ─────────────────────────────────────────────────────────────────────

@reportes_bp.route("/modulo/reportes")
def reportes_index():
    import calendar
    db     = get_db()
    obras  = [r[0] for r in db.execute(
        "SELECT DISTINCT obra FROM ordenes_trabajo WHERE obra IS NOT NULL AND obra != '' ORDER BY obra"
    ).fetchall()]

    today      = date.today()
    iso        = today.isocalendar()
    obra_sel   = request.args.get("obra", obras[0] if obras else "")
    tipo_sel   = request.args.get("tipo", "INTERNO")
    periodo_sel = request.args.get("periodo_tipo", "SEMANAL")

    obs_opts = "\n".join(
        f'<option value="{_e(o)}" {"selected" if o == obra_sel else ""}>{_e(o)}</option>'
        for o in obras
    )

    week_opts = ""
    cur_y, cur_w = iso[0], iso[1]
    for i in range(0, 12):
        wd = today - timedelta(weeks=i)
        y, w, _ = wd.isocalendar()
        mon, sun = _week_range(y, w)
        lbl = f"Sem {w} – {mon.strftime('%d %b')} al {sun.strftime('%d %b %Y')}"
        sel = "selected" if y == cur_y and w == cur_w else ""
        week_opts += f'<option value="{y}-{w:02d}" {sel}>{lbl}</option>\n'

    month_opts = ""
    for i in range(11, -1, -1):
        # Go back i months
        m = today.month - i
        y = today.year
        while m <= 0:
            m += 12
            y -= 1
        lbl = date(y, m, 1).strftime("%B %Y").capitalize()
        sel = "selected" if i == 0 else ""
        month_opts += f'<option value="{y}-{m:02d}" {sel}>{lbl}</option>\n'

    int_act = "active" if tipo_sel == "INTERNO" else ""
    cli_act = "active" if tipo_sel == "CLIENTE" else ""
    all_act = "active" if tipo_sel == "INTERNO_SEMANAL_TODAS" else ""
    int_chk = "checked" if tipo_sel == "INTERNO" else ""
    cli_chk = "checked" if tipo_sel == "CLIENTE" else ""
    all_chk = "checked" if tipo_sel == "INTERNO_SEMANAL_TODAS" else ""
    sem_act = "active" if periodo_sel == "SEMANAL" else ""
    mes_act = "active" if periodo_sel == "MENSUAL" else ""
    sem_chk = "checked" if periodo_sel == "SEMANAL" else ""
    mes_chk = "checked" if periodo_sel == "MENSUAL" else ""

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Generar Informe – A3</title>
  <style>
    *{{box-sizing:border-box}}
    body{{font-family:Arial,sans-serif;background:#f3f4f6;min-height:100vh;display:flex;align-items:center;justify-content:center;margin:0}}
    .card{{background:#fff;border-radius:12px;padding:36px 40px;box-shadow:0 4px 24px rgba(0,0,0,.1);width:480px}}
    h2{{margin:0 0 4px;color:#1f2937;font-size:1.3rem}}
    .sub{{color:#6b7280;font-size:.85rem;margin:0 0 26px}}
    label.field-label{{display:block;font-size:.78rem;font-weight:700;color:#374151;margin-bottom:4px;text-transform:uppercase;letter-spacing:.5px}}
    select{{width:100%;padding:9px 12px;border:1px solid #d1d5db;border-radius:6px;font-size:.9rem;margin-bottom:18px;color:#1f2937}}
    .tipo-group{{display:flex;gap:10px;margin-bottom:22px}}
    .tipo-btn{{flex:1;border:2px solid #e5e7eb;border-radius:8px;padding:12px 8px;text-align:center;cursor:pointer;transition:.15s;position:relative}}
    .tipo-btn input{{position:absolute;opacity:0;width:0;height:0}}
    .tipo-btn.active{{border-color:#e36c09;background:#fff7ed}}
    .tipo-btn.active-blue{{border-color:#2563eb;background:#eff6ff}}
    .tipo-btn strong{{display:block;font-size:.95rem;color:#1f2937}}
    .tipo-btn small{{color:#6b7280;font-size:.75rem}}
    .btn{{width:100%;padding:13px;background:#e36c09;color:#fff;border:none;border-radius:8px;font-size:1rem;font-weight:700;cursor:pointer}}
    .btn:hover{{background:#c95a06}}
    .logo-row{{display:flex;align-items:center;gap:12px;margin-bottom:22px}}
    .logo-row img{{height:34px;object-fit:contain}}
    .logo-row span{{color:#374151;font-weight:700;font-size:1rem}}
    .hidden{{display:none}}
    @media (max-width:760px){{
      body{{padding:12px;display:block}}
      .card{{width:100%;padding:18px 14px;border-radius:10px}}
      .logo-row{{margin-bottom:14px}}
      .logo-row img{{height:28px}}
      .logo-row span{{font-size:.92rem}}
      .tipo-group{{flex-direction:column;gap:8px}}
      .tipo-btn{{padding:10px 8px}}
      select{{margin-bottom:12px}}
      .btn{{padding:12px;font-size:.95rem}}
    }}
  </style>
</head>
<body>
<div class="card">
  <div class="logo-row">
    <img src="/logo-a3" alt="A3">
    <span>A3 Servicios Constructivos</span>
  </div>
  <div style="margin-bottom:16px">
    <a href="/" style="font-size:.8rem;color:#6b7280;text-decoration:none;display:inline-flex;align-items:center;gap:4px">← Volver al panel</a>
  </div>
  <h2>Informe de Avance</h2>
  <p class="sub">Seleccioná la obra, el período y el tipo de informe.</p>
  <form action="/modulo/reportes/ver" method="GET">
    <div id="wrap_obra">
      <label class="field-label">Obra / Proyecto</label>
      <select name="obra">{obs_opts}</select>
    </div>

    <label class="field-label">Tipo de período</label>
    <div class="tipo-group" id="pg">
      <label class="tipo-btn {sem_act}" id="lb_sem">
        <input type="radio" name="periodo_tipo" value="SEMANAL" {sem_chk} id="r_sem">
        <strong>SEMANAL</strong>
        <small>Por semana ISO</small>
      </label>
      <label class="tipo-btn {mes_act}" id="lb_mes">
        <input type="radio" name="periodo_tipo" value="MENSUAL" {mes_chk} id="r_mes">
        <strong>MENSUAL</strong>
        <small>Por mes completo</small>
      </label>
    </div>

    <div id="wrap_sem">
      <label class="field-label">Semana evaluada</label>
      <select name="semana">{week_opts}</select>
    </div>
    <div id="wrap_mes" class="hidden">
      <label class="field-label">Mes evaluado</label>
      <select name="mes">{month_opts}</select>
    </div>

    <label class="field-label">Tipo de informe</label>
    <div class="tipo-group" id="tg">
      <label class="tipo-btn {int_act}">
        <input type="radio" name="tipo" value="INTERNO" {int_chk}>
        <strong>INTERNO</strong>
        <small>KG · HH · Productividad · OT</small>
      </label>
      <label class="tipo-btn {cli_act}">
        <input type="radio" name="tipo" value="CLIENTE" {cli_chk}>
        <strong>CLIENTE</strong>
        <small>Solo avance de obra</small>
      </label>
      <label class="tipo-btn {all_act}" id="lb_all_obras">
        <input type="radio" name="tipo" value="INTERNO_SEMANAL_TODAS" {all_chk} id="r_all_obras">
        <strong>INTERNO SEMANAL (TODAS)</strong>
        <small>Consolida todas las obras</small>
      </label>
    </div>
    <button type="submit" class="btn">Generar Informe ↗</button>
  </form>
</div>
<script>
function togglePeriodo() {{
  const isSem = document.getElementById('r_sem').checked;
  document.getElementById('wrap_sem').classList.toggle('hidden', !isSem);
  document.getElementById('wrap_mes').classList.toggle('hidden', isSem);
  document.getElementById('lb_sem').classList.toggle('active', isSem);
  document.getElementById('lb_mes').classList.toggle('active', !isSem);
}}
document.querySelectorAll('#pg input').forEach(r => r.addEventListener('change', togglePeriodo));
togglePeriodo();
document.querySelectorAll('#tg .tipo-btn input').forEach(r => {{
  r.addEventListener('change', () => {{
    document.querySelectorAll('#tg .tipo-btn').forEach(b => b.classList.remove('active'));
    r.closest('.tipo-btn').classList.add('active');
    toggleScopeByTipo();
  }});
}});

function toggleScopeByTipo() {{
  const all = document.getElementById('r_all_obras').checked;
  document.getElementById('wrap_obra').classList.toggle('hidden', all);
  document.getElementById('lb_mes').classList.toggle('hidden', all);
  if (all) {{
    document.getElementById('r_sem').checked = true;
  }}
  togglePeriodo();
}}
toggleScopeByTipo();
</script>
</body>
</html>"""


@reportes_bp.route("/modulo/reportes/ver")
def reportes_ver():
    import calendar
    db          = get_db()
    obra        = request.args.get("obra", "").strip()
    tipo        = request.args.get("tipo", "INTERNO").upper()
    periodo_tipo = request.args.get("periodo_tipo", "SEMANAL").upper()
    semana      = request.args.get("semana", "")
    mes         = request.args.get("mes", "")

    modo_todas = tipo == "INTERNO_SEMANAL_TODAS"
    if not modo_todas and not obra:
      return redirect(url_for("reportes.reportes_index"))

    today = date.today()
    iso   = today.isocalendar()

    if modo_todas:
      periodo_tipo = "SEMANAL"

    if periodo_tipo == "MENSUAL":
        try:
            parts = mes.split("-")
            m_year, m_month = int(parts[0]), int(parts[1])
        except Exception:
            m_year, m_month = today.year, today.month
        week_start = date(m_year, m_month, 1)
        last_day   = calendar.monthrange(m_year, m_month)[1]
        week_end   = date(m_year, m_month, last_day)
        week       = week_start.isocalendar()[1]
    else:
        try:
            parts  = semana.split("-")
            year   = int(parts[0])
            week   = int(parts[1])
        except Exception:
            year, week = iso[0], iso[1]
        week_start, week_end = _week_range(year, week)

    d = _collect(db, None if modo_todas else obra, week, week_start, week_end, periodo_tipo)

    if d is None:
      if modo_todas:
        return "<h3>Sin datos para reporte semanal consolidado de todas las obras.</h3>", 404
      return f"<h3>Sin datos para la obra <b>{_e(obra)}</b>. Verificá que tenga OTs activas.</h3>", 404

    tipo_render = "INTERNO" if modo_todas else tipo
    html = _render_html(d, tipo_render, periodo_tipo)
    return Response(html, mimetype="text/html")
