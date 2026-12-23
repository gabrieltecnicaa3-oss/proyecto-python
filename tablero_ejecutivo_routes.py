from datetime import date, datetime, timedelta
import html as html_lib
import os
from io import BytesIO
from urllib.parse import urlencode

from flask import Blueprint, request, session, send_file

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Image as RLImage, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from db_utils import get_db
import indicadores as ind


tablero_ejecutivo_bp = Blueprint("tablero_ejecutivo", __name__)


def _e(value):
    return html_lib.escape(str(value or ""))


def _to_float(value, default=0.0):
    try:
        txt = str(value or "").strip().replace(",", ".")
        if not txt:
            return float(default)
        return float(txt)
    except Exception:
        return float(default)


def _to_date(value):
    txt = str(value or "").strip()
    if not txt:
        return None
    try:
        return datetime.strptime(txt[:10], "%Y-%m-%d").date()
    except Exception:
        return None


def _semana_label(year, week):
    return f"{year}-S{int(week):02d}"


def _week_start(year, week):
    return date.fromisocalendar(int(year), int(week), 1)


def _pct(numerator, denominator):
    if denominator <= 0:
        return 0.0
    return (numerator / denominator) * 100.0


def _fmt_kg(v):
    return f"{_to_float(v):,.0f}".replace(",", ".")


def _fmt_tn(v):
    return f"{_to_float(v) / 1000.0:,.2f}".replace(",", ".")


def _fmt_hs(v):
    return f"{_to_float(v):,.1f}".replace(",", ".")


def _fmt_pct(v):
    return f"{_to_float(v):.1f}%"


def _fmt_indice(v):
    return "s/d" if v is None else _fmt_pct(v)


def _fmt_signed_pct(v):
    val = _to_float(v)
    sign = "+" if val > 0 else ""
    return f"{sign}{val:.1f}%"


def _fmt_ratio(v):
    return f"{_to_float(v):.2f}"


def _iso_week_range(today_d, weeks_back=10):
    current = today_d - timedelta(days=today_d.weekday())
    starts = []
    for i in range(weeks_back - 1, -1, -1):
        starts.append(current - timedelta(weeks=i))
    return starts


def _build_weekly_trend_svg(points_real, points_programado):
    width = 900
    height = 220
    pad_left = 42
    pad_right = 16
    pad_top = 12
    pad_bottom = 34
    inner_w = width - pad_left - pad_right
    inner_h = height - pad_top - pad_bottom

    all_vals = [v for _, v in points_real] + [v for _, v in points_programado]
    max_v = max(all_vals) if all_vals else 0.0
    max_v = max(max_v, 1.0)

    def _xy(idx, val, total):
        x = pad_left + (inner_w * idx / max(total - 1, 1))
        y = pad_top + inner_h - (inner_h * (val / max_v))
        return x, y

    n = max(len(points_real), len(points_programado), 1)

    poly_real = " ".join(
        f"{_xy(i, val, n)[0]:.1f},{_xy(i, val, n)[1]:.1f}" for i, (_, val) in enumerate(points_real)
    )
    poly_prog = " ".join(
        f"{_xy(i, val, n)[0]:.1f},{_xy(i, val, n)[1]:.1f}" for i, (_, val) in enumerate(points_programado)
    )

    labels = []
    for i, (lbl, _) in enumerate(points_real):
        x, _ = _xy(i, 0, n)
        labels.append(f'<text x="{x:.1f}" y="{height-10}" text-anchor="middle" font-size="11" fill="#64748b">{_e(lbl)}</text>')

    y_ticks = []
    for t in range(0, 5):
        val = (max_v / 4) * t
        y = pad_top + inner_h - (inner_h * (val / max_v))
        y_ticks.append(f'<line x1="{pad_left}" y1="{y:.1f}" x2="{width-pad_right}" y2="{y:.1f}" stroke="#e2e8f0" stroke-width="1"/>')
        y_ticks.append(f'<text x="4" y="{y+4:.1f}" font-size="10" fill="#64748b">{int(val)}</text>')

    return f"""
    <svg viewBox=\"0 0 {width} {height}\" style=\"width:100%;height:auto;display:block;\" aria-label=\"Tendencia semanal\">
      <rect x=\"0\" y=\"0\" width=\"{width}\" height=\"{height}\" fill=\"#ffffff\"/>
      {''.join(y_ticks)}
      <line x1=\"{pad_left}\" y1=\"{pad_top+inner_h}\" x2=\"{width-pad_right}\" y2=\"{pad_top+inner_h}\" stroke=\"#cbd5e1\" stroke-width=\"1.2\"/>
    <polyline fill=\"none\" stroke=\"#f59e0b\" stroke-width=\"3\" points=\"{poly_prog}\"/>
    <polyline fill=\"none\" stroke=\"#f97316\" stroke-width=\"3\" points=\"{poly_real}\"/>
      {''.join(labels)}
    </svg>
    """


def _build_pdf_report(data, obra, tipo):
    m = data.get("metrics", {})
    weekly = data.get("weekly_compare", [])
    nc_items = data.get("hallazgos_por_proceso", [])
    weekly_trend = data.get("weekly_trend", [])

    buffer = BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=A4,
        topMargin=12 * mm,
        bottomMargin=12 * mm,
        leftMargin=12 * mm,
        rightMargin=12 * mm,
    )

    styles = getSampleStyleSheet()
    s_title = ParagraphStyle("te_title", parent=styles["Heading1"], fontSize=17, leading=20, textColor=colors.HexColor("#7C2D12"))
    s_sub = ParagraphStyle("te_sub", parent=styles["Normal"], fontSize=9.5, leading=12.5, textColor=colors.HexColor("#9A3412"))
    s_h2 = ParagraphStyle("te_h2", parent=styles["Heading2"], fontSize=11.5, leading=14, textColor=colors.HexColor("#7C2D12"), spaceBefore=7, spaceAfter=4)
    s_norm = ParagraphStyle("te_norm", parent=styles["Normal"], fontSize=9, leading=11.8, textColor=colors.HexColor("#0F172A"))

    filtro_obra = obra.strip() if obra else "Todas"
    filtro_tipo = tipo.strip() if tipo else "Todos"
    hoy_txt = date.today().strftime("%d/%m/%Y")

    app_dir = os.path.dirname(os.path.abspath(__file__))
    logo_path = os.path.join(app_dir, "LOGO.png")

    elements = []
    logo_cell = ""
    if os.path.isfile(logo_path):
        try:
            logo_cell = RLImage(logo_path, width=30 * mm, height=18 * mm)
        except Exception:
            logo_cell = ""

    hero = Table(
        [
            [logo_cell, Paragraph("Tablero Ejecutivo Integral", s_title), Paragraph(f"Fecha: {hoy_txt}<br/>Obra: {html_lib.escape(filtro_obra)}<br/>Tipo: {html_lib.escape(filtro_tipo)}", s_sub)],
            ["", Paragraph("Reporte ejecutivo PREVISTO (OT) / PROGRAMADO (Planificacion) / REAL (Ejecucion)", s_sub), ""],
        ],
        colWidths=[34 * mm, 98 * mm, 50 * mm],
    )
    hero.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#FFF7ED")),
                ("SPAN", (1, 1), (2, 1)),
                ("BOX", (0, 0), (-1, -1), 0.8, colors.HexColor("#FDBA74")),
                ("LEFTPADDING", (0, 0), (-1, -1), 8),
                ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                ("TOPPADDING", (0, 0), (-1, -1), 7),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 7),
                ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ]
        )
    )
    elements.append(hero)
    elements.append(Spacer(1, 3 * mm))

    alertas = m.get("alertas", [])
    if alertas:
        alert_txt = " | ".join(str(a) for a in alertas)
        alert_table = Table([[Paragraph(f"Alertas automaticas: {html_lib.escape(alert_txt)}", s_norm)]], colWidths=[182 * mm])
        alert_table.setStyle(
            TableStyle(
                [
                    ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#FFEDD5")),
                    ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor("#FB923C")),
                    ("LEFTPADDING", (0, 0), (-1, -1), 8),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                    ("TOPPADDING", (0, 0), (-1, -1), 6),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
                ]
            )
        )
        elements.append(alert_table)
        elements.append(Spacer(1, 2 * mm))

    elements.append(Paragraph("1. KPIs ejecutivos", s_h2))
    resumen_rows = [
        ["Avance fisico (OT abiertas)", _fmt_pct(m.get("avance_real_pct", 0)), "%"],
        ["Desvio real - programado", _fmt_signed_pct(m.get("desvio_avance", 0)), "puntos"],
        ["KG armados (OT abiertas)", _fmt_tn(m.get("kg_real_total", 0)), "tn"],
        ["KG/HH (acumulado OT abiertas)", _fmt_ratio(m.get("kpi_kg_hh_real", 0)), "kg por hh"],
        ["Eficiencia HS (ganadas / reales)", _fmt_pct(m.get("eficiencia_hs_pct", 0)), "%"],
    ]
    t_resumen = Table([["KPI", "Valor", "Unidad"]] + resumen_rows, colWidths=[80 * mm, 50 * mm, 52 * mm])
    t_resumen.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")),
                ("FONTNAME", (1, 1), (1, -1), "Helvetica-Bold"),
                ("LEFTPADDING", (0, 0), (-1, -1), 6),
                ("RIGHTPADDING", (0, 0), (-1, -1), 6),
            ]
        )
    )
    elements.append(t_resumen)

    elements.append(Paragraph("2. Tendencias", s_h2))
    trend_rows = [[r["semana"], _fmt_pct(r["avance_pct"]), _fmt_kg(r["kg"]), _fmt_hs(r["hh"]), _fmt_ratio(r["kg_hh"])] for r in weekly_trend[:10]]
    if not trend_rows:
        trend_rows = [["-", "0.0%", "0", "0", "0.00"]]
    t_trend = Table([["Semana", "Avance semanal", "KG/semana", "HH/semana", "KG/HH"]] + trend_rows, colWidths=[30 * mm, 36 * mm, 35 * mm, 35 * mm, 46 * mm])
    t_trend.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")),
                ("ALIGN", (1, 1), (-1, -1), "RIGHT"),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#FFF7ED")]),
            ]
        )
    )
    elements.append(t_trend)

    elements.append(Paragraph("3. Produccion", s_h2))
    criticas = data.get("ot_criticas", [])
    bottlenecks = data.get("cuellos_botella", [])
    ranking = data.get("ranking_productividad", [])
    crit_rows = [[c["ot"], c["obra"], _fmt_signed_pct(c["desvio_pct"])] for c in criticas[:6]]
    if not crit_rows:
        crit_rows = [["-", "Sin OTs criticas", "0.0%"]]
    t_crit = Table([["OT", "Obra", "Desvio"]] + crit_rows, colWidths=[22 * mm, 118 * mm, 42 * mm])
    t_crit.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")), ("ALIGN", (2, 1), (2, -1), "RIGHT")]))
    elements.append(Paragraph("OT criticas", s_norm))
    elements.append(t_crit)
    elements.append(Spacer(1, 1.6 * mm))

    if bottlenecks:
        btxt = ", ".join([f"{b['proceso']} ({_fmt_pct(b['ratio_pct'])})" for b in bottlenecks[:2]])
    else:
        btxt = "Sin cuellos detectados"
    elements.append(Paragraph(f"Cuellos de botella: {html_lib.escape(btxt)}", s_norm))
    elements.append(Spacer(1, 1.2 * mm))

    rank_rows = [[str(i + 1), r["obra"], _fmt_ratio(r["kg_hh"]) ] for i, r in enumerate(ranking[:8])]
    if not rank_rows:
        rank_rows = [["-", "Sin ranking", "0.00"]]
    t_rank = Table([["#", "Obra", "KG/HH"]] + rank_rows, colWidths=[14 * mm, 128 * mm, 40 * mm])
    t_rank.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")), ("ALIGN", (0, 1), (0, -1), "CENTER"), ("ALIGN", (2, 1), (2, -1), "RIGHT")]))
    elements.append(Paragraph("Ranking de productividad", s_norm))
    elements.append(t_rank)

    elements.append(Paragraph("4. Calidad", s_h2))
    cal_rows = [
        ["NC formales abiertas", str(int(m.get("nc_abiertas", 0)))],
        ["No conforme en controles (30 dias)", str(int(m.get("hallazgos_nc", 0)))],
        ["OBS / Oportunidades de mejora (30 dias)", f"{int(m.get('hallazgos_obs', 0))} / {int(m.get('hallazgos_om', 0))}"],
        ["Retrabajos: controles re-inspeccionados (30 dias)", str(int(m.get("retrabajos", 0)))],
        ["Impacto HH cargado en NC", _fmt_hs(m.get("hh_perdidas", 0))],
        ["Controles sin No Conforme (30 dias)", _fmt_indice(m.get("indice_calidad"))],
    ]
    t_cal = Table([["KPI", "Valor"]] + cal_rows, colWidths=[92 * mm, 90 * mm])
    t_cal.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")), ("FONTNAME", (1, 1), (1, -1), "Helvetica-Bold")]))
    elements.append(t_cal)

    elements.append(Paragraph("5. Eficiencia economica (planteado)", s_h2))
    elements.append(Paragraph("Pendiente de integracion de costos (HH, retrabajos, desperdicio y logistica) para calcular impacto economico por OT y obra.", s_norm))

    if nc_items:
        elements.append(Spacer(1, 1.5 * mm))
        nc_rows = [[proc, str(nc), str(obs), str(om)] for proc, nc, obs, om in nc_items]
        t_nc = Table([["Hallazgos por proceso (30 dias)", "No conforme", "OBS", "Op. mejora"]] + nc_rows,
                     colWidths=[98 * mm, 30 * mm, 24 * mm, 30 * mm])
        t_nc.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.35, colors.HexColor("#FED7AA")), ("ALIGN", (1, 1), (1, -1), "RIGHT")]))
        elements.append(t_nc)

    if weekly:
        elements.append(Spacer(1, 1.5 * mm))
        top_weekly = weekly[:25]
        rows_weekly = [[r["semana"], r["obra"], r["tipo"], _fmt_kg(r["kg"]), _fmt_hs(r["hh"]), _fmt_ratio(r["kg_hh"])] for r in top_weekly]
        t_weekly = Table([["Semana", "Obra", "Tipo", "KG", "HH", "KG/HH"]] + rows_weekly, colWidths=[20 * mm, 48 * mm, 40 * mm, 24 * mm, 24 * mm, 26 * mm])
        t_weekly.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#FDBA74")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white), ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#FED7AA")), ("ALIGN", (3, 1), (-1, -1), "RIGHT"), ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#FFF7ED")]), ("FONTSIZE", (0, 0), (-1, -1), 8.2)]))
        elements.append(t_weekly)

    doc.build(elements)
    buffer.seek(0)
    return buffer


def _fetch_dashboard_data(db, obra_filter, tipo_filter):
    today_d = date.today()

    ots_rows = db.execute(
        """
        SELECT id,
               COALESCE(obra, ''),
               COALESCE(titulo, ''),
               COALESCE(fecha_entrega, ''),
               COALESCE(fecha_creacion, ''),
               COALESCE(estado, ''),
               COALESCE(hs_previstas, 0),
               COALESCE(tipo_estructura, '')
        FROM ordenes_trabajo
        WHERE (fecha_cierre IS NULL OR TRIM(COALESCE(fecha_cierre, '')) = '')
          AND (es_mantenimiento IS NULL OR es_mantenimiento = 0)
        ORDER BY id ASC
        """
    ).fetchall()

    ot_ids = []
    ots = {}
    obras = set()
    tipos = set()
    for row in ots_rows:
        ot_id = int(row[0] or 0)
        obra = str(row[1] or "").strip()
        tipo = str(row[7] or "").strip()
        if obra_filter and obra.lower() != obra_filter.lower():
            continue
        if tipo_filter and tipo.lower() != tipo_filter.lower():
            continue
        ot_ids.append(ot_id)
        obras.add(obra)
        tipos.add(tipo)
        ots[ot_id] = {
            "obra": obra,
            "titulo": str(row[2] or ""),
            "fecha_entrega": _to_date(row[3]),
            "fecha_creacion": _to_date(row[4]),
            "estado": str(row[5] or ""),
            "estado_avance": 0.0,
            "hs_previstas": _to_float(row[6]),
            "tipo_estructura": tipo,
        }

    if not ot_ids:
        return {
            "obras": sorted([o for o in obras if o]),
            "tipos": sorted([t for t in tipos if t]),
            "ots": {},
            "ot_ids": [],
            "metrics": {},
            "weekly_compare": [],
            "weekly_trend": [],
            "trend_real": [],
            "trend_programado": [],
            "hallazgos_por_proceso": [],
            "ot_criticas": [],
            "cuellos_botella": [],
            "ranking_productividad": [],
        }

    ph = ",".join("?" * len(ot_ids))

    todas, _ = ind.cargar_piezas(db)
    # Las series semanales incluyen las OT cerradas para que el historial no cambie al cerrarlas.
    hist = {}
    for oid_h, obra_h, tipo_h in db.execute(
        "SELECT id, COALESCE(obra,''), COALESCE(tipo_estructura,'') FROM ordenes_trabajo"
        " WHERE COALESCE(es_mantenimiento,0) = 0"
    ).fetchall():
        obra_h, tipo_h = str(obra_h).strip(), str(tipo_h).strip()
        if obra_filter and obra_h.lower() != obra_filter.lower():
            continue
        if tipo_filter and tipo_h.lower() != tipo_filter.lower():
            continue
        hist[int(oid_h)] = (obra_h, tipo_h)

    abiertas = set(ot_ids)
    piezas_hist = [p for p in todas if p.ot_id in hist]
    piezas = [p for p in piezas_hist if p.ot_id in abiertas]
    por_ot = ind.agrupar_por_ot(piezas)
    for oid in ot_ids:
        ots[oid]["estado_avance"] = ind.avance(por_ot.get(oid, []))

    programacion = ind.cargar_programacion(db)
    registros = ind.cargar_horas(db)

    hs_prog_total = sum(
        max(0.0, _to_float(r[0])) for r in db.execute(
            f"SELECT COALESCE(hs_programadas, 0) FROM programacion WHERE ot_id IN ({ph})", ot_ids
        ).fetchall()
    )
    hs_prev_total = sum(max(0.0, v.get("hs_previstas", 0.0)) for v in ots.values())
    hh_real_total = ind.horas(registros, ot_ids=abiertas)

    kg_total_prev = ind.kg_totales(piezas)
    kg_real_total = ind.kg_fabricados(piezas)
    kg_desp_total = ind.kg_fabricados(piezas, proceso="DESPACHO")
    kg_pend_total = max(0.0, kg_total_prev - kg_desp_total)

    avance_real_pct = ind.avance(piezas)
    plan = ind.real_contra_plan(piezas, programacion, today_d)
    avance_programado_pct = plan["plan"]
    desvio_avance = plan["desvio"]
    expected_by_ot = {
        oid: ind.avance_planificado(*programacion[oid], today_d) for oid in ot_ids if oid in programacion
    }

    desvio_por_obra = []
    for obra_k in sorted({ots[oid]["obra"] or "SIN_OBRA" for oid in ot_ids}):
        grupo = [p for p in piezas if (ots[p.ot_id]["obra"] or "SIN_OBRA") == obra_k]
        comparacion = ind.real_contra_plan(grupo, programacion, today_d)
        if comparacion["cobertura"] > 0:
            desvio_por_obra.append({"obra": obra_k, "desvio_pct": comparacion["desvio"]})
    desvio_por_obra.sort(key=lambda x: abs(x["desvio_pct"]), reverse=True)
    desvio_x_obra_prom_pct = (sum(v["desvio_pct"] for v in desvio_por_obra) / len(desvio_por_obra)) if desvio_por_obra else 0.0

    # OTs atrasadas y criticas
    ots_atrasadas = 0
    ot_criticas = []
    for oid in ot_ids:
        real_ot = ots[oid]["estado_avance"]
        expected_ot = expected_by_ot.get(oid, 0.0)
        desvio_ot = real_ot - expected_ot if oid in expected_by_ot else 0.0
        fecha_entrega = ots[oid].get("fecha_entrega")
        atrasada_por_fecha = bool(fecha_entrega and fecha_entrega < today_d and real_ot < 99.9)
        atrasada_por_desvio = expected_ot > 0 and (real_ot + 5.0) < expected_ot
        if atrasada_por_fecha or atrasada_por_desvio:
            ots_atrasadas += 1
            ot_criticas.append({"ot": oid, "obra": ots[oid]["obra"], "titulo": ots[oid]["titulo"], "desvio_pct": desvio_ot})
    ot_criticas.sort(key=lambda x: x["desvio_pct"])  # mas negativo primero

    hist_por_ot = ind.agrupar_por_ot(piezas_hist)
    trend_real = []
    trend_programado = []
    semanas = []  # orden cronologico; la ultima es la semana en curso
    for ws in _iso_week_range(today_d, weeks_back=10):
        we = ws + timedelta(days=6)
        y, w, _ = ws.isocalendar()
        lbl = _semana_label(y, w)
        kg_w = ind.kg_fabricados(piezas_hist, ws, we)
        hh_w = ind.horas(registros, ws, we, set(hist))
        prog_w = sum(
            ind.kg_totales(grupo) * (
                ind.avance_planificado(*programacion[oid], we)
                - ind.avance_planificado(*programacion[oid], ws - timedelta(days=1))
            ) / 100.0
            for oid, grupo in hist_por_ot.items() if oid in programacion
        )
        trend_real.append((lbl, kg_w))
        trend_programado.append((lbl, prog_w))
        semanas.append(
            {
                "semana": lbl,
                "kg": kg_w,
                "hh": hh_w,
                "kg_hh": (kg_w / hh_w) if hh_w > 0 else 0.0,
                "avance_pct": ind.avance(piezas, we) - ind.avance(piezas, ws - timedelta(days=1)),
            }
        )
    weekly_trend = list(reversed(semanas))

    kg_by_week_obra_tipo = {}
    for p in piezas_hist:
        dia = p.aprobados.get("ARMADO")
        if not dia:
            continue
        y, w, _ = dia.isocalendar()
        key = (int(y), int(w), *hist[p.ot_id])
        kg_by_week_obra_tipo[key] = kg_by_week_obra_tipo.get(key, 0.0) + p.kg
    hh_by_week_obra_tipo = {}
    for oid, dia, horas_dia, _ in registros:
        if oid not in hist or not dia:
            continue
        y, w, _ = dia.isocalendar()
        key = (int(y), int(w), *hist[oid])
        hh_by_week_obra_tipo[key] = hh_by_week_obra_tipo.get(key, 0.0) + horas_dia

    weekly_keys = sorted(set(kg_by_week_obra_tipo) | set(hh_by_week_obra_tipo), reverse=True)
    weekly_compare = []
    for y, w, obra, tipo in weekly_keys[:120]:
        kg = kg_by_week_obra_tipo.get((y, w, obra, tipo), 0.0)
        hh = hh_by_week_obra_tipo.get((y, w, obra, tipo), 0.0)
        ratio = (kg / hh) if hh > 0 else 0.0
        weekly_compare.append({"semana": _semana_label(y, w), "obra": obra, "tipo": tipo, "kg": kg, "hh": hh, "kg_hh": ratio})

    # Cuellos de botella: % de piezas con cada proceso aprobado, sobre las que lo requieren
    stage_ratios = []
    for stage in ["ARMADO", "SOLDADURA", "PINTURA", "DESPACHO"]:
        aplican = [p for p in piezas if stage in ind.PESOS_AVANCE[p.tipo]]
        value = sum(1 for p in aplican if stage in p.aprobados)
        stage_ratios.append({"proceso": stage, "ok": value, "ratio_pct": _pct(value, len(aplican))})
    cuellos_botella = sorted(stage_ratios, key=lambda x: x["ratio_pct"])

    # Ranking productividad por obra
    prod_by_obra = {}
    for oid in ot_ids:
        prod_by_obra.setdefault(ots[oid]["obra"] or "SIN_OBRA", set()).add(oid)
    ranking_productividad = []
    for obra_k, ids in prod_by_obra.items():
        kg = ind.kg_fabricados([p for p in piezas if p.ot_id in ids])
        hh = ind.horas(registros, ot_ids=ids)
        ranking_productividad.append({"obra": obra_k, "kg": kg, "hh": hh, "kg_hh": kg / hh if hh > 0 else 0.0})
    ranking_productividad.sort(key=lambda x: x["kg_hh"], reverse=True)

    # Calidad: las NC formales salen de Gestión de Calidad; los hallazgos, de los controles.
    hall_rows = db.execute(
        """
        SELECT UPPER(TRIM(COALESCE(tipo_hallazgo, ''))),
               UPPER(TRIM(COALESCE(estado_tratamiento, ''))), COALESCE(genero_retrabajo, 0), COALESCE(retrabajo_hs, 0)
        FROM hallazgos_calidad
        """
    ).fetchall()

    nc_abiertas = 0
    nc_cerradas = 0
    hh_perdidas = 0.0
    for tipo_h, estado_t, gen_retr, retr_hs in hall_rows:
        if tipo_h == "NC":
            if estado_t == "CERRADA":
                nc_cerradas += 1
            elif estado_t in ("ABIERTO", "EN PROCESO", ""):
                nc_abiertas += 1
        if int(_to_float(gen_retr, 0)) == 1:
            hh_perdidas += max(0.0, _to_float(retr_hs))

    # Últimos 30 días, como la vista mensual de Gestión de Calidad.
    controles = ind.controles_calidad(db, date.today() - timedelta(days=30), date.today())
    if obra_filter or tipo_filter:
        controles = [
            c for c in controles
            if c[0] in hist or (c[0] is None and not tipo_filter and c[1].lower() == obra_filter.lower())
        ]
    hallazgos = {p: {"NC": 0, "OBS": 0, "OM": 0} for p in ("ARMADO", "SOLDADURA", "PINTURA", "DESPACHO")}
    for _, _, proceso, _, hallazgo, _ in controles:
        if hallazgo:
            hallazgos[proceso][hallazgo] += 1
    total_nc = sum(h["NC"] for h in hallazgos.values())
    retrabajos = sum(1 for c in controles if c[5])
    indice_calidad = (1.0 - total_nc / len(controles)) * 100.0 if controles else None
    hallazgos_por_proceso = [
        (proceso, h["NC"], h["OBS"], h["OM"]) for proceso, h in hallazgos.items() if any(h.values())
    ]

    # Alertas automaticas
    alertas = []
    if plan["cobertura"] > 0 and desvio_avance < -0.5:
        alertas.append(f"ATRASO: real {plan['real']:.1f}% vs programado {plan['plan']:.1f}%")
    if hs_prog_total > hs_prev_total:
        alertas.append("PROGRAMADO > PREVISTO - MALA PLANIFICACION")

    # Productividad semanal: ultima semana completa vs promedio de las 4 anteriores.
    completas = semanas[:-1]
    series_kg_hh = [w["kg_hh"] for w in completas if w["hh"] > 0]
    if len(series_kg_hh) >= 5:
        ult = series_kg_hh[-1]
        prom_4 = sum(series_kg_hh[-5:-1]) / 4.0
        if prom_4 > 0 and ult < prom_4:
            caida = ((prom_4 - ult) / prom_4) * 100.0
            if caida >= 10:
                alertas.append(f"La productividad cayo {caida:.0f}% respecto a la media de las ultimas 4 semanas.")

    if hh_real_total > 0 and hs_prev_total > 0 and hh_real_total > hs_prev_total * 1.15:
        extra_hh = hh_real_total - hs_prev_total
        alertas.append(f"Consumo de HH por encima del previsto (+{extra_hh:.1f} hh).")

    if not alertas:
        alertas.append("Sin desvíos críticos detectados en este corte")

    hs_ganadas, hh_eficiencia = ind.eficiencia_hs(
        piezas, {oid: ots[oid]["hs_previstas"] for oid in ot_ids}, registros
    )

    metrics = {
        "avance_real_pct": avance_real_pct,
        "avance_programado_pct": avance_programado_pct,
        "cobertura_programada_pct": plan["cobertura"],
        "desvio_avance": desvio_avance,
        "desvio_x_obra_prom_pct": desvio_x_obra_prom_pct,
        "ots_atrasadas": ots_atrasadas,
        "hs_prev_total": hs_prev_total,
        "hs_prog_total": hs_prog_total,
        "hh_real_total": hh_real_total,
        "desvio_hs_real_prev": hh_real_total - hs_prev_total,
        "eficiencia_hs_pct": _pct(hs_ganadas, hh_eficiencia),
        "kpi_kg_hh_real": (kg_real_total / hh_real_total) if hh_real_total > 0 else 0.0,
        "kg_total_prev": kg_total_prev,
        "kg_real_total": kg_real_total,
        "kg_desp_total": kg_desp_total,
        "kg_pend_total": kg_pend_total,
        "ritmo_kg_semana": sum(w["kg"] for w in completas[-4:]) / 4.0,
        "nc_abiertas": nc_abiertas,
        "nc_cerradas": nc_cerradas,
        "hallazgos_nc": total_nc,
        "hallazgos_obs": sum(h["OBS"] for h in hallazgos.values()),
        "hallazgos_om": sum(h["OM"] for h in hallazgos.values()),
        "retrabajos": retrabajos,
        "hh_perdidas": hh_perdidas,
        "indice_calidad": indice_calidad,
        "alertas": alertas,
    }

    return {
        "obras": sorted([o for o in obras if o]),
        "tipos": sorted([t for t in tipos if t]),
        "ots": ots,
        "ot_ids": ot_ids,
        "metrics": metrics,
        "weekly_compare": weekly_compare,
        "weekly_trend": weekly_trend,
        "trend_real": trend_real,
        "trend_programado": trend_programado,
        "hallazgos_por_proceso": hallazgos_por_proceso,
        "ot_criticas": ot_criticas,
        "cuellos_botella": cuellos_botella,
        "ranking_productividad": ranking_productividad,
        "desvio_por_obra": desvio_por_obra,
    }


@tablero_ejecutivo_bp.route("/modulo/tablero-ejecutivo")
def tablero_ejecutivo_integral():
    role = str(session.get("user_role") or "").strip().lower()
    if role != "administrador":
        return (
            "<h3 style='font-family:Arial;padding:16px;color:#991b1b;'>Sin permisos para acceder al Tablero Ejecutivo Integral.</h3>",
            403,
        )

    obra = (request.args.get("obra") or "").strip()
    tipo = (request.args.get("tipo") or "").strip()

    db = get_db()
    try:
        data = _fetch_dashboard_data(db, obra, tipo)
    except Exception as e:
        return (
            f"<h3 style='font-family:Arial;padding:16px;color:#991b1b;'>Error al cargar dashboard: {str(e)}</h3>",
            500,
        )
    m = data.get("metrics", {})

    obras_opts = ['<option value="">Todas</option>']
    for item in data.get("obras", []):
        sel = " selected" if obra and item.lower() == obra.lower() else ""
        obras_opts.append(f'<option value="{_e(item)}"{sel}>{_e(item)}</option>')

    tipos_opts = ['<option value="">Todos</option>']
    for item in data.get("tipos", []):
        sel = " selected" if tipo and item.lower() == tipo.lower() else ""
        tipos_opts.append(f'<option value="{_e(item)}"{sel}>{_e(item)}</option>')

    trend_svg = _build_weekly_trend_svg(data.get("trend_real", []), data.get("trend_programado", []))

    nc_items = data.get("hallazgos_por_proceso", [])
    if nc_items:
        nc_html = "".join(
            f"<tr><td>{_e(proc)}</td><td style='text-align:right;font-weight:700;'>{nc}</td>"
            f"<td style='text-align:right;'>{obs}</td><td style='text-align:right;'>{om}</td></tr>"
            for proc, nc, obs, om in nc_items
        )
    else:
        nc_html = "<tr><td colspan='4' style='color:#64748b;'>Sin hallazgos en los últimos 30 días</td></tr>"

    rows_kpi = []
    for row in data.get("weekly_compare", []):
        rows_kpi.append(
            "<tr>"
            f"<td>{_e(row['semana'])}</td>"
            f"<td>{_e(row['obra'])}</td>"
            f"<td>{_e(row['tipo'])}</td>"
            f"<td style='text-align:right'>{_fmt_kg(row['kg'])}</td>"
            f"<td style='text-align:right'>{_fmt_hs(row['hh'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_ratio(row['kg_hh'])}</td>"
            "</tr>"
        )

    if not rows_kpi:
        rows_kpi.append("<tr><td colspan='6' style='color:#9a3412;'>Sin datos de productividad para el filtro actual</td></tr>")

    trend_rows = []
    for row in data.get("weekly_trend", []):
        trend_rows.append(
            "<tr>"
            f"<td>{_e(row['semana'])}</td>"
            f"<td style='text-align:right'>{_fmt_pct(row['avance_pct'])}</td>"
            f"<td style='text-align:right'>{_fmt_kg(row['kg'])}</td>"
            f"<td style='text-align:right'>{_fmt_hs(row['hh'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_ratio(row['kg_hh'])}</td>"
            "</tr>"
        )
    if not trend_rows:
        trend_rows.append("<tr><td colspan='5' style='color:#9a3412;'>Sin tendencia semanal disponible</td></tr>")

    desvio_rows = []
    for row in data.get("desvio_por_obra", [])[:8]:
        desvio_rows.append(
            "<tr>"
            f"<td>{_e(row['obra'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_signed_pct(row['desvio_pct'])}</td>"
            "</tr>"
        )
    if not desvio_rows:
        desvio_rows.append("<tr><td colspan='2' style='color:#9a3412;'>Sin desvíos por obra</td></tr>")

    crit_rows = []
    for row in data.get("ot_criticas", [])[:8]:
        crit_rows.append(
            "<tr>"
            f"<td>{int(row['ot'])}</td>"
            f"<td>{_e(row['obra'])}</td>"
            f"<td>{_e(row['titulo'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_signed_pct(row['desvio_pct'])}</td>"
            "</tr>"
        )
    if not crit_rows:
        crit_rows.append("<tr><td colspan='4' style='color:#9a3412;'>Sin OTs críticas detectadas</td></tr>")

    cuello_rows = []
    for row in data.get("cuellos_botella", [])[:4]:
        cuello_rows.append(
            "<tr>"
            f"<td>{_e(row['proceso'])}</td>"
            f"<td style='text-align:right'>{int(row['ok'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_pct(row['ratio_pct'])}</td>"
            "</tr>"
        )
    if not cuello_rows:
        cuello_rows.append("<tr><td colspan='3' style='color:#9a3412;'>Sin información de procesos</td></tr>")

    ranking_rows = []
    for i, row in enumerate(data.get("ranking_productividad", [])[:8], start=1):
        ranking_rows.append(
            "<tr>"
            f"<td>{i}</td>"
            f"<td>{_e(row['obra'])}</td>"
            f"<td style='text-align:right'>{_fmt_kg(row['kg'])}</td>"
            f"<td style='text-align:right'>{_fmt_hs(row['hh'])}</td>"
            f"<td style='text-align:right;font-weight:800'>{_fmt_ratio(row['kg_hh'])}</td>"
            "</tr>"
        )
    if not ranking_rows:
        ranking_rows.append("<tr><td colspan='5' style='color:#9a3412;'>Sin ranking de productividad</td></tr>")

    alertas_html = "".join(
        f"<span class='alert-chip'>{_e(msg)}</span>" for msg in m.get("alertas", [])
    )

    qs_pdf = urlencode({"obra": obra, "tipo": tipo})
    pdf_href = f"/modulo/tablero-ejecutivo/export.pdf?{qs_pdf}"

    return f"""
    <html>
    <head>
      <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">
      <title>Tablero Ejecutivo Integral</title>
      <style>
        * {{ box-sizing: border-box; }}
        body {{
          margin: 0;
          font-family: 'Segoe UI', Tahoma, Arial, sans-serif;
          background:
            radial-gradient(circle at 12% 8%, rgba(251,146,60,0.22), transparent 34%),
            radial-gradient(circle at 88% 12%, rgba(245,158,11,0.20), transparent 36%),
            linear-gradient(160deg, #fffaf5 0%, #ffedd5 48%, #fed7aa 100%);
          color: #7c2d12;
          padding: 16px;
        }}
        .wrap {{ max-width: 1360px; margin: 0 auto; }}
        .hero {{
          border: 1px solid #fb923c;
          background: linear-gradient(135deg, #fff7ed 0%, #ffedd5 55%, #fed7aa 100%);
          color: #7c2d12;
          border-radius: 16px;
          padding: 18px;
          box-shadow: 0 14px 28px rgba(154,52,18,0.16);
          margin-bottom: 16px;
        }}
        .hero h1 {{ margin: 0 0 8px 0; font-size: 1.65rem; }}
        .hero p {{ margin: 0; color: #9a3412; }}
        .legend {{
          display: grid;
          grid-template-columns: repeat(3, minmax(180px, 1fr));
          gap: 10px;
          margin-top: 12px;
        }}
        .legend .box {{
          border-radius: 10px;
          padding: 10px;
          border: 1px solid #fed7aa;
          font-size: 0.88rem;
          background: #ffffffc8;
        }}
        .previsto {{ background: #fff7ed; }}
        .programado {{ background: #ffedd5; }}
        .real {{ background: #fed7aa; }}

        .toolbar {{
          background: #ffffff;
          border: 1px solid #fed7aa;
          border-radius: 12px;
          padding: 12px;
          display: grid;
          gap: 10px;
          grid-template-columns: 1fr 1fr auto auto;
          align-items: end;
          margin-bottom: 14px;
        }}
        .toolbar label {{ font-size: 0.82rem; font-weight: 700; color: #9a3412; display: block; margin-bottom: 4px; }}
        .toolbar select {{ width: 100%; padding: 9px; border: 1px solid #fed7aa; border-radius: 8px; color: #7c2d12; }}
        .btn {{ padding: 10px 14px; border: 0; border-radius: 8px; cursor: pointer; font-weight: 700; }}
        .btn.primary {{ background: #f97316; color: #fff; }}
        .btn.back {{ background: #9a3412; color: #fff; text-decoration: none; display: inline-flex; align-items: center; }}
        .btn.pdf {{ background: #f59e0b; color: #fff; text-decoration: none; display: inline-flex; align-items: center; }}

        .kpis {{
          display: grid;
          grid-template-columns: repeat(4, minmax(180px, 1fr));
          gap: 10px;
          margin-bottom: 12px;
        }}
        .kpi {{
          background: #fff;
          border: 1px solid #fed7aa;
          border-radius: 12px;
          padding: 12px;
        }}
        .kpi small {{ color: #9a3412; display: block; margin-bottom: 6px; }}
        .kpi b {{ font-size: 1.35rem; }}

        .grid {{
          display: grid;
          gap: 12px;
          grid-template-columns: 1.25fr 1fr;
          margin-bottom: 12px;
        }}
        .card {{ background: #fff; border: 1px solid #fed7aa; border-radius: 12px; padding: 12px; }}
        .card h3 {{ margin: 0 0 10px 0; font-size: 1.03rem; }}

        table {{ width: 100%; border-collapse: collapse; }}
        th, td {{ padding: 8px; border-bottom: 1px solid #fed7aa; text-align: left; font-size: 0.9rem; }}
        th {{ background: #fff7ed; color: #9a3412; }}

        .alerts {{ display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }}
        .alert-chip {{
          display: inline-block;
          background: #fff7ed;
          color: #9a3412;
          border: 1px solid #fdba74;
          border-radius: 999px;
          padding: 7px 11px;
          font-size: 0.82rem;
          font-weight: 700;
        }}

        .section-title {{ margin: 16px 0 8px 0; color: #7c2d12; font-size: 1.05rem; }}

        @media (max-width: 1060px) {{
          .toolbar {{ grid-template-columns: 1fr 1fr; }}
          .kpis {{ grid-template-columns: repeat(2, minmax(180px, 1fr)); }}
          .grid {{ grid-template-columns: 1fr; }}
        }}
        @media (max-width: 680px) {{
          .legend {{ grid-template-columns: 1fr; }}
          .toolbar {{ grid-template-columns: 1fr; }}
          .kpis {{ grid-template-columns: 1fr; }}
          .hero h1 {{ font-size: 1.3rem; }}
        }}
      </style>
    </head>
    <body>
      <div class=\"wrap\">
        <div class=\"hero\">
          <h1>Tablero Ejecutivo Integral</h1>
          <p>Diferenciación operativa: PREVISTO (OT) vs PROGRAMADO (Planificación) vs REAL (Ejecución)</p>
          <div class=\"legend\">
            <div class=\"box previsto\"><b>PREVISTO</b><br>Fuente: módulo OT (kg y hs base).</div>
            <div class=\"box programado\"><b>PROGRAMADO</b><br>Fuente: módulo Programación (fechas y hs planificadas).</div>
            <div class=\"box real\"><b>REAL</b><br>Fuente: Producción, Despacho y Parte semanal.</div>
          </div>
        </div>

                <form class="toolbar" method="get">
          <div>
            <label>Obra</label>
            <select name=\"obra\">{''.join(obras_opts)}</select>
          </div>
          <div>
            <label>Tipo de estructura</label>
            <select name=\"tipo\">{''.join(tipos_opts)}</select>
          </div>
          <button class=\"btn primary\" type=\"submit\">Aplicar filtros</button>
                    <a class="btn pdf" href="{pdf_href}">Exportar PDF</a>
                    <a class="btn back" href="/">Volver</a>
        </form>

        <div class=\"alerts\">{alertas_html}</div>

        <h3 class=\"section-title\">1. Avance y planificación</h3>
        <div class=\"kpis\">
          <div class=\"kpi\"><small>Avance REAL</small><b>{_fmt_pct(m.get('avance_real_pct', 0))}</b><div>ponderado por kg y proceso (OT abiertas)</div></div>
          <div class=\"kpi\"><small>Avance ESPERADO (cronograma)</small><b>{_fmt_pct(m.get('avance_programado_pct', 0))}</b><div>OT programadas: {_fmt_pct(m.get('cobertura_programada_pct', 0))} de los kg</div></div>
          <div class=\"kpi\"><small>Desvío avance (REAL - ESPERADO)</small><b>{_fmt_signed_pct(m.get('desvio_avance', 0))}</b><div>puntos, solo OT programadas</div></div>
          <div class=\"kpi\"><small>Desvio x obra (prom.)</small><b>{_fmt_signed_pct(m.get('desvio_x_obra_prom_pct', 0))}</b><div>promedio de obras</div></div>
          <div class=\"kpi\"><small>OTs atrasadas</small><b>{int(m.get('ots_atrasadas', 0))}</b><div>cantidad</div></div>
        </div>

        <div class=\"card\">
          <h3>Tendencia temporal (kg/semana)</h3>
                    <div style=\"display:flex;gap:12px;align-items:center;margin-bottom:6px;font-size:0.86rem;color:#9a3412;\">
                        <span style=\"display:inline-flex;align-items:center;gap:6px;\"><span style=\"width:20px;height:3px;background:#f59e0b;display:inline-block;\"></span>Programado</span>
                        <span style=\"display:inline-flex;align-items:center;gap:6px;\"><span style=\"width:20px;height:3px;background:#f97316;display:inline-block;\"></span>Real</span>
          </div>
          {trend_svg}
        </div>

        <h3 class=\"section-title\">2. Mano de obra (HS)</h3>
        <div class=\"kpis\">
          <div class=\"kpi\"><small>HS previstas (OT)</small><b>{_fmt_hs(m.get('hs_prev_total', 0))}</b></div>
          <div class=\"kpi\"><small>HS programadas</small><b>{_fmt_hs(m.get('hs_prog_total', 0))}</b></div>
          <div class=\"kpi\"><small>HS reales (parte semanal)</small><b>{_fmt_hs(m.get('hh_real_total', 0))}</b></div>
          <div class=\"kpi\"><small>Desvío HS (REALES - PREVISTAS)</small><b>{_fmt_hs(m.get('desvio_hs_real_prev', 0))}</b></div>
        </div>
        <div class=\"kpis\" style=\"grid-template-columns:repeat(2,minmax(180px,1fr));\">
          <div class=\"kpi\"><small>Eficiencia HS (ganadas / reales)</small><b>{_fmt_pct(m.get('eficiencia_hs_pct', 0))}</b></div>
          <div class=\"kpi\"><small>KG/HH (kg armados / HH reales, acumulado)</small><b>{_fmt_ratio(m.get('kpi_kg_hh_real', 0))}</b></div>
        </div>

        <div class=\"card\">
          <h3>Tabla KPI KG/HH (semana a semana, obra a obra, tipo de estructura)</h3>
          <table>
            <tr>
              <th>Semana</th>
              <th>Obra</th>
              <th>Tipo</th>
              <th style=\"text-align:right;\">KG</th>
              <th style=\"text-align:right;\">HH</th>
              <th style=\"text-align:right;\">KG/HH</th>
            </tr>
            {''.join(rows_kpi)}
          </table>
        </div>

        <h3 class=\"section-title\">3. Producción (KG)</h3>
        <div class=\"kpis\">
          <div class=\"kpi\"><small>KG totales (OT abiertas)</small><b>{_fmt_kg(m.get('kg_total_prev', 0))}</b></div>
          <div class=\"kpi\"><small>KG armados</small><b>{_fmt_kg(m.get('kg_real_total', 0))}</b></div>
          <div class=\"kpi\"><small>KG despachados</small><b>{_fmt_kg(m.get('kg_desp_total', 0))}</b></div>
          <div class=\"kpi\"><small>KG pendientes</small><b>{_fmt_kg(m.get('kg_pend_total', 0))}</b></div>
        </div>
        <div class=\"kpis\" style=\"grid-template-columns:repeat(1,minmax(180px,1fr));\">
          <div class=\"kpi\"><small>Ritmo semanal (4 semanas completas)</small><b>{_fmt_kg(m.get('ritmo_kg_semana', 0))} kg/semana</b></div>
        </div>

                <div class=\"grid\" style=\"margin-top:12px;\">
                    <div class=\"card\">
                        <h3>Avance ganado, KG/semana, HH/semana y KG/HH (la primera fila es la semana en curso)</h3>
                        <table>
                            <tr>
                                <th>Semana</th>
                                <th style=\"text-align:right;\">Avance</th>
                                <th style=\"text-align:right;\">KG/semana</th>
                                <th style=\"text-align:right;\">HH/semana</th>
                                <th style=\"text-align:right;\">KG/HH</th>
                            </tr>
                            {''.join(trend_rows)}
                        </table>
                    </div>
                    <div class=\"card\">
                        <h3>Desvío por obra</h3>
                        <table>
                            <tr><th>Obra</th><th style=\"text-align:right;\">Desvío</th></tr>
                            {''.join(desvio_rows)}
                        </table>
                    </div>
                </div>

                <div class=\"grid\" style=\"margin-top:12px;\">
                    <div class=\"card\">
                        <h3>OTs críticas</h3>
                        <table>
                            <tr><th>OT</th><th>Obra</th><th>Título</th><th style=\"text-align:right;\">Desvío</th></tr>
                            {''.join(crit_rows)}
                        </table>
                    </div>
                    <div class=\"card\">
                        <h3>Cuellos de botella</h3>
                        <table>
                            <tr><th>Proceso</th><th style=\"text-align:right;\">Posiciones OK</th><th style=\"text-align:right;\">Ratio</th></tr>
                            {''.join(cuello_rows)}
                        </table>
                    </div>
                </div>

                <div class=\"card\" style=\"margin-top:12px;\">
                    <h3>Ranking de productividad por obra</h3>
                    <table>
                        <tr><th>#</th><th>Obra</th><th style=\"text-align:right;\">KG</th><th style=\"text-align:right;\">HH</th><th style=\"text-align:right;\">KG/HH</th></tr>
                        {''.join(ranking_rows)}
                    </table>
                </div>

                <h3 class=\"section-title\">4. Calidad</h3>
        <div class=\"grid\">
          <div class=\"card\">
            <div class=\"kpis\" style=\"grid-template-columns:repeat(2,minmax(150px,1fr));\">
              <div class=\"kpi\"><small>NC formales abiertas</small><b>{int(m.get('nc_abiertas', 0))}</b></div>
              <div class=\"kpi\"><small>NC formales cerradas</small><b>{int(m.get('nc_cerradas', 0))}</b></div>
              <div class=\"kpi\"><small>No conforme (30 días)</small><b>{int(m.get('hallazgos_nc', 0))}</b></div>
              <div class=\"kpi\"><small>OBS / Op. mejora (30 días)</small><b>{int(m.get('hallazgos_obs', 0))} / {int(m.get('hallazgos_om', 0))}</b></div>
              <div class=\"kpi\"><small>Retrabajos (30 días)</small><b>{int(m.get('retrabajos', 0))}</b><div>controles re-inspeccionados</div></div>
              <div class=\"kpi\"><small>HH perdidas</small><b>{_fmt_hs(m.get('hh_perdidas', 0))}</b><div>cargadas en las NC</div></div>
              <div class=\"kpi\" style=\"grid-column:1 / -1;\"><small>Índice de calidad</small><b>{_fmt_indice(m.get('indice_calidad'))}</b><div>controles sin No Conforme, últimos 30 días</div></div>
            </div>
          </div>
          <div class=\"card\">
            <h3>Hallazgos por proceso (30 días)</h3>
            <table>
              <tr><th>Proceso</th><th style=\"text-align:right;\">No conforme</th><th style=\"text-align:right;\">OBS</th><th style=\"text-align:right;\">Op. mejora</th></tr>
              {nc_html}
            </table>
          </div>
        </div>

        <h3 class=\"section-title\">5. Eficiencia económica</h3>
                <div class=\"card\" style=\"border-left:4px solid #f97316;\">
                    <p style=\"margin:0;color:#7c2d12;\"><b>Planteado para siguiente etapa:</b> integrar costos de HH, retrabajos, desperdicio y logística para calcular margen operativo real por OT/obra.</p>
        </div>
      </div>
    </body>
    </html>
    """


@tablero_ejecutivo_bp.route("/modulo/tablero-ejecutivo/export.pdf")
def tablero_ejecutivo_export_pdf():
    role = str(session.get("user_role") or "").strip().lower()
    if role != "administrador":
        return (
            "<h3 style='font-family:Arial;padding:16px;color:#991b1b;'>Sin permisos para exportar el Tablero Ejecutivo.</h3>",
            403,
        )

    obra = (request.args.get("obra") or "").strip()
    tipo = (request.args.get("tipo") or "").strip()

    db = get_db()
    data = _fetch_dashboard_data(db, obra, tipo)
    pdf_buffer = _build_pdf_report(data, obra, tipo)

    suffix = []
    if obra:
        suffix.append(obra.replace(" ", "_"))
    if tipo:
        suffix.append(tipo.replace(" ", "_"))
    suf_txt = "_" + "_".join(suffix) if suffix else ""
    filename = f"tablero_ejecutivo_integral{suf_txt}.pdf"

    return send_file(
        pdf_buffer,
        mimetype="application/pdf",
        as_attachment=True,
        download_name=filename,
    )
