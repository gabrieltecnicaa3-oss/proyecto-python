import time

from flask import Blueprint, request
from db_utils import get_db
import indicadores as ind

produccion_bp = Blueprint("produccion", __name__)

# Cache de avance+desglose por OT: evita recalcular en ráfaga de requests.
# Clave: ot_id. Valor: (max_proc_id, avance, total_piezas, conteo, ts, total_kg, avance_kg).
_avance_cache: dict = {}

_AVANCE_CACHE_TTL_SECONDS = 60


def calcular_avance_ot(db, ot_id):
    """Devuelve el % de avance de la OT delegando a _avance_y_desglose_ot,
    que es la misma función que usa el módulo de Producción. Garantiza que
    Reportes, Programación y Producción muestren siempre el mismo número."""
    pct, _, _, _, _ = _avance_y_desglose_ot(db, ot_id)
    return pct




def _persistir_avance_ot(db, ot_id, progreso_calculado, progreso_actual):
    actual = int(progreso_actual or 0)
    nuevo = int(progreso_calculado or 0)
    if actual == nuevo:
        return False
    db.execute(
        "UPDATE ordenes_trabajo SET estado_avance = ? WHERE id = ?",
        (nuevo, ot_id),
    )
    return True


def _avance_y_desglose_ot(db, ot_id):
    """Avance % y desglose de procesos con el cálculo común de `indicadores`.

    Cache en memoria basado en MAX(procesos.id) con vigencia corta.
    """
    # 1. Revisar cache: evita recálculo de requests consecutivos
    try:
        now = time.time()
        max_row = db.execute(
            "SELECT MAX(id) FROM procesos WHERE ot_id=?", (ot_id,)
        ).fetchone()
        max_proc_id = max_row[0] if max_row else None
        cached = _avance_cache.get(ot_id)
        if (
            cached
            and cached[0] == max_proc_id
            and max_proc_id is not None
            and (now - cached[4]) <= _AVANCE_CACHE_TTL_SECONDS
        ):
            total_kg_c = cached[5] if len(cached) > 5 else 0.0
            avance_kg_c = cached[6] if len(cached) > 6 else 0.0
            return cached[1], cached[2], cached[3], total_kg_c, avance_kg_c
    except Exception:
        max_proc_id = None
        now = time.time()

    piezas = ind.cargar_piezas(db, ot_ids=[ot_id])[0]
    conteo = {"ARMADO": 0, "SOLDADURA": 0, "PINTURA": 0, "P/DESPACHO": 0, "DESPACHADAS": 0}
    for pieza in piezas:
        for proceso in ("ARMADO", "SOLDADURA", "PINTURA"):
            if proceso in pieza.aprobados:
                conteo[proceso] += 1
        if "DESPACHO" in pieza.aprobados:
            conteo["P/DESPACHO"] += 1
    despachadas = db.execute(
        "SELECT COUNT(DISTINCT TRIM(posicion)) FROM procesos"
        " WHERE ot_id=? AND COALESCE(eliminado,0)=0 AND TRIM(COALESCE(posicion,''))<>''"
        " AND UPPER(TRIM(COALESCE(proceso,''))) IN ('DESPACHO','P/DESPACHO')"
        " AND UPPER(TRIM(COALESCE(estado_pieza,'')))='DESPACHADO'",
        (ot_id,),
    ).fetchone()
    conteo["DESPACHADAS"] = int(despachadas[0] or 0)

    avance = ind.avance(piezas)
    total_kg = ind.kg_totales(piezas)
    resultado = (int(round(avance)), len(piezas), conteo, total_kg, total_kg * avance / 100.0)
    _avance_cache[ot_id] = (max_proc_id, *resultado[:3], now, *resultado[3:])
    return resultado


@produccion_bp.route("/modulo/produccion")
def produccion():
    db = get_db()
    filtro_obra = (request.args.get("obra") or "").strip()
    filtro_ot_txt = (request.args.get("ot_id") or "").strip()
    filtro_ot_id = int(filtro_ot_txt) if filtro_ot_txt.isdigit() else None

    ots_en_curso = db.execute(
        """
        SELECT id, cliente, obra, titulo, tipo_estructura, fecha_entrega, estado, COALESCE(estado_avance, 0)
        FROM ordenes_trabajo
        WHERE estado != 'Finalizada' AND fecha_cierre IS NULL AND (es_mantenimiento IS NULL OR es_mantenimiento = 0)
        ORDER BY fecha_entrega ASC
        """
    ).fetchall()

    filas_ot = []
    hubo_cambios = False
    for ot_id, cliente, obra, titulo, tipo_estructura, fecha_entrega, estado, estado_avance_actual in ots_en_curso:
        progreso, total_piezas, conteo_procesos, ot_total_kg, ot_avance_kg = _avance_y_desglose_ot(db, ot_id)
        if _persistir_avance_ot(db, ot_id, progreso, estado_avance_actual):
            hubo_cambios = True
        filas_ot.append({
            "ot_id": int(ot_id),
            "cliente": cliente or "",
            "obra": (obra or "").strip(),
            "titulo": titulo or "",
            "tipo_estructura": tipo_estructura or "",
            "fecha_entrega": fecha_entrega or "",
            "estado": estado or "",
            "progreso": int(progreso),
            "total_piezas": int(total_piezas),
            "conteo": conteo_procesos,
            "total_kg": float(ot_total_kg or 0.0),
            "avance_kg": float(ot_avance_kg or 0.0),
        })

    if hubo_cambios:
        db.commit()

    obras_disponibles = sorted({f["obra"] for f in filas_ot if f["obra"]})
    ots_disponibles = sorted(filas_ot, key=lambda x: x["ot_id"], reverse=True)

    filas_filtradas = []
    for fila in filas_ot:
        if filtro_obra and fila["obra"] != filtro_obra:
            continue
        if filtro_ot_id and fila["ot_id"] != filtro_ot_id:
            continue
        filas_filtradas.append(fila)

    avance_visible_pct = 0
    avance_visible_kg_total = sum(max(0.0, float(f["total_kg"] or 0.0)) for f in filas_filtradas)
    if avance_visible_kg_total > 0:
        avance_visible_kg = sum(
            max(0.0, float(f["avance_kg"] or 0.0))
            for f in filas_filtradas
        )
        avance_visible_pct = round((avance_visible_kg / avance_visible_kg_total) * 100)
    elif filas_filtradas:
        avance_visible_pct = round(sum(float(f["progreso"] or 0) for f in filas_filtradas) / len(filas_filtradas))
    avance_visible_pct = max(0, min(100, avance_visible_pct))

    resumen_obra = {}
    for fila in filas_filtradas:
        obra_key = fila["obra"] or "Sin obra"
        if obra_key not in resumen_obra:
            resumen_obra[obra_key] = {
                "ots": 0,
                "total_kg": 0.0,
                "avance_kg": 0.0,
            }
        resumen_obra[obra_key]["ots"] += 1
        resumen_obra[obra_key]["total_kg"] += fila["total_kg"]
        resumen_obra[obra_key]["avance_kg"] += fila["avance_kg"]

    opciones_obra = '<option value="">Todas las obras</option>'
    for obra in obras_disponibles:
        sel = "selected" if obra == filtro_obra else ""
        opciones_obra += f'<option value="{obra}" {sel}>{obra}</option>'

    opciones_ot = '<option value="">Todas las OT</option>'
    for fila in ots_disponibles:
        sel = "selected" if filtro_ot_id and int(fila["ot_id"]) == int(filtro_ot_id) else ""
        opciones_ot += f'<option value="{fila["ot_id"]}" {sel}>OT {fila["ot_id"]} - {fila["obra"] or "(sin obra)"}</option>'

    html = """
    <html>
    <head>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
    * { box-sizing: border-box; }
    body { font-family: Arial; padding: 14px; background: #fff7ed; margin: 0; color: #431407; }
    h2 { color: #9a3412; border-bottom: 3px solid #f97316; padding-bottom: 10px; margin: 0; }
    .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 14px; gap: 10px; flex-wrap: wrap; }
    .btn { display: inline-block; background: #f97316; color: white; padding: 10px 15px;
           text-decoration: none; border-radius: 6px; font-weight: bold; }
    .btn:hover { background: #ea580c; }
    .panel { background: #fff; border: 1px solid #fed7aa; border-radius: 10px; padding: 12px; margin-bottom: 12px; }
    .filters { display: grid; grid-template-columns: repeat(3, minmax(180px, 1fr)); gap: 10px; align-items: end; }
    .filters label { font-size: 13px; font-weight: 700; color: #9a3412; display: block; margin-bottom: 4px; }
    .filters select { width: 100%; padding: 9px; border: 1px solid #fdba74; border-radius: 6px; background: #fffaf5; }
    .btn-filter { border: none; cursor: pointer; height: 40px; }
    .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 10px; margin: 10px 0 0 0; }
    .kpi { background: #fff7ed; border: 1px solid #fdba74; border-radius: 8px; padding: 10px; }
    .kpi .t { color: #9a3412; font-size: 12px; }
    .kpi .v { color: #7c2d12; font-weight: 700; font-size: 24px; }
    .obra-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); gap: 10px; }
    .obra-card { background: #fffaf5; border: 1px solid #fed7aa; border-left: 4px solid #f97316; border-radius: 8px; padding: 10px; }
    .obra-card .nombre { font-weight: 700; color: #9a3412; }
    .obra-card .avance { font-size: 22px; font-weight: 700; color: #ea580c; }
    .table-wrap { width: 100%; overflow-x: auto; border-radius: 8px; -webkit-overflow-scrolling: touch; }
    table { width: 100%; min-width: 1080px; border-collapse: collapse; background: white; box-shadow: 0 2px 8px rgba(0,0,0,0.08); table-layout: fixed; }
    th, td { padding: 10px; border-bottom: 1px solid #fed7aa; text-align: left; }
    th { background: #f97316; color: white; font-weight: 600; }
    .th-proc { font-size: 16px; }
    .td-proc { font-size: 16px; font-weight: 400; }
    .td-proc .chip { font-size: 14px; display: inline-flex; align-items: center; justify-content: center; white-space: nowrap; max-width: 100%; }
    .th-id, .td-id { width: 72px; }
    .th-cliente, .td-cliente { width: 180px; }
    .th-obra, .td-obra { width: 200px; }
    .th-titulo, .td-titulo { width: 220px; }
    .th-tipo, .td-tipo { width: 130px; max-width: 130px; }
    .th-fecha, .td-fecha { width: 130px; }
    .th-avance, .td-avance { width: 150px; }
    .td-text-ellipsis { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    tr:hover { background: #fff7ed; }
    .progress { width: 100%; height: 20px; background: #ffedd5; border-radius: 10px; overflow: hidden; border: 1px solid #fdba74; }
    .progress-bar { height: 100%; background: linear-gradient(90deg, #f97316, #fb923c); text-align: center;
                    color: white; font-size: 12px; line-height: 20px; font-weight: 700; }
    .desglose { display: flex; gap: 6px; flex-wrap: wrap; }
    .chip { font-size: 11px; border-radius: 999px; padding: 3px 8px; background: #fff7ed; border: 1px solid #fdba74; color: #9a3412; }
    .sin-datos { text-align: center; padding: 30px; color: #9a3412; }
    .nota { margin: 0 0 12px 0; color: #7c2d12; font-size: 13px; }
    @media (max-width: 1200px) {
        table { min-width: 940px; }
        .th-proc, .td-proc { font-size: 14px; }
        .td-proc .chip { font-size: 12px; }
    }
    @media (max-width: 900px) {
        .filters { grid-template-columns: 1fr; }
        .header { flex-direction: column; align-items: stretch; }
        .header .btn { text-align: center; }
        table { min-width: 820px; table-layout: auto; }
        .th-cliente, .td-cliente,
        .th-titulo, .td-titulo,
        .th-tipo, .td-tipo,
        .th-fecha, .td-fecha {
            display: none;
        }
    }
    @media (max-width: 640px) {
        body { padding: 10px; }
        .panel { padding: 10px; }
        table { min-width: 820px; }
        th, td { padding: 8px 6px; }
        .th-avance, .td-avance { width: 120px; }
        .th-proc, .td-proc { font-size: 13px; }
        .td-proc .chip { font-size: 11px; padding: 2px 6px; }
    }
    </style>
    </head>
    <body>
    <div class="header">
        <h2>🏭 Control de Producción</h2>
        <a href="/" class="btn">⬅️ Volver</a>
    </div>
    <p class="nota">% Avance por OT ponderado por KG. Pintadas: armado 70, soldadura 10, pintura 15, despacho 5. Galvanizadas o sin pintura: 70 / 25 / 5. Insertos: armado 95, despacho 5.</p>
    """

    html += f"""
    <div class="panel">
        <form method="get" action="/modulo/produccion" class="filters">
            <div>
                <label>Filtrar por obra</label>
                <select name="obra">
                    {opciones_obra}
                </select>
            </div>
            <div>
                <label>Filtrar por OT</label>
                <select name="ot_id">
                    {opciones_ot}
                </select>
            </div>
            <button type="submit" class="btn btn-filter">Aplicar filtros</button>
        </form>
        <div class="kpis">
            <div class="kpi"><div class="t">OT visibles</div><div class="v">{len(filas_filtradas)}</div></div>
            <div class="kpi"><div class="t">Obras visibles</div><div class="v">{len(resumen_obra)}</div></div>
            <div class="kpi"><div class="t">Avance OT visible</div><div class="v">{avance_visible_pct}%</div><div style="font-size:12px;color:#7c2d12;">Ponderado por KG</div></div>
        </div>
    </div>
    """

    if resumen_obra:
        html += '<div class="panel"><h3 style="margin:0 0 10px 0;color:#9a3412;">Desglose por obra</h3><div class="obra-grid">'
        for obra_key in sorted(resumen_obra.keys()):
            data = resumen_obra[obra_key]
            avance_obra = round(data['avance_kg'] / data['total_kg'] * 100) if data['total_kg'] > 0 else 0
            avance_obra = max(0, min(100, avance_obra))
            html += f"""
            <div class="obra-card">
                <div class="nombre">{obra_key}</div>
                <div class="avance">{avance_obra}%</div>
                <div style="font-size:12px;color:#7c2d12;">Avance ponderado por KG ({data['ots']} OT)</div>
            </div>
            """
        html += "</div></div>"

    if len(filas_filtradas) == 0:
        html += "<div class='sin-datos'>✅ No hay órdenes en curso. ¡Todas finalizadas!</div>"
    else:
        html += """
        <div class="table-wrap">
        <table>
            <tr>
                <th class="th-id">ID</th>
                <th class="th-cliente">Cliente</th>
                <th class="th-obra">Obra</th>
                <th class="th-titulo">Título</th>
                <th class="th-tipo">Tipo de Estructura</th>
                <th class="th-avance">% Avance</th>
                <th class="th-proc" style="text-align:center;">Pzas</th>
                <th class="th-proc" style="text-align:center;">Armado</th>
                <th class="th-proc" style="text-align:center;">Soldadura</th>
                <th class="th-proc" style="text-align:center;">Pintura</th>
                <th class="th-proc" style="text-align:center;">P/Desp</th>
                <th class="th-proc" style="text-align:center;">% P/Desp</th>
                <th class="th-proc" style="text-align:center;">Despachado</th>
                <th class="th-fecha">Fecha Entrega</th>
            </tr>
        """

        for fila in filas_filtradas:
            ot_id = fila["ot_id"]
            progreso = fila["progreso"]
            total_piezas = fila["total_piezas"]
            conteo = fila["conteo"]
            p_despacho = int(conteo.get("P/DESPACHO", 0) or 0)
            p_despacho_pct = int(round((p_despacho / total_piezas) * 100, 0)) if total_piezas > 0 else 0
            def _chip_proceso(count, total):
                if total == 0:
                    return '<span class="chip">-</span>'
                color = '#dcfce7' if count == total else ('#fff7ed' if count > 0 else '#f1f5f9')
                border = '#86efac' if count == total else ('#fdba74' if count > 0 else '#cbd5e1')
                text_color = '#166534' if count == total else ('#9a3412' if count > 0 else '#64748b')
                return f'<span class="chip" style="background:{color};border-color:{border};color:{text_color};">{count}/{total}</span>'

            html += f"""
            <tr>
                <td class="td-id">{ot_id}</td>
                <td class="td-cliente td-text-ellipsis" title="{fila['cliente']}">{fila['cliente']}</td>
                <td class="td-obra td-text-ellipsis" title="{fila['obra']}">{fila['obra']}</td>
                <td class="td-titulo td-text-ellipsis" title="{fila['titulo']}">{fila['titulo']}</td>
                <td class="td-tipo td-text-ellipsis" title="{fila['tipo_estructura']}">{fila['tipo_estructura']}</td>
                <td class="td-avance">
                    <div class="progress">
                        <div class="progress-bar" style="width: {progreso}%">{progreso}%</div>
                    </div>
                </td>
                <td class="td-proc" style="text-align:center;"><span class="chip">{total_piezas}</span></td>
                <td class="td-proc" style="text-align:center;">{_chip_proceso(conteo['ARMADO'], total_piezas)}</td>
                <td class="td-proc" style="text-align:center;">{_chip_proceso(conteo['SOLDADURA'], total_piezas)}</td>
                <td class="td-proc" style="text-align:center;">{_chip_proceso(conteo['PINTURA'], total_piezas)}</td>
                <td class="td-proc" style="text-align:center;">{_chip_proceso(conteo['P/DESPACHO'], total_piezas)}</td>
                <td class="td-proc" style="text-align:center;"><span class="chip">{p_despacho_pct}%</span></td>
                <td class="td-proc" style="text-align:center;">{_chip_proceso(conteo['DESPACHADAS'], total_piezas)}</td>
                <td class="td-fecha">{fila['fecha_entrega']}</td>
            </tr>
            """

        html += "</table></div>"

    html += """
    </body>
    </html>
    """
    return html
