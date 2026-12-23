"""
Módulo Económico — Costos previstos vs reales agrupados por Obra
KPIs: $/kg · Margen · Desvíos por rubro · Avance físico vs económico
"""
import html as html_lib
from flask import Blueprint, current_app, g, redirect, request

import economia as eco
from db_utils import get_db

economico_bp = Blueprint("economico", __name__)
_E = html_lib.escape

# ─────────────────────────────────────────────────────────────────────────────
# SCHEMA
# ─────────────────────────────────────────────────────────────────────────────

def _ensure_schema(db):
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_presupuesto (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id INTEGER NOT NULL UNIQUE,
        mat_previsto         REAL DEFAULT 0,
        pintura_previsto     REAL DEFAULT 0,
        fletes_previsto      REAL DEFAULT 0,
        subcontratos_previsto REAL DEFAULT 0,
        mo_previsto          REAL DEFAULT 0,
        consumibles_previsto REAL DEFAULT 0,
        ingenieria_previsto  REAL DEFAULT 0,
        gastos_gen_previsto  REAL DEFAULT 0,
        impuestos_previsto   REAL DEFAULT 0,
        beneficio_previsto   REAL DEFAULT 0,
        updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )""")
    try:
        db.execute("ALTER TABLE economico_presupuesto ADD COLUMN fletes_previsto REAL DEFAULT 0")
    except Exception:
        pass
    try:
        db.execute("ALTER TABLE economico_presupuesto ADD COLUMN subcontratos_previsto REAL DEFAULT 0")
    except Exception:
        pass
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_costos_reales (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id             INTEGER NOT NULL UNIQUE,
        mat_real          REAL DEFAULT 0,
        pintura_real      REAL DEFAULT 0,
        subcontratos_real REAL DEFAULT 0,
        updated_at        DATETIME DEFAULT CURRENT_TIMESTAMP
    )""")
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_config (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        precio_hora_mo   REAL DEFAULT 0,
        precio_hora_cons REAL DEFAULT 0,
        pct_gastos_gen   REAL DEFAULT 5.0,
        pct_impuestos    REAL DEFAULT 3.0,
        updated_at       DATETIME DEFAULT CURRENT_TIMESTAMP
    )""")
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_config_obra (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        obra             VARCHAR(255) NOT NULL UNIQUE,
        precio_hora_mo   REAL,
        precio_hora_cons REAL,
        pct_gastos_gen   REAL,
        pct_impuestos    REAL,
        updated_at       DATETIME DEFAULT CURRENT_TIMESTAMP
    )""")
    if not db.execute("SELECT id FROM economico_config LIMIT 1").fetchone():
        db.execute("INSERT INTO economico_config (precio_hora_mo,precio_hora_cons,pct_gastos_gen,pct_impuestos) VALUES (0,0,5.0,3.0)")
    try:
        db.execute("ALTER TABLE economico_costos_reales ADD COLUMN ingenieria_real REAL DEFAULT 0")
    except Exception:
        pass
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_costos_reales_mensual (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        ot_id      INTEGER NOT NULL,
        mes        VARCHAR(7)   NOT NULL,
        concepto   VARCHAR(100) NOT NULL,
        monto      REAL         DEFAULT 0,
        updated_at DATETIME     DEFAULT CURRENT_TIMESTAMP
    )""")
    # Migración única: mover datos del sistema anterior (fila única por OT) a la nueva tabla mensual
    try:
        import datetime as _dt
        _mes_hoy = _dt.date.today().strftime("%Y-%m")
        _old_rows = db.execute(
            "SELECT ot_id,mat_real,pintura_real,subcontratos_real,COALESCE(ingenieria_real,0) "
            "FROM economico_costos_reales "
            "WHERE (mat_real>0 OR pintura_real>0 OR subcontratos_real>0 OR COALESCE(ingenieria_real,0)>0)"
        ).fetchall()
        for _r in _old_rows:
            _oid, _mat, _pint, _sub, _ing = _r
            _ya = db.execute("SELECT COUNT(*) FROM economico_costos_reales_mensual WHERE ot_id=?", (_oid,)).fetchone()[0]
            if _ya == 0:
                for _conc, _val in [("Materiales",_mat),("Pintura",_pint),("Subcontratos",_sub),("Ingeniería",_ing)]:
                    if float(_val or 0) > 0:
                        db.execute("INSERT INTO economico_costos_reales_mensual(ot_id,mes,concepto,monto) VALUES(?,?,?,?)",
                                   (_oid, _mes_hoy, _conc, float(_val)))
    except Exception:
        pass
    db.execute("""
    CREATE TABLE IF NOT EXISTS economico_gastos_fijos (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        mes       VARCHAR(7)   NOT NULL,
        concepto  VARCHAR(255) NOT NULL,
        monto     REAL         DEFAULT 0,
        updated_at DATETIME   DEFAULT CURRENT_TIMESTAMP
    )""")
    db.commit()
    # Cierre económico independiente del cierre de producción
    try:
        db.execute("ALTER TABLE ordenes_trabajo ADD COLUMN fecha_cierre_economico DATETIME DEFAULT NULL")
        db.commit()
    except Exception:
        pass


# ─────────────────────────────────────────────────────────────────────────────
# CONFIG HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def _get_global_config(db):
    row = db.execute("SELECT precio_hora_mo,precio_hora_cons,pct_gastos_gen,pct_impuestos FROM economico_config LIMIT 1").fetchone()
    return {
        "precio_hora_mo":   float(row[0] or 0)   if row else 0.0,
        "precio_hora_cons": float(row[1] or 0)   if row else 0.0,
        "pct_gastos_gen":   float(row[2] or 5.0) if row else 5.0,
        "pct_impuestos":    float(row[3] or 3.0) if row else 3.0,
    }


def _get_config_obra(db, obra):
    """Config para la obra; cae al global si no hay override."""
    gcfg = _get_global_config(db)
    row = db.execute(
        "SELECT precio_hora_mo,precio_hora_cons,pct_gastos_gen,pct_impuestos FROM economico_config_obra WHERE obra=?",
        (obra,),
    ).fetchone()
    if not row:
        return dict(gcfg)
    return {
        "precio_hora_mo":   float(row[0]) if row[0] is not None else gcfg["precio_hora_mo"],
        "precio_hora_cons": float(row[1]) if row[1] is not None else gcfg["precio_hora_cons"],
        "pct_gastos_gen":   float(row[2]) if row[2] is not None else gcfg["pct_gastos_gen"],
        "pct_impuestos":    float(row[3]) if row[3] is not None else gcfg["pct_impuestos"],
    }


def _save_config_obra(db, obra, pmo, pcons, pimp):
    ex = db.execute("SELECT id FROM economico_config_obra WHERE obra=?", (obra,)).fetchone()
    if ex:
        db.execute("""UPDATE economico_config_obra
            SET precio_hora_mo=?,precio_hora_cons=?,pct_impuestos=?,updated_at=CURRENT_TIMESTAMP
            WHERE obra=?""", (pmo, pcons, pimp, obra))
    else:
        db.execute("INSERT INTO economico_config_obra(obra,precio_hora_mo,precio_hora_cons,pct_impuestos) VALUES(?,?,?,?)",
                   (obra, pmo, pcons, pimp))
    db.commit()


# ─────────────────────────────────────────────────────────────────────────────
# CALC ECONÓMICO
# ─────────────────────────────────────────────────────────────────────────────

def _datos(db):
    """Datos económicos de todas las OT; se calculan una vez por request."""
    if "economia" not in g:
        g.economia = eco.cargar(db, lambda obra: _get_config_obra(db, obra))
    return g.economia


# ─────────────────────────────────────────────────────────────────────────────
# FORMATTING
# ─────────────────────────────────────────────────────────────────────────────

def _m(v):
    try:
        return f"$ {float(v or 0):,.0f}".replace(",","X").replace(".",",").replace("X",".")
    except Exception:
        return "$ 0"

def _pct(v):
    try: return f"{float(v or 0):.1f}%"
    except Exception: return "0.0%"

def _cm(m):
    if float(m or 0)>=10: return "#166534"
    if float(m or 0)>=0:  return "#92400e"
    return "#991b1b"

def _cd(d):
    return "#991b1b" if float(d or 0)>0 else "#166534"

def _mg(v):
    return "s/d" if v is None else _pct(v)

def _idx(v):
    return "s/d" if v is None else f"{v:.2f}"

def _doble(res, tipo):
    """Margen con lo gastado a hoy y, debajo, el proyectado al cierre."""
    hoy, proy = res[f"margen_{tipo}_hoy"], res[f"margen_{tipo}"]
    return (f'<div style="font-weight:800;white-space:nowrap;color:{_cm(hoy)};">{_mg(hoy)}'
            f' <span style="font-size:11px;font-weight:600;color:#6b7280;">hoy</span></div>'
            f'<div style="font-size:12px;font-weight:600;white-space:nowrap;color:{_cm(proy)};">{_mg(proy)}'
            f' <span style="font-size:11px;color:#6b7280;">proy.</span></div>')

def _desvio(real, base):
    dif = real - base
    flecha = "▲" if dif > 0.5 else ("▼" if dif < -0.5 else "–")
    pct = f" · {abs(dif / base * 100):.1f}%" if base else ""
    color = _cd(dif) if abs(dif) > 0.5 else "#6b7280"
    return f'<td style="text-align:right;font-weight:700;color:{color};">{flecha} {_m(abs(dif))}{pct}</td>'

def _fila_desvio(nombre, previsto, a_fecha, real, proyectado, estilo=""):
    return (f'<tr style="{estilo}"><td style="font-weight:600;">{_E(nombre)}</td>'
            f'<td style="text-align:right;">{_m(previsto)}</td>'
            f'<td style="text-align:right;">{_m(a_fecha)}</td>'
            f'<td style="text-align:right;">{_m(real)}</td>{_desvio(real, a_fecha)}'
            f'<td style="text-align:right;">{_m(proyectado)}</td>{_desvio(proyectado, previsto)}</tr>')

def _color_indice(v):
    if v is None:
        return "#94a3b8"
    return "#16a34a" if v >= 0.95 else ("#f59e0b" if v >= 0.8 else "#dc2626")

def _tarjetas_evm(ev):
    """Preguntas clave del EVM: (pregunta, emoji, valor, lectura, detalle, color)."""
    spi, cpi, vac, bac = ev["spi"], ev["cpi"], ev["vac"], ev["bac"]
    emoji = lambda v: "⚪" if v is None else ("✅" if v >= 0.95 else ("⚠️" if v >= 0.8 else "🔴"))
    c_vac = "#16a34a" if vac >= 0 else ("#f59e0b" if vac >= -bac * 0.05 else "#dc2626")
    return [
        ("¿Vamos según lo previsto?", emoji(spi), f"SPI = {_idx(spi)}",
         "Sin programación" if spi is None else
         ("En tiempo" if spi >= 0.95 else ("Leve retraso" if spi >= 0.8 else "Retraso significativo")),
         f"OT programadas: cubren {ev['cobertura_spi']:.0f}% del presupuesto", _color_indice(spi)),
        ("¿La mano de obra rinde lo previsto?", emoji(cpi), f"CPI = {_idx(cpi)}",
         "Sin horas cargadas" if cpi is None else
         ("Costo controlado" if cpi >= 0.95 else ("Sobrecosto leve" if cpi >= 0.8 else "Sobrecosto importante")),
         f"MO y consumibles: ganado {_m(ev['ev_mo'])} vs gastado {_m(ev['ac_mo'])}", _color_indice(cpi)),
        ("¿Terminaremos dentro del presupuesto?", "✅" if vac >= 0 else ("⚠️" if vac >= -bac * 0.05 else "🔴"),
         f"EAC = {_m(ev['eac'])}", f"{'Superávit' if vac >= 0 else 'Déficit'} {_m(abs(vac))}",
         f"BAC {_m(bac)} (costo directo)", c_vac),
    ]

def _js_linea_hoy(indice, hoy):
    """Plugin de Chart.js para la Curva S: línea del día y puntos de PV, EV y AC."""
    return (
        "{id:'lineaHoy',afterDatasetsDraw(chart){"
        f"const i={indice},m=chart.getDatasetMeta(0);if(!m.data[i])return;"
        "const x=m.data[i].x,c=chart.ctx,{top,bottom}=chart.chartArea;c.save();"
        "c.beginPath();c.moveTo(x,top);c.lineTo(x,bottom);c.lineWidth=2;c.strokeStyle='#111827';"
        "c.setLineDash([5,3]);c.stroke();c.setLineDash([]);"
        "chart.data.datasets.slice(0,3).forEach((d,k)=>{const p=chart.getDatasetMeta(k).data[i];"
        "if(!p||d.data[i]==null)return;c.beginPath();c.arc(x,p.y,5,0,2*Math.PI);c.fillStyle=d.borderColor;c.fill();});"
        "c.font='bold 11px system-ui';c.fillStyle='#111827';c.textAlign=x>chart.width-90?'right':'left';"
        f"c.fillText('HOY {hoy:%d/%m}',x+(c.textAlign==='right'?-6:6),top+12);"
        "c.restore();}}"
    )

def _estado_hoy(ev, hoy):
    """Franja con dónde está la obra hoy, debajo de la Curva S."""
    def parte(nombre, valor, color):
        return (f'<span><b style="color:{color};">{nombre} {_m(valor)}</b> '
                f'<span style="color:#6b7280;">({_pct(valor / ev["bac"] * 100 if ev["bac"] else 0)} del presupuesto)</span></span>')
    return (
        '<div style="margin-top:8px;padding:8px 12px;border:1px solid #e5e7eb;border-left:4px solid #111827;'
        'border-radius:6px;font-size:.8rem;display:flex;flex-wrap:wrap;gap:14px;">'
        f'<b>Hoy {hoy:%d/%m/%Y}:</b>{parte("Planificado", ev["pv"], "#6366f1")}'
        f'{parte("Ganado", ev["ev"], "#0891b2")}{parte("Gastado", ev["ac"], "#dc2626")}</div>'
    )

_THEAD_RUBROS = (
    '<thead><tr><th>Rubro</th><th style="text-align:right;">Previsto</th>'
    '<th style="text-align:right;">Previsto a la fecha</th><th style="text-align:right;">Real</th>'
    '<th style="text-align:right;">Real vs a la fecha</th><th style="text-align:right;">Proyectado al cierre</th>'
    '<th style="text-align:right;">Desvío al cierre</th></tr></thead>'
)

def _filas_rubros(res, por_desvio=False):
    """Filas de los rubros directos; con `por_desvio`, primero el mayor desvío al cierre."""
    rubros = list(eco.RUBROS)
    if por_desvio:
        rubros.sort(key=lambda rubro: -abs(res["proy"][rubro[0]] - res["p"][rubro[0]]))
    return "".join(
        _fila_desvio(nombre, res["p"][c], res["plan"][c], res["r"][c], res["proy"][c]) for c, nombre in rubros
    )

def _tabla_desvios(res):
    """Desvío por rubro (contra lo previsto a la fecha y al cierre) y resultado proyectado."""
    p, r, proy, plan = res["p"], res["r"], res["proy"], res["plan"]
    filas = _filas_rubros(res) + _fila_desvio("COSTO DIRECTO", p["cd"], plan["cd"], r["cd"], proy["cd"],
                                              "background:#e0e7ff;font-weight:700;")
    pv, imp = p["pv"], p["imp"]
    pv_h, imp_h, estr_h = res["pv_hoy"], res["imp_hoy"], res["estructura_hoy"]
    resultado = [
        ("Precio de venta", p["pv"], pv_h, pv),
        ("Impuestos (previstos sobre la venta)", p["imp"], imp_h, imp),
        ("Costo directo", p["cd"], r["cd"], proy["cd"]),
        ("Margen de obra", pv - imp - p["cd"], pv_h - imp_h - r["cd"], pv - imp - proy["cd"]),
        ("Gastos generales / estructura asignada", p["gg"], estr_h, res["estructura"]),
        ("Margen neto", p["ben"], pv_h - imp_h - r["cd"] - estr_h, pv - imp - proy["cd"] - res["estructura"]),
    ]
    celda = lambda valor, sin_venta: f'<td style="text-align:right;">{"s/d" if sin_venta else _m(valor)}</td>'
    filas_res = "".join(
        f'<tr{" style=font-weight:700;background:#f1f5f9;" if n.startswith("Margen") else ""}>'
        f'<td>{n}</td>{celda(previsto, False)}'
        f'{celda(hoy, r["cd"] <= 0 or (n.startswith("Margen") and pv_h <= 0))}'
        f'{celda(proyectado, n.startswith("Margen") and pv <= 0)}</tr>'
        for n, previsto, hoy, proyectado in resultado
    )
    return (
        '<div style="overflow-x:auto;"><table>' + _THEAD_RUBROS + f'<tbody>{filas}</tbody></table></div>'
        '<div style="overflow-x:auto;"><table style="margin-top:12px;"><thead><tr><th>Resultado</th>'
        '<th style="text-align:right;">Presupuesto</th><th style="text-align:right;">Gastado a hoy</th>'
        '<th style="text-align:right;">Proyectado al cierre</th>'
        f'</tr></thead><tbody>{filas_res}</tbody></table></div>'
        '<div style="padding:8px 12px;font-size:.73rem;color:#6b7280;">Costos sin impuestos. '
        'Gastado a hoy: lo cargado hasta ahora (solo OT con gastos). '
        'Proyectado: compras = el mayor entre real y previsto; mano de obra y consumibles = real + lo '
        'previsto para el avance que falta; OT fabricada al 100% o cerrada económicamente = real.</div>'
    )

def _pb(pct, color="#3b82f6", h=10):
    w = min(max(float(pct or 0),0),100)
    return (f'<div style="background:#e5e7eb;border-radius:999px;height:{h}px;width:100%;">'
            f'<div style="background:{color};border-radius:999px;height:{h}px;width:{w:.1f}%;"></div>'
            f'</div><span style="font-size:10px;color:#6b7280;">{w:.1f}%</span>')

def _fv(v):
    f = float(v or 0)
    return f"{f:.2f}" if f else ""

_CSS_COMMON = """*{box-sizing:border-box;}body{font-family:system-ui,sans-serif;background:#f1f5f9;margin:0;padding:0;}
.hdr{background:linear-gradient(135deg,#6366f1,#8b5cf6);color:#fff;padding:16px 22px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;}
.hdr h1{margin:0;font-size:1.1rem;}.hdr a{color:#fff;text-decoration:none;font-size:.8rem;background:rgba(255,255,255,.2);padding:5px 10px;border-radius:6px;}
.hdr a:hover{background:rgba(255,255,255,.35);}
.body{padding:18px;display:flex;flex-direction:column;gap:16px;}
.card{background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);overflow:hidden;}
.ct{background:#f8fafc;border-bottom:1px solid #e5e7eb;padding:11px 16px;font-weight:700;font-size:.88rem;color:#1e293b;}
.cb{padding:16px;}
.two{display:grid;grid-template-columns:1fr 1fr;gap:16px;}
@media(max-width:680px){.two{grid-template-columns:1fr;}}
.fg{margin-bottom:12px;}label{font-size:.78rem;font-weight:600;color:#374151;display:block;margin-bottom:2px;}
input[type=number]{width:100%;padding:7px 9px;border:1px solid #d1d5db;border-radius:5px;font-size:.88rem;}
input[type=number]:focus{outline:none;border-color:#6366f1;}
.btn{border:none;padding:8px 16px;border-radius:6px;font-size:.85rem;cursor:pointer;font-weight:700;}
.rv{background:#f8fafc;border:1px solid #e5e7eb;border-radius:5px;padding:7px 9px;font-size:.88rem;font-weight:600;color:#374151;}
table{width:100%;border-collapse:collapse;font-size:.84rem;}
th{background:#6366f1;color:#fff;padding:8px 10px;text-align:left;font-size:.78rem;white-space:nowrap;}
td{padding:7px 10px;border-bottom:1px solid #f1f5f9;vertical-align:middle;}
tr:last-child td{border-bottom:none;}
.auto{font-size:.68rem;background:#dbeafe;color:#1d4ed8;padding:1px 5px;border-radius:3px;margin-left:3px;}
.ok{background:#dcfce7;color:#166534;border:1px solid #86efac;border-radius:6px;padding:8px 12px;font-size:.88rem;}
.er{background:#fee2e2;color:#991b1b;border:1px solid #fca5a5;border-radius:6px;padding:8px 12px;font-size:.88rem;}"""


# ─────────────────────────────────────────────────────────────────────────────
# RUTA: CONFIG GLOBAL
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/config", methods=["GET", "POST"])
def economico_config():
  db = get_db()
  _ensure_schema(db)
  mensaje = error = ""
  if request.method == "POST":
    try:
      db.execute(
        "UPDATE economico_config SET precio_hora_mo=?,precio_hora_cons=?,pct_impuestos=?,updated_at=CURRENT_TIMESTAMP",
        (
          float(request.form.get("precio_hora_mo") or 0),
          float(request.form.get("precio_hora_cons") or 0),
          float(request.form.get("pct_impuestos") or 3),
        ),
      )
      db.commit()
      mensaje = "Config global guardada."
    except Exception as exc:
      error = str(exc)
  cfg = _get_global_config(db)
  return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Config Global</title>
<style>{_CSS_COMMON}
.card{{max-width:480px;margin:auto;}}.card .cb{{padding:20px;}}
.hint{{font-size:.73rem;color:#9ca3af;margin-top:2px;}}
</style></head><body>
<a href="/modulo/economico" style="display:inline-block;margin:16px;color:#6366f1;text-decoration:none;font-size:.88rem;font-weight:600;">← Volver al módulo</a>
<div class="card"><div class="ct">⚙️ Tasas globales por defecto</div><div class="cb">
<p style="font-size:.82rem;color:#6b7280;margin-bottom:16px;">Aplican a todas las obras sin configuración propia.</p>
{"<div class='ok'>" + _E(mensaje) + "</div><br>" if mensaje else ""}
{"<div class='er'>" + _E(error) + "</div><br>" if error else ""}
<form method="post">
<div class="fg"><label>$/HH — Mano de Obra</label>
  <input type="number" name="precio_hora_mo" step="0.01" min="0" value="{cfg['precio_hora_mo']}">
  <p class="hint">MO real = HH × este valor</p></div>
<div class="fg"><label>$/HH — Consumibles</label>
  <input type="number" name="precio_hora_cons" step="0.01" min="0" value="{cfg['precio_hora_cons']}"></div>
<div class="fg"><label>% Impuestos (ya no se usa: los costos van sin impuestos y el margen resta los previstos)</label>
  <input type="number" name="pct_impuestos" step="0.01" min="0" max="100" value="{cfg['pct_impuestos']}"></div>
<button type="submit" class="btn" style="background:#6366f1;color:#fff;">Guardar config global</button>
</form></div></div></body></html>"""


# ─────────────────────────────────────────────────────────────────────────────
# RUTA: DASHBOARD (agrupado por obra)
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico", methods=["GET", "POST"])
def economico_dashboard():
    db = get_db(); _ensure_schema(db)
    mensaje = error = ""

    if request.method == "POST":
        obra_cfg = (request.form.get("obra_cfg") or "").strip()
        if obra_cfg:
            try:
                _save_config_obra(db, obra_cfg,
                    float(request.form.get("precio_hora_mo") or 0),
                    float(request.form.get("precio_hora_cons") or 0),
                    float(request.form.get("pct_impuestos") or 3))
                mensaje = f"Tasas de '{obra_cfg}' guardadas."
            except Exception as exc: error = str(exc)

    vista = (request.args.get("vista") or "activas").strip()
    if vista == "cerradas":
        _fce_where = "WHERE fecha_cierre_economico IS NOT NULL"
    elif vista == "todas":
        _fce_where = ""
    else:
        vista = "activas"
        _fce_where = "WHERE fecha_cierre_economico IS NULL"
    ots = db.execute(
        f"SELECT id,cliente,obra,titulo,tipo_estructura,fecha_cierre_economico "
        f"FROM ordenes_trabajo {_fce_where} ORDER BY obra,id"
    ).fetchall()

    obras_dict = {}
    for ot_id, cliente, obra, titulo, tipo, fce in ots:
        k = str(obra or "Sin obra").strip()
        if k not in obras_dict:
            obras_dict[k] = {"cliente": cliente or "", "ots": []}
        obras_dict[k]["ots"].append({"id": ot_id, "titulo": titulo, "tipo": tipo, "fce": fce})

    tipo_stats = {}
    obras_html = ""

    for obra_key in sorted(obras_dict.keys()):
        info = obras_dict[obra_key]
        cfg  = _get_config_obra(db, obra_key)
        ots_data = []
        for oi in info["ots"]:
            d = _datos(db)["ots"][oi["id"]]
            ots_data.append(d)
            tipo_stats.setdefault(str(oi["tipo"] or "Sin tipo"), []).append(d)

        agg = eco.resumen(ots_data)
        mg = agg["margen_neto"]
        mc  = _cm(mg)
        af  = agg["avf"]; ae = agg["ave"]
        ac  = "#991b1b" if ae>af+5 else ("#166534" if ae<=af else "#92400e")

        badges = " ".join(
            (f'<a href="/modulo/economico/ot/{d["ot_id"]}" style="font-size:.73rem;background:#fee2e2;color:#991b1b;padding:2px 7px;border-radius:999px;text-decoration:none;font-weight:600;">🔒 OT {d["ot_id"]}</a>'
             if d.get("fce") else
             f'<a href="/modulo/economico/ot/{d["ot_id"]}" style="font-size:.73rem;background:#e0e7ff;color:#4338ca;padding:2px 7px;border-radius:999px;text-decoration:none;font-weight:600;">OT {d["ot_id"]}</a>')
            for d in ots_data)

        obras_html += f"""
<div class="card" style="margin-bottom:14px;">
  <div style="background:linear-gradient(90deg,#f1f5f9,#e8edf5);padding:13px 18px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;border-bottom:1px solid #e5e7eb;">
    <div>
      <span style="font-weight:800;font-size:.98rem;color:#1e293b;">🏗 {_E(obra_key)}</span>
      <span style="font-size:.76rem;color:#64748b;margin-left:8px;">{_E(info['cliente'])}</span>
      <div style="margin-top:5px;display:flex;flex-wrap:wrap;gap:4px;">{badges}</div>
    </div>
    <a href="/modulo/economico/obra/{_E(obra_key)}" style="font-size:.8rem;background:#6366f1;color:#fff;padding:6px 13px;border-radius:7px;text-decoration:none;font-weight:700;white-space:nowrap;">Ver detalle →</a>
  </div>
  <div style="padding:12px 18px;display:flex;flex-wrap:wrap;gap:16px;align-items:center;border-bottom:1px solid #f1f5f9;">
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">KG</div><div style="font-weight:700;">{agg['kg']:,.0f}</div></div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">PV PREVISTO</div><div style="font-weight:700;color:#6366f1;">{_m(agg['p']['pv'])}</div></div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">COSTO EJECUTADO</div><div style="font-weight:700;">{_m(agg['r']['cd'])}</div></div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">COSTO PROYECTADO</div><div style="font-weight:700;">{_m(agg['proy']['cd'])}</div></div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">MARGEN DE OBRA</div>{_doble(agg, "obra")}</div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">MARGEN NETO</div>{_doble(agg, "neto")}</div>
    <div><div style="font-size:.68rem;color:#9ca3af;font-weight:700;">$/KG REAL</div><div style="font-weight:700;">{_m(agg['r']['cd']/agg['kg'] if agg['kg']>0 else 0)}</div></div>
    <div style="flex:1;min-width:200px;">
      <div style="font-size:.68rem;color:#9ca3af;font-weight:700;margin-bottom:4px;">AV. FÍSICO / ECONÓMICO</div>
      <div style="display:flex;align-items:center;gap:7px;margin-bottom:3px;">
        <span style="font-size:.7rem;color:#3b82f6;width:72px;">Físico</span>{_pb(af,"#3b82f6",7)}
      </div>
      <div style="display:flex;align-items:center;gap:7px;">
        <span style="font-size:.7rem;color:{ac};width:72px;">Económico</span>{_pb(ae,ac,7)}
      </div>
    </div>
  </div>
  <form method="post" style="padding:10px 18px;background:#fafafa;display:flex;flex-wrap:wrap;align-items:flex-end;gap:10px;">
    <input type="hidden" name="obra_cfg" value="{_E(obra_key)}">
    <div><label style="font-size:.7rem;font-weight:700;color:#374151;display:block;margin-bottom:2px;">$/HH Mano de Obra</label>
      <input type="number" name="precio_hora_mo" step="0.01" min="0" value="{_fv(cfg['precio_hora_mo'])}" style="width:115px;padding:5px 8px;border:1px solid #d1d5db;border-radius:5px;font-size:.83rem;"></div>
    <div><label style="font-size:.7rem;font-weight:700;color:#374151;display:block;margin-bottom:2px;">$/HH Consumibles</label>
      <input type="number" name="precio_hora_cons" step="0.01" min="0" value="{_fv(cfg['precio_hora_cons'])}" style="width:115px;padding:5px 8px;border:1px solid #d1d5db;border-radius:5px;font-size:.83rem;"></div>
    <div><label style="font-size:.7rem;font-weight:700;color:#374151;display:block;margin-bottom:2px;">% Impuestos (sin uso)</label>
      <input type="number" name="pct_impuestos" step="0.01" min="0" max="100" value="{_fv(cfg['pct_impuestos'])}" style="width:85px;padding:5px 8px;border:1px solid #d1d5db;border-radius:5px;font-size:.83rem;"></div>
    <button type="submit" class="btn" style="background:#0891b2;color:#fff;font-size:.8rem;padding:6px 12px;">💾 Guardar tasas</button>
  </form>
</div>"""

    _ta = ("background:#6366f1;color:#fff;" if vista == "activas" else "background:#e0e7ff;color:#4338ca;")
    _tc = ("background:#991b1b;color:#fff;" if vista == "cerradas" else "background:#fee2e2;color:#991b1b;")
    _tt = ("background:#374151;color:#fff;" if vista == "todas" else "background:#f1f5f9;color:#374151;")
    _tabs_html = (
        f'<div style="display:flex;gap:8px;margin-bottom:14px;flex-wrap:wrap;">'
        f'<a href="/modulo/economico?vista=activas" style="font-size:.82rem;padding:5px 14px;border-radius:20px;text-decoration:none;font-weight:700;{_ta}">🟢 Activas</a>'
        f'<a href="/modulo/economico?vista=cerradas" style="font-size:.82rem;padding:5px 14px;border-radius:20px;text-decoration:none;font-weight:700;{_tc}">🔒 Cerradas económicamente</a>'
        f'<a href="/modulo/economico?vista=todas" style="font-size:.82rem;padding:5px 14px;border-radius:20px;text-decoration:none;font-weight:700;{_tt}">📋 Todas</a>'
        f'</div>'
    )
    tipo_cards = "".join(
        f'<div style="background:#fff;border-radius:9px;box-shadow:0 1px 6px rgba(0,0,0,.06);padding:14px 16px;flex:1;min-width:160px;">'
        f'<div style="font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;">{_E(tl)}</div>'
        f'<div style="font-size:.7rem;color:#9ca3af;margin-bottom:7px;">{len(grupo)} OTs · {ts["kg"]:,.0f} kg</div>'
        f'<div style="display:flex;gap:12px;">'
        f'<div><div style="font-size:.66rem;color:#9ca3af;">$/kg Real</div><div style="font-weight:700;">{_m(ts["r"]["cd"]/ts["kg"] if ts["kg"]>0 else 0)}</div></div>'
        f'<div><div style="font-size:.66rem;color:#9ca3af;">Margen neto</div>{_doble(ts, "neto")}</div>'
        f'</div></div>'
        for tl, grupo in sorted(tipo_stats.items()) for ts in [eco.resumen(grupo)])

    msg = (f'<div class="ok" style="margin-bottom:12px;">{_E(mensaje)}</div>' if mensaje else "")
    err = (f'<div class="er" style="margin-bottom:12px;">{_E(error)}</div>' if error else "")

    return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Módulo Económico</title>
<style>{_CSS_COMMON}</style></head><body>
<div class="hdr">
  <div><h1>💰 Módulo Económico</h1>
    <div style="font-size:.76rem;opacity:.8;margin-top:2px;">Agrupado por obra · KPIs · Costos previstos vs reales</div></div>
  <div style="display:flex;gap:7px;flex-wrap:wrap;">
    <a href="/modulo/economico/dashboard-ejecutivo" style="background:#fff;color:#6366f1;font-weight:700;">📊 Dashboard Ejecutivo</a>
    <a href="/modulo/economico/flujo-caja" style="background:#fef3c7;color:#92400e;font-weight:700;">💹 Flujo de Caja</a>
    <a href="/modulo/economico/gastos-fijos" style="background:#fef3c7;color:#92400e;font-weight:700;">🏭 Gastos Fijos</a>
    <a href="/modulo/economico/config">⚙️ Config global</a>
    <a href="/">← Inicio</a>
  </div>
</div>
<div class="body">
  {msg}{err}
  {_tabs_html}
  {"<div style='display:flex;flex-wrap:wrap;gap:10px;margin-bottom:6px;'>" + tipo_cards + "</div>" if tipo_cards else ""}
  {obras_html if obras_html else "<p style='color:#9ca3af;'>Sin órdenes de trabajo.</p>"}
</div></body></html>"""


# ─────────────────────────────────────────────────────────────────────────────
# RUTA: DETALLE OBRA
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/obra/<path:obra_nombre>", methods=["GET", "POST"])
def economico_obra(obra_nombre):
    db = get_db(); _ensure_schema(db)
    obra_nombre = obra_nombre.strip()
    mensaje = error = ""
    try:
        if request.method == "POST" and (request.form.get("accion") or "") == "config_obra":
            try:
                _save_config_obra(db, obra_nombre,
                    float(request.form.get("precio_hora_mo") or 0),
                    float(request.form.get("precio_hora_cons") or 0),
                    float(request.form.get("pct_impuestos") or 3))
                mensaje = "Tasas actualizadas."
            except Exception as exc:
                error = str(exc)

        cfg = _get_config_obra(db, obra_nombre)
        datos = _datos(db)
        ots_data = [o for o in datos["ots"].values() if o["obra"] == obra_nombre.strip()]
        ots_data.sort(key=lambda o: o["ot_id"])
        if not ots_data:
            return f"<p>Sin OTs para <b>{_E(obra_nombre)}</b>.</p><a href='/modulo/economico'>← Volver</a>", 404

        cliente = ots_data[0]["cliente"]
        agg = eco.resumen(ots_data)
        mg_obra, mg = agg["margen_obra"], agg["margen_neto"]
        mc = _cm(mg)
        af = agg["avf"]
        ae = agg["ave"]
        ac = "#991b1b" if ae > af + 5 else ("#166534" if ae <= af else "#92400e")

        ots_filas = ""
        for d in ots_data:
            pv = d["p"]["pv"]
            ot_res = eco.resumen([d])
            ac_ot = "#991b1b" if ot_res["ave"] > d["avf"] + 5 else "#166534"
            _fce_badge_obra = ('<span style="font-size:.65rem;background:#fee2e2;color:#991b1b;padding:1px 5px;border-radius:999px;margin-left:4px;">🔒</span>' if d.get("fce") else '')
            _eco_btn = (
                f'<form method="post" action="/modulo/economico/ot/{d["ot_id"]}/reabrir-economico" style="margin:0;display:inline;">'
                f'<button type="submit" style="font-size:.7rem;padding:2px 7px;background:#fef3c7;color:#92400e;border:none;border-radius:4px;cursor:pointer;">🔓 Reabrir</button></form>'
            ) if d.get("fce") else (
                f'<form method="post" action="/modulo/economico/ot/{d["ot_id"]}/cerrar-economico" style="margin:0;display:inline;">'
                f'<button type="submit" style="font-size:.7rem;padding:2px 7px;background:#fee2e2;color:#991b1b;border:none;border-radius:4px;cursor:pointer;">🔒 Cerrar</button></form>'
            )
            ots_filas += f"""<tr>
              <td><a href="/modulo/economico/ot/{d['ot_id']}" style="font-weight:700;color:#6366f1;text-decoration:none;">OT {d['ot_id']}</a>{_fce_badge_obra}</td>
              <td style="font-size:.78rem;">{_E(d['titulo'])}</td>
              <td><span style="font-size:.7rem;background:#ede9fe;color:#5b21b6;padding:1px 6px;border-radius:999px;">{_E(d['tipo'])}</span></td>
              <td style="text-align:right;">{d['kg']:,.1f}</td>
              <td style="text-align:right;">{d['hh']:,.1f}</td>
              <td style="text-align:right;color:#6366f1;font-weight:600;">{_m(pv)}</td>
              <td style="text-align:right;">{_m(d['r']['cd'])}</td>
              <td style="text-align:right;">{_m(d['proy']['cd'])}</td>
              <td style="text-align:right;">{_doble(ot_res, "obra")}</td>
              <td style="text-align:right;">{_doble(ot_res, "neto")}</td>
              <td>{_pb(d['avf'], '#3b82f6', 7)}</td>
              <td style="color:{ac_ot};font-size:.8rem;">{_pct(ot_res['ave'])}</td>
              <td style="white-space:nowrap;"><a href="/modulo/economico/ot/{d['ot_id']}" style="font-size:.75rem;padding:3px 8px;background:#6366f1;color:#fff;border-radius:5px;text-decoration:none;">Editar</a> {_eco_btn}</td>
            </tr>"""
        ots_filas += f"""<tr style="background:#f1f5f9;font-weight:700;">
          <td colspan="3">TOTAL OBRA</td>
          <td style="text-align:right;">{agg['kg']:,.1f}</td><td style="text-align:right;">{agg['hh']:,.1f}</td>
          <td style="text-align:right;color:#6366f1;">{_m(agg['p']['pv'])}</td>
          <td style="text-align:right;">{_m(agg['r']['cd'])}</td>
          <td style="text-align:right;">{_m(agg['proy']['cd'])}</td>
          <td style="text-align:right;">{_doble(agg, "obra")}</td>
          <td style="text-align:right;">{_doble(agg, "neto")}</td>
          <td>{_pb(af,'#3b82f6',7)}</td><td style="color:{ac};">{_pct(ae)}</td><td></td>
        </tr>"""

        msg = (f'<div class="ok" style="margin-bottom:12px;">{_E(mensaje)}</div>' if mensaje else "")

        return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Económico {_E(obra_nombre)}</title>
<style>{_CSS_COMMON}</style></head><body>
<div class="hdr">
  <div><h1>💰 {_E(obra_nombre)} <span style="font-size:.82rem;opacity:.8;">— {_E(cliente)}</span></h1>
    <div style="font-size:.73rem;opacity:.75;margin-top:2px;">{len(ots_data)} OTs · {agg['kg']:,.1f} kg · {agg['hh']:,.1f} HH</div></div>
  <div style="display:flex;gap:6px;flex-wrap:wrap;">
    <a href="/modulo/economico">← Módulo</a><a href="/">Inicio</a></div>
</div>
<div class="body">
  {msg}
  <div class="card"><div class="ct">⚙️ Tasas de esta obra</div><div class="cb">
    <form method="post" style="display:flex;flex-wrap:wrap;gap:14px;align-items:flex-end;">
      <input type="hidden" name="accion" value="config_obra">
      <div style="min-width:130px;"><label>$/HH Mano de Obra</label>
        <input type="number" name="precio_hora_mo" step="0.01" min="0" value="{_fv(cfg['precio_hora_mo'])}"></div>
      <div style="min-width:130px;"><label>$/HH Consumibles</label>
        <input type="number" name="precio_hora_cons" step="0.01" min="0" value="{_fv(cfg['precio_hora_cons'])}"></div>
      <div style="min-width:110px;"><label>% Impuestos (sin uso)</label>
        <input type="number" name="pct_impuestos" step="0.01" min="0" max="100" value="{_fv(cfg['pct_impuestos'])}"></div>
      <button type="submit" class="btn" style="background:#0891b2;color:#fff;">💾 Guardar</button>
    </form>
  </div></div>
  <div class="card"><div class="ct">📊 KPIs consolidados</div><div class="cb" style="display:flex;flex-wrap:wrap;gap:14px;">
    <div style="flex:1;min-width:120px;border-top:3px solid #6366f1;padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">PRECIO VENTA PREV.</div>
      <div style="font-size:1.1rem;font-weight:800;color:#6366f1;">{_m(agg['p']['pv'])}</div></div>
    <div style="flex:1;min-width:120px;border-top:3px solid #1e293b;padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">COSTO EJECUTADO</div>
      <div style="font-size:1.1rem;font-weight:800;color:#1e293b;">{_m(agg['r']['cd'])}</div>
      <div style="font-size:.7rem;color:#9ca3af;">directo, sin impuestos</div></div>
    <div style="flex:1;min-width:120px;border-top:3px solid #b45309;padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">COSTO PROYECTADO</div>
      <div style="font-size:1.1rem;font-weight:800;color:#b45309;">{_m(agg['proy']['cd'])}</div>
      <div style="font-size:.7rem;color:#9ca3af;">prev: {_m(agg['p']['cd'])}</div></div>
    <div style="flex:1;min-width:100px;border-top:3px solid {_cm(mg_obra)};padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">MARGEN DE OBRA</div>
      <div style="font-size:1.1rem;">{_doble(agg, "obra")}</div>
      <div style="font-size:.7rem;color:#9ca3af;">sin estructura</div></div>
    <div style="flex:1;min-width:100px;border-top:3px solid {mc};padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">MARGEN NETO</div>
      <div style="font-size:1.1rem;">{_doble(agg, "neto")}</div>
      <div style="font-size:.7rem;color:#9ca3af;">estructura hoy {_m(agg['estructura_hoy'])} · proy. {_m(agg['estructura'])}</div></div>
    <div style="flex:1;min-width:100px;border-top:3px solid #10b981;padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;">$/KG REAL</div>
      <div style="font-size:1.1rem;font-weight:800;color:#10b981;">{_m(agg['r']['cd']/agg['kg'] if agg['kg']>0 else 0)}</div>
      <div style="font-size:.7rem;color:#9ca3af;">venta: {_m(agg['p']['pv']/agg['kg'] if agg['kg']>0 else 0)}</div></div>
    <div style="flex:2;min-width:220px;border-top:3px solid #e5e7eb;padding-top:8px;">
      <div style="font-size:.66rem;color:#9ca3af;font-weight:700;margin-bottom:5px;">AVANCE FÍSICO vs ECONÓMICO</div>
      <div style="display:flex;align-items:center;gap:7px;margin-bottom:4px;">
        <span style="font-size:.7rem;color:#3b82f6;width:72px;">Físico</span>{_pb(af,'#3b82f6',10)}</div>
      <div style="display:flex;align-items:center;gap:7px;">
        <span style="font-size:.7rem;color:{ac};width:72px;">Económico</span>{_pb(ae,ac,10)}</div>
    </div>
  </div></div>
  <div class="card"><div class="ct">📋 Órdenes de Trabajo</div>
    <div style="overflow-x:auto;"><table>
      <thead><tr><th>OT</th><th>Título</th><th>Tipo</th><th>Kg</th><th>HH</th>
        <th>PV Prev.</th><th>Costo ejecutado</th><th>Costo proyectado</th><th>Margen obra</th><th>Margen neto</th><th>Av.Físico</th><th>Av.Econ.</th><th></th></tr></thead>
      <tbody>{ots_filas}</tbody>
    </table></div>
  </div>
  <div class="card"><div class="ct">📉 Desvíos por rubro — Consolidado obra</div>
    {_tabla_desvios(agg)}
  </div>
</div></body></html>"""
    except Exception:
        current_app.logger.exception("Error en economico_obra para %s", obra_nombre)
        return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Error Económico</title>
<style>{{body {{font-family: Arial, sans-serif; background:#f8fafc; margin:0; padding:24px;}} .box {{max-width:720px; margin:0 auto; background:#fff; border:1px solid #e5e7eb; border-radius:12px; padding:24px 20px;}} h1 {{font-size:2rem; margin:0 0 12px; color:#1f2937;}} p {{color:#4b5563; line-height:1.5;}} a {{display:inline-block; margin-top:12px; padding:10px 14px; background:#2563eb; color:#fff; text-decoration:none; border-radius:8px;}}}}</style></head><body>
<div class="box">
  <h1>Ocurrió un error en la vista económica</h1>
  <p>No se pudo completar la pantalla de la obra <b>{_E(obra_nombre)}</b> por un dato incompleto o inconsistente.</p>
  <p>Se registró el error interno para corregirlo. Podés volver al módulo económico.</p>
  <a href="/modulo/economico">← Volver al módulo</a>
</div>
</body></html>""", 500

# ─────────────────────────────────────────────────────────────────────────────
# RUTA: DETALLE OT
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
# RUTA: DETALLE OT
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/ot/<int:ot_id>", methods=["GET", "POST"])
def economico_ot(ot_id):
    db = get_db(); _ensure_schema(db)
    ot = db.execute("SELECT id,cliente,obra,titulo,tipo_estructura,estado,COALESCE(es_mantenimiento,0),fecha_cierre_economico FROM ordenes_trabajo WHERE id=?", (ot_id,)).fetchone()
    if not ot:
        return "OT no encontrada", 404
    _, cliente, obra, titulo, tipo, estado, es_mantenimiento, fce = ot
    obra = str(obra or "").strip() or "Sin obra"
    cfg  = _get_config_obra(db, obra)
    mensaje = (request.args.get("mensaje") or "").strip()
    error = ""

    if request.method == "POST":
        accion = (request.form.get("accion") or "").strip()
        try:
            if accion == "guardar_presupuesto":
                vals = [float(request.form.get(c) or 0) for c in
                        ["mat_previsto","pintura_previsto","fletes_previsto","subcontratos_previsto","mo_previsto","consumibles_previsto",
                         "ingenieria_previsto","gastos_gen_previsto","impuestos_previsto","beneficio_previsto"]]
                ex = db.execute("SELECT id FROM economico_presupuesto WHERE ot_id=?", (ot_id,)).fetchone()
                if ex:
                    db.execute("""UPDATE economico_presupuesto SET
                        mat_previsto=?,pintura_previsto=?,fletes_previsto=?,subcontratos_previsto=?,mo_previsto=?,consumibles_previsto=?,
                        ingenieria_previsto=?,gastos_gen_previsto=?,impuestos_previsto=?,beneficio_previsto=?,
                        updated_at=CURRENT_TIMESTAMP WHERE ot_id=?""", (*vals, ot_id))
                else:
                    db.execute("""INSERT INTO economico_presupuesto
                        (ot_id,mat_previsto,pintura_previsto,fletes_previsto,subcontratos_previsto,mo_previsto,consumibles_previsto,
                         ingenieria_previsto,gastos_gen_previsto,impuestos_previsto,beneficio_previsto)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (ot_id, *vals))
                db.commit(); mensaje = "Presupuesto guardado."
            elif accion == "agregar_costo_mensual":
                mes_c    = (request.form.get("mes") or "").strip()
                concepto = (request.form.get("concepto") or "").strip()
                monto_c  = float(request.form.get("monto") or 0)
                if not mes_c or not concepto or monto_c <= 0:
                    error = "Completá mes, concepto y monto mayor a 0."
                else:
                    db.execute(
                        "INSERT INTO economico_costos_reales_mensual(ot_id,mes,concepto,monto) VALUES(?,?,?,?)",
                        (ot_id, mes_c, concepto, monto_c))
                    db.commit(); mensaje = f"Costo agregado: {concepto} {mes_c}."
            elif accion == "eliminar_costo_mensual":
                costo_id = int(request.form.get("costo_id") or 0)
                db.execute("DELETE FROM economico_costos_reales_mensual WHERE id=? AND ot_id=?", (costo_id, ot_id))
                db.commit(); mensaje = "Entrada eliminada."
            elif accion == "config_obra":
                _save_config_obra(db, obra,
                    float(request.form.get("precio_hora_mo") or 0),
                    float(request.form.get("precio_hora_cons") or 0),
                    float(request.form.get("pct_impuestos") or 3))
                cfg = _get_config_obra(db, obra); mensaje = "Tasas actualizadas."
        except Exception as exc: error = str(exc)

    data = _datos(db)["ots"][ot_id]
    p, r = data["p"], data["r"]
    avf = data["avf"]
    res = eco.resumen([data])
    ave = res["ave"]
    mg_obra, mg = res["margen_obra"], res["margen_neto"]
    mc = _cm(mg)
    ac = "#991b1b" if ave>avf+5 else ("#166534" if ave<=avf else "#92400e")

    def _kc(t,v,s="",c="#6366f1"):
        return (f'<div style="background:#fff;border-radius:8px;box-shadow:0 1px 5px rgba(0,0,0,.06);'
                f'padding:12px 14px;flex:1;min-width:120px;border-top:3px solid {c};">'
                f'<div style="font-size:.66rem;color:#9ca3af;font-weight:700;text-transform:uppercase;">{t}</div>'
                f'<div style="font-size:1rem;font-weight:800;color:{c};margin:4px 0 1px;">{v}</div>'
                f'<div style="font-size:.7rem;color:#9ca3af;">{s}</div></div>')

    kpi_html = (
        _kc("Venta $/kg", _m(p["pv"]/data["kg"] if data["kg"]>0 else 0), f"{data['kg']:,.1f} kg") +
        _kc("Costo $/kg real",  _m(r["cd"]/data["kg"] if data["kg"]>0 else 0), "", "#1e293b") +
        _kc("Margen Prev.", _pct(p["ben"]/p["pv"]*100 if p["pv"]>0 else 0), _m(p["ben"]), "#3b82f6") +
        _kc("Margen de obra", _doble(res, "obra"), "sin estructura", _cm(mg_obra)) +
        _kc("Margen neto",  _doble(res, "neto"), f"PV {_m(p['pv'])}", mc) +
        _kc("Av.Físico", _pct(avf), "ponderado por kg", "#10b981") +
        _kc("Av.Econ.", _pct(ave), "gasto/presup. directo", ac))

    msg = (f'<div class="ok" style="margin-bottom:12px;">{_E(mensaje)}</div>' if mensaje else "")
    err = (f'<div class="er" style="margin-bottom:12px;">{_E(error)}</div>' if error else "")

    import datetime as _dt_ec
    _mes_actual = _dt_ec.date.today().strftime("%Y-%m")
    _cr_rows = db.execute(
        "SELECT id,mes,concepto,monto FROM economico_costos_reales_mensual "
        "WHERE ot_id=? ORDER BY mes DESC, concepto", (ot_id,)).fetchall()
    if _cr_rows:
        _hist_filas = "".join(
            f'<tr><td>{r[1]}</td><td>{_E(r[2])}</td>'
            f'<td style="text-align:right;">{_m(r[3])}</td>'
            f'<td><form method="post" style="margin:0;">'
            f'<input type="hidden" name="accion" value="eliminar_costo_mensual">'
            f'<input type="hidden" name="costo_id" value="{r[0]}">'
            f'<button type="submit" style="background:none;border:none;color:#991b1b;cursor:pointer;" '
            f'onclick="return confirm(\'Eliminar esta entrada?\');">&#128465;</button>'
            f'</form></td></tr>'
            for r in _cr_rows
        )
        _historial_html = (
            '<div style="font-size:.76rem;font-weight:700;color:#374151;margin-bottom:6px;'
            'border-bottom:1px solid #e5e7eb;padding-bottom:4px;">Historial de cargas</div>'
            '<div style="overflow-x:auto;"><table style="font-size:.8rem;width:100%;">'
            '<thead><tr><th>Mes</th><th>Concepto</th>'
            '<th style="text-align:right;">Monto</th><th></th></tr></thead>'
            f'<tbody>{_hist_filas}</tbody></table></div>'
        )
    else:
        _historial_html = '<div style="color:#9ca3af;font-size:.8rem;">Sin entradas cargadas aún.</div>'

    if fce:
        _fce_badge_ot = '<span style="font-size:.8rem;background:#fee2e2;color:#991b1b;padding:3px 10px;border-radius:20px;font-weight:700;">🔒 Cerrada económicamente</span>'
        _fce_btn_ot = (f'<form method="post" action="/modulo/economico/ot/{ot_id}/reabrir-economico" style="margin:0;display:inline;">'
                       f'<button type="submit" style="font-size:.8rem;padding:5px 13px;background:#fef3c7;color:#92400e;border:none;border-radius:6px;cursor:pointer;font-weight:700;">🔓 Reabrir</button></form>')
    else:
        _fce_badge_ot = '<span style="font-size:.8rem;background:#dcfce7;color:#166534;padding:3px 10px;border-radius:20px;font-weight:700;">🟢 Abierta económicamente</span>'
        _fce_btn_ot = (f'<form method="post" action="/modulo/economico/ot/{ot_id}/cerrar-economico" style="margin:0;display:inline;">'
                       f'<button type="submit" style="font-size:.8rem;padding:5px 13px;background:#fee2e2;color:#991b1b;border:none;border-radius:6px;cursor:pointer;font-weight:700;">🔒 Cerrar económico</button></form>')

    return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Económico OT {ot_id}</title>
<style>{_CSS_COMMON}</style></head><body>
<div class="hdr">
  <div><h1>💰 OT {ot_id} — {_E(obra)} / {_E(cliente or '')}</h1>
    <div style="font-size:.7rem;opacity:.8;margin-top:2px;">{_E(titulo or '')} · {_E(tipo or 'Sin tipo')}</div>
    <div style="margin-top:6px;display:flex;gap:8px;align-items:center;flex-wrap:wrap;">{_fce_badge_ot} {_fce_btn_ot}</div></div>
  <div style="display:flex;gap:6px;flex-wrap:wrap;">
    <a href="/modulo/economico/obra/{_E(obra)}">← {_E(obra)}</a>
    <a href="/modulo/economico">Módulo</a></div>
</div>
<div class="body">
  {msg}{err}
  <div class="card"><div class="ct">📊 KPIs · {data['kg']:,.1f} kg · {data['hh']:,.1f} HH</div><div class="cb">
    <div style="display:flex;flex-wrap:wrap;gap:10px;margin-bottom:12px;">{kpi_html}</div>
    <div style="display:flex;align-items:center;gap:7px;margin-bottom:3px;">
      <span style="font-size:.7rem;color:#3b82f6;width:72px;">Físico</span>{_pb(avf,'#3b82f6',10)}</div>
    <div style="display:flex;align-items:center;gap:7px;">
      <span style="font-size:.7rem;color:{ac};width:72px;">Económico</span>{_pb(ave,ac,10)}</div>
  </div></div>
  <div class="card"><div class="ct">⚙️ Tasas de la obra {_E(obra)} <span style="font-size:.72rem;font-weight:400;color:#6b7280;">(aplica a todas las OTs de esta obra)</span></div><div class="cb">
    <form method="post" style="display:flex;flex-wrap:wrap;gap:12px;align-items:flex-end;">
      <input type="hidden" name="accion" value="config_obra">
      <div style="min-width:120px;"><label>$/HH Mano de Obra</label>
        <input type="number" name="precio_hora_mo" step="0.01" min="0" value="{_fv(cfg['precio_hora_mo'])}"></div>
      <div style="min-width:120px;"><label>$/HH Consumibles</label>
        <input type="number" name="precio_hora_cons" step="0.01" min="0" value="{_fv(cfg['precio_hora_cons'])}"></div>
      <div style="min-width:100px;"><label>% Impuestos (sin uso)</label>
        <input type="number" name="pct_impuestos" step="0.01" min="0" max="100" value="{_fv(cfg['pct_impuestos'])}"></div>
      <button type="submit" class="btn" style="background:#0891b2;color:#fff;">💾 Guardar tasas</button>
    </form>
  </div></div>
  <div class="two">
    <div class="card"><div class="ct">📋 Costos Previstos</div><div class="cb">
      <form method="post">
        <input type="hidden" name="accion" value="guardar_presupuesto">
        <div style="font-size:.72rem;font-weight:700;color:#374151;margin-bottom:8px;padding-bottom:4px;border-bottom:1px solid #e5e7eb;">1 - PRESUPUESTO / PREVISTO</div>
        <div style="font-size:.72rem;color:#6b7280;margin-bottom:10px;">Valores de entrada. Precio de venta = costo directo + gastos generales + impuestos + beneficio.</div>

        <div style="margin-bottom:12px;">
          <div style="font-size:.72rem;font-weight:700;color:#1f2937;margin-bottom:6px;">1.1 Costos directos</div>
          <div class="fg"><label>Materiales ($)</label><input type="number" name="mat_previsto" step="0.01" min="0" value="{_fv(p['mat'])}"></div>
          <div class="fg"><label>Pintura ($)</label><input type="number" name="pintura_previsto" step="0.01" min="0" value="{_fv(p['pintura'])}"></div>
          <div class="fg"><label>Fletes ($)</label><input type="number" name="fletes_previsto" step="0.01" min="0" value="{_fv(p['fletes'])}"></div>
          <div class="fg"><label>Subcontratos ($)</label><input type="number" name="subcontratos_previsto" step="0.01" min="0" value="{_fv(p['sub'])}"></div>
          <div class="fg"><label>Mano de obra ($)</label><input type="number" name="mo_previsto" step="0.01" min="0" value="{_fv(p['mo'])}"></div>
          <div class="fg"><label>Consumibles ($)</label><input type="number" name="consumibles_previsto" step="0.01" min="0" value="{_fv(p['cons'])}"></div>
          <div class="fg"><label>Ingeniería ($)</label><input type="number" name="ingenieria_previsto" step="0.01" min="0" value="{_fv(p['ing'])}"></div>
        </div>

        <div style="margin-bottom:12px;">
          <div style="font-size:.72rem;font-weight:700;color:#1f2937;margin-bottom:6px;">1.2 Gastos generales</div>
          <div class="fg"><label>Gastos generales ($)</label><input type="number" name="gastos_gen_previsto" step="0.01" min="0" value="{_fv(p['gg'])}"></div>
        </div>

        <div style="margin-bottom:12px;">
          <div style="font-size:.72rem;font-weight:700;color:#1f2937;margin-bottom:6px;">1.3 Impuestos</div>
          <div class="fg"><label>Impuestos ($)</label><input type="number" name="impuestos_previsto" step="0.01" min="0" value="{_fv(p['imp'])}"></div>
        </div>

        <div style="margin-bottom:12px;">
          <div style="font-size:.72rem;font-weight:700;color:#1f2937;margin-bottom:6px;">1.4 Beneficio</div>
          <div class="fg"><label>Beneficio ($)</label><input type="number" name="beneficio_previsto" step="0.01" min="0" value="{_fv(p['ben'])}"></div>
        </div>

        <hr style="border:none;border-top:1px solid #e5e7eb;margin:10px 0;">
        <div style="display:flex;justify-content:space-between;margin-bottom:3px;">
          <span style="font-size:.78rem;color:#6b7280;">Costo directo</span>
          <span style="font-weight:700;color:#6366f1;">{_m(p['cd'])}</span>
        </div>
        <div style="display:flex;justify-content:space-between;margin-bottom:3px;">
          <span style="font-size:.78rem;color:#6b7280;">Total presupuesto</span>
          <span style="font-weight:700;color:#111827;">{_m(p['cd'] + p['gg'] + p['imp'])}</span>
        </div>
        <div style="display:flex;justify-content:space-between;">
          <span style="font-size:.78rem;font-weight:700;">Precio de venta</span>
          <span style="font-weight:800;color:#6366f1;font-size:.98rem;">{_m(p['pv'])}</span>
        </div>
        <button type="submit" class="btn" style="background:#6366f1;color:#fff;width:100%;margin-top:8px;">💾 Guardar presupuesto</button>
      </form>
    </div></div>
    <div class="card"><div class="ct">💸 Costos Reales</div><div class="cb">
      <form method="post" style="margin-bottom:16px;">
        <input type="hidden" name="accion" value="agregar_costo_mensual">
        <div style="font-size:.76rem;font-weight:700;color:#374151;margin-bottom:8px;border-bottom:1px solid #e5e7eb;padding-bottom:4px;">2 - COSTOS REALES · Carga mensual</div>
        <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end;">
          <div><label style="font-size:.75rem;">Mes</label><br>
            <input type="month" name="mes" required style="padding:5px 8px;border:1px solid #d1d5db;border-radius:6px;font-size:.85rem;"
            value="{_mes_actual}"></div>
          <div><label style="font-size:.75rem;">Concepto</label><br>
            <select name="concepto" required style="padding:5px 8px;border:1px solid #d1d5db;border-radius:6px;font-size:.85rem;">
              <option>Materiales</option><option>Pintura</option>
              <option>Ingeniería</option><option>Subcontratos</option><option>Fletes</option>
            </select></div>
          <div><label style="font-size:.75rem;">Monto ($)</label><br>
            <input type="number" name="monto" step="0.01" min="0.01" required
              style="padding:5px 8px;border:1px solid #d1d5db;border-radius:6px;font-size:.85rem;width:140px;"></div>
          <button type="submit" class="btn" style="background:#0891b2;color:#fff;">➕ Agregar</button>
        </div>
      </form>
      {_historial_html}
      <div style="font-size:.76rem;font-weight:700;color:#374151;margin-bottom:8px;border-bottom:1px solid #e5e7eb;padding-bottom:4px;">2.1 Costo directo real</div>
      <div class="fg"><label>Materiales</label><div class="rv">{_m(r['mat'])}</div></div>
      <div class="fg"><label>Pintura</label><div class="rv">{_m(r['pintura'])}</div></div>
      <div class="fg"><label>Fletes</label><div class="rv">{_m(r['fletes'])}</div></div>
      <div class="fg"><label>Subcontratos</label><div class="rv">{_m(r['sub'])}</div></div>
      <div class="fg"><label>Ingeniería</label><div class="rv">{_m(r['ing'])}</div></div>
      <div class="fg"><label>Mano de obra</label><div class="rv">{_m(r['mo'])}</div></div>
      <div class="fg"><label>Consumibles</label><div class="rv">{_m(r['cons'])}</div></div>
      <div style="display:flex;justify-content:space-between;margin:10px 0 3px;">
        <span style="font-size:.78rem;color:#6b7280;">Costo directo ejecutado (sin impuestos)</span>
        <span style="font-weight:700;color:#111827;">{_m(r['cd'])}</span>
      </div>

      <div style="font-size:.76rem;font-weight:700;color:#374151;margin:12px 0 8px;border-bottom:1px solid #e5e7eb;padding-bottom:4px;">2.2 Proyección al cierre</div>
      <div class="fg"><label>Costo directo proyectado</label><div class="rv">{_m(data['proy']['cd'])}</div></div>
      <div class="fg"><label>Estructura asignada</label><div class="rv">{_m(data['estructura'])}</div></div>
      <div class="fg"><label>Impuestos previstos (sobre la venta)</label><div class="rv">{_m(p['imp'])}</div></div>

      <hr style="border:none;border-top:1px solid #e5e7eb;margin:10px 0;">
      <div style="padding:8px;border-radius:6px;background:#f0fdf4;border:1px solid #bbf7d0;margin-top:6px;">
        <div style="font-size:.7rem;color:#6b7280;">Resultado neto con lo gastado a hoy (PV − impuestos − gastado − estructura)</div>
        <div style="font-weight:800;font-size:1rem;color:{_cm(res['margen_neto_hoy'])};">{_m(p['pv']-p['imp']-r['cd']-res['estructura_hoy']) if res['margen_neto_hoy'] is not None else 's/d'} <span style="font-size:.8rem;">({_mg(res['margen_neto_hoy'])})</span></div>
      </div>
      <div style="padding:8px;border-radius:6px;background:#fafafe;border:1px solid #e0e7ff;margin-top:6px;">
        <div style="font-size:.7rem;color:#6b7280;">Resultado neto proyectado (PV − impuestos − costo − estructura)</div>
        <div style="font-weight:800;font-size:1rem;color:{mc};">{_m(p['pv']-p['imp']-data['proy']['cd']-data['estructura']) if p['pv']>0 else 's/d'} <span style="font-size:.8rem;">({_mg(mg)})</span></div>
      </div>
    </div></div>
  </div>
  <div class="card"><div class="ct">📉 Desvíos por Rubro</div>
    {_tabla_desvios(res)}
  </div>
</div></body></html>"""


# ─────────────────────────────────────────────────────────────────────────────
# RUTAS: CIERRE ECONÓMICO DE OT (independiente del cierre de producción)
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/ot/<int:ot_id>/cerrar-economico", methods=["POST"])
def economico_cerrar_ot(ot_id):
    db = get_db(); _ensure_schema(db)
    ot = db.execute("SELECT id FROM ordenes_trabajo WHERE id=?", (ot_id,)).fetchone()
    if not ot:
        return redirect("/modulo/economico")
    db.execute("UPDATE ordenes_trabajo SET fecha_cierre_economico=CURRENT_TIMESTAMP WHERE id=?", (ot_id,))
    db.commit()
    return redirect(f"/modulo/economico/ot/{ot_id}?mensaje=OT+cerrada+econ%C3%B3micamente")


@economico_bp.route("/modulo/economico/ot/<int:ot_id>/reabrir-economico", methods=["POST"])
def economico_reabrir_ot(ot_id):
    db = get_db(); _ensure_schema(db)
    ot = db.execute("SELECT id FROM ordenes_trabajo WHERE id=?", (ot_id,)).fetchone()
    if not ot:
        return redirect("/modulo/economico")
    db.execute("UPDATE ordenes_trabajo SET fecha_cierre_economico=NULL WHERE id=?", (ot_id,))
    db.commit()
    return redirect(f"/modulo/economico/ot/{ot_id}?mensaje=OT+reabierta+econ%C3%B3micamente")


# ─────────────────────────────────────────────────────────────────────────────
# RUTA: GASTOS FIJOS DE ESTRUCTURA
# ─────────────────────────────────────────────────────────────────────────────

_GRUPOS_FIJOS = {
    "💼 Sueldos": [
        "Sueldo Coordinador",
        "Sueldo Jefe de Taller",
        "Sueldo Jefe de Calidad",
        "Sueldo Oficina Técnica",
        "Sueldo Administración",
    ],
    "🏢 Servicios y Gastos": [
        "Alquiler",
        "Electricidad",
        "Gas",
        "Agua",
        "Internet",
        "Limpieza",
        "Viandas",
        "Seguro",
        "Telefonía",
        "Mantenimiento edilicio",
    ],
}
_CONCEPTOS_FIJOS = [c for conceptos in _GRUPOS_FIJOS.values() for c in conceptos]
_CONCEPTOS_SUGERIDOS = _CONCEPTOS_FIJOS + ["Otros"]


@economico_bp.route("/modulo/economico/gastos-fijos", methods=["GET", "POST"])
def economico_gastos_fijos_page():
    db = get_db(); _ensure_schema(db)
    from datetime import date as _date
    mensaje = error = ""
    hoy = _date.today()
    mes_sel = request.args.get("mes") or request.form.get("mes_nav") or hoy.strftime("%Y-%m")
    anio_sel = mes_sel[:4]

    if request.method == "POST":
        accion = (request.form.get("accion") or "").strip()
        try:
            if accion == "guardar_mes":
                mes = (request.form.get("mes") or "").strip()
                if mes:
                    for i, concepto in enumerate(_CONCEPTOS_FIJOS):
                        monto = float(request.form.get(f"monto_{i}") or 0)
                        db.execute("DELETE FROM economico_gastos_fijos WHERE mes=? AND concepto=?", (mes, concepto))
                        if monto > 0:
                            db.execute("INSERT INTO economico_gastos_fijos (mes, concepto, monto) VALUES (?,?,?)",
                                       (mes, concepto, monto))
                    db.commit(); mensaje = f"Gastos fijos de {mes} guardados."
                    mes_sel = mes
            elif accion == "agregar_manual":
                mes = (request.form.get("mes") or "").strip()
                concepto = (request.form.get("concepto_manual") or "").strip()
                monto = float(request.form.get("monto_manual") or 0)
                if mes and concepto and monto > 0:
                    db.execute("INSERT INTO economico_gastos_fijos (mes, concepto, monto) VALUES (?,?,?)",
                               (mes, concepto, monto))
                    db.commit(); mensaje = "Gasto adicional agregado."
                    mes_sel = mes
                else:
                    error = "Completá concepto y monto."
            elif accion == "eliminar":
                gasto_id = int(request.form.get("gasto_id") or 0)
                if gasto_id:
                    db.execute("DELETE FROM economico_gastos_fijos WHERE id=?", (gasto_id,))
                    db.commit(); mensaje = "Gasto eliminado."
        except Exception as exc:
            error = str(exc)

    # Cargar valores del mes seleccionado
    filas_mes = db.execute(
        "SELECT id, concepto, monto FROM economico_gastos_fijos WHERE mes=? ORDER BY concepto",
        (mes_sel,)
    ).fetchall()
    vals_mes = {r[1]: (r[2], r[0]) for r in filas_mes}  # concepto → (monto, id)
    manuales_mes = [(r[0], r[1], r[2]) for r in filas_mes if r[1] not in _CONCEPTOS_FIJOS]

    # Totales por mes (todo el año)
    filas_anio = db.execute(
        "SELECT mes, SUM(monto) FROM economico_gastos_fijos WHERE mes LIKE ? GROUP BY mes ORDER BY mes",
        (f"{anio_sel}-%",)
    ).fetchall()
    por_mes = {r[0]: float(r[1] or 0) for r in filas_anio}
    total_anio  = sum(por_mes.values())
    prom_mes    = total_anio / len(por_mes) if por_mes else 0.0
    total_mes_sel = sum(v for v, _ in vals_mes.values())

    # Años disponibles para navegación
    anios_db = db.execute("SELECT DISTINCT substr(mes,1,4) FROM economico_gastos_fijos ORDER BY 1 DESC").fetchall()
    anios = sorted({r[0] for r in anios_db} | {str(hoy.year)}, reverse=True)

    # Generar campos fijos por grupo
    grupos_html = ""
    for grupo, conceptos in _GRUPOS_FIJOS.items():
        campos = ""
        for concepto in conceptos:
            idx = _CONCEPTOS_FIJOS.index(concepto)
            val = vals_mes.get(concepto, (0, None))[0]
            val_fmt = f"{val:.2f}" if val else ""
            campos += f"""<div class="fg">
              <label>{_E(concepto)}</label>
              <input type="number" name="monto_{idx}" step="0.01" min="0"
                     value="{val_fmt}" placeholder="0.00" class="monto-input">
            </div>"""
        grupos_html += f"""<div class="card" style="flex:1;min-width:220px;">
          <div class="ct" style="font-size:.82rem;">{grupo}</div>
          <div class="cb">{campos}</div>
        </div>"""

    # Tabla historial año
    hist_html = ""
    for mes_k in sorted(por_mes.keys()):
        activo = "background:#fef3c7;" if mes_k == mes_sel else ""
        hist_html += f"""<tr style="{activo}">
          <td><a href="?mes={mes_k}" style="font-weight:700;color:#92400e;text-decoration:none;">{mes_k}</a></td>
          <td style="text-align:right;">{_m(por_mes[mes_k])}</td>
          <td><a href="?mes={mes_k}" style="font-size:.75rem;padding:2px 8px;background:#fef3c7;color:#92400e;border-radius:4px;text-decoration:none;">Editar</a></td>
        </tr>"""

    # Manuales del mes
    manuales_html = ""
    for gid, concepto, monto in manuales_mes:
        manuales_html += f"""<tr>
          <td style="color:#374151;">{_E(concepto)}</td>
          <td style="text-align:right;">{_m(float(monto or 0))}</td>
          <td style="text-align:center;">
            <form method="post" style="display:inline;" onsubmit="return confirm('¿Eliminar?')">
              <input type="hidden" name="accion" value="eliminar">
              <input type="hidden" name="gasto_id" value="{gid}">
              <input type="hidden" name="mes_nav" value="{mes_sel}">
              <button type="submit" style="background:none;border:none;cursor:pointer;color:#dc2626;">🗑️</button>
            </form>
          </td>
        </tr>"""

    anio_tabs = "".join(
        f'<a href="?mes={a}-01" style="padding:4px 10px;border-radius:5px;text-decoration:none;font-size:.8rem;font-weight:600;'
        f'{"background:#f59e0b;color:#fff;" if a==anio_sel else "background:#fef3c7;color:#92400e;"}">{a}</a>'
        for a in anios)

    msg     = f'<div style="background:#d1fae5;border-left:4px solid #10b981;padding:8px 14px;border-radius:4px;margin-bottom:12px;font-weight:700;">{_E(mensaje)}</div>' if mensaje else ""
    err_html= f'<div style="background:#fee2e2;border-left:4px solid #ef4444;padding:8px 14px;border-radius:4px;margin-bottom:12px;">{_E(error)}</div>' if error else ""

    return f"""<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Gastos Fijos — {mes_sel}</title>
<style>{_CSS_COMMON}
  .two {{ display:grid; grid-template-columns:1fr 1fr; gap:16px; }}
  @media(max-width:700px){{.two{{grid-template-columns:1fr;}}}}
  .fg {{ margin-bottom:10px; }}
  .fg label {{ font-size:.74rem; font-weight:700; color:#374151; display:block; margin-bottom:3px; }}
  .fg input {{ width:100%; padding:6px 9px; border:1px solid #d1d5db; border-radius:5px; font-size:.88rem; }}
  .fg input:focus {{ border-color:#f59e0b; outline:none; box-shadow:0 0 0 2px #fef3c7; }}
</style></head><body>
<div class="hdr" style="background:linear-gradient(135deg,#78350f,#92400e);">
  <div>
    <h1>🏭 Gastos Fijos de Estructura</h1>
    <div style="font-size:.74rem;opacity:.75;margin-top:2px;">Sueldos · Alquiler · Servicios · y más</div>
  </div>
  <div style="display:flex;gap:7px;flex-wrap:wrap;">
    <a href="/modulo/economico/dashboard-ejecutivo">📊 Dashboard</a>
    <a href="/modulo/economico">← Módulo</a>
  </div>
</div>
<div class="body">
  {msg}{err_html}

  <!-- KPIs año -->
  <div style="display:flex;flex-wrap:wrap;gap:12px;">
    <div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);padding:14px 18px;flex:1;min-width:120px;border-left:4px solid #f59e0b;">
      <div style="font-size:.68rem;color:#9ca3af;font-weight:700;text-transform:uppercase;">Total {anio_sel}</div>
      <div style="font-size:1.3rem;font-weight:900;color:#92400e;">{_m(total_anio)}</div>
    </div>
    <div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);padding:14px 18px;flex:1;min-width:120px;border-left:4px solid #6366f1;">
      <div style="font-size:.68rem;color:#9ca3af;font-weight:700;text-transform:uppercase;">Promedio mensual</div>
      <div style="font-size:1.3rem;font-weight:900;color:#6366f1;">{_m(prom_mes)}</div>
    </div>
    <div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);padding:14px 18px;flex:1;min-width:120px;border-left:4px solid #1e293b;">
      <div style="font-size:.68rem;color:#9ca3af;font-weight:700;text-transform:uppercase;">Mes actual — {mes_sel}</div>
      <div style="font-size:1.3rem;font-weight:900;color:#1e293b;">{_m(total_mes_sel)}</div>
    </div>
    <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap;">{anio_tabs}</div>
  </div>

  <!-- Selector de mes + formulario principal -->
  <form method="post" id="frmMes">
    <input type="hidden" name="accion" value="guardar_mes">
    <input type="hidden" name="mes" value="{mes_sel}">

    <!-- Navegación de mes -->
    <div class="card">
      <div class="ct" style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;">
        <span>📅 Cargando mes: <b>{mes_sel}</b></span>
        <div style="display:flex;gap:6px;align-items:center;">
          <input type="month" id="irMes" value="{mes_sel}"
                 style="padding:5px 9px;border:1px solid #d1d5db;border-radius:5px;font-size:.85rem;"
                 onchange="window.location='?mes='+this.value">
        </div>
      </div>
    </div>

    <!-- Grupos de campos -->
    <div style="display:flex;flex-wrap:wrap;gap:16px;">
      {grupos_html}
    </div>

    <!-- Total y guardar -->
    <div class="card">
      <div class="cb" style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px;">
        <div>
          <div style="font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;">Total mes {mes_sel}</div>
          <div style="font-size:1.4rem;font-weight:900;color:#92400e;" id="totalMes">{_m(total_mes_sel)}</div>
        </div>
        <button type="submit" class="btn" style="background:#f59e0b;color:#fff;font-size:.95rem;padding:10px 24px;">
          💾 Guardar mes {mes_sel}
        </button>
      </div>
    </div>
  </form>

  <!-- Otros gastos adicionales -->
  <div class="card">
    <div class="ct">➕ Otros gastos adicionales — {mes_sel}
      <span style="font-size:.72rem;font-weight:400;color:#6b7280;margin-left:8px;">Gastos que no están en la lista fija</span>
    </div>
    <div class="cb">
      <form method="post" style="display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end;margin-bottom:14px;">
        <input type="hidden" name="accion" value="agregar_manual">
        <input type="hidden" name="mes" value="{mes_sel}">
        <div class="fg" style="min-width:200px;flex:1;">
          <label>Concepto</label>
          <input type="text" name="concepto_manual" placeholder="Ej: Reparación calderas…" required>
        </div>
        <div class="fg" style="min-width:130px;">
          <label>Monto ($)</label>
          <input type="number" name="monto_manual" step="0.01" min="0.01" placeholder="0.00" required>
        </div>
        <button type="submit" class="btn" style="background:#6366f1;color:#fff;">➕ Agregar</button>
      </form>
      {"<table style='font-size:.85rem;'><thead><tr><th>Concepto</th><th style='text-align:right;'>Monto</th><th></th></tr></thead><tbody>" + manuales_html + "</tbody></table>" if manuales_mes else '<p style="color:#9ca3af;font-size:.82rem;">Sin gastos adicionales este mes.</p>'}
    </div>
  </div>

  <!-- Historial del año -->
  <div class="card">
    <div class="ct">📋 Historial — {anio_sel}</div>
    <div style="overflow-x:auto;">
      <table>
        <thead><tr><th>Mes</th><th style="text-align:right;">Total</th><th></th></tr></thead>
        <tbody>{hist_html if hist_html else '<tr><td colspan="3" style="text-align:center;color:#9ca3af;padding:20px;">Sin datos.</td></tr>'}</tbody>
      </table>
    </div>
  </div>
</div>

<script>
// Recalcular total en tiempo real
document.querySelectorAll('.monto-input').forEach(inp => {{
  inp.addEventListener('input', () => {{
    let tot = 0;
    document.querySelectorAll('.monto-input').forEach(i => {{ tot += parseFloat(i.value || 0); }});
    const el = document.getElementById('totalMes');
    if (el) el.textContent = '$ ' + tot.toLocaleString('es-AR', {{minimumFractionDigits:0, maximumFractionDigits:0}});
  }});
}});
</script>
</body></html>"""


    db = get_db(); _ensure_schema(db)
    from datetime import date as _date
    mensaje = error = ""
    anio_sel = request.args.get("anio") or str(_date.today().year)

    if request.method == "POST":
        accion = (request.form.get("accion") or "").strip()
        try:
            if accion == "agregar":
                mes = (request.form.get("mes") or "").strip()
                concepto = (request.form.get("concepto") or "").strip()
                monto = float(request.form.get("monto") or 0)
                if mes and concepto and monto > 0:
                    db.execute(
                        "INSERT INTO economico_gastos_fijos (mes, concepto, monto) VALUES (?,?,?)",
                        (mes, concepto, monto))
                    db.commit(); mensaje = "Gasto agregado."
                else:
                    error = "Completá mes, concepto y monto."
            elif accion == "eliminar":
                gasto_id = int(request.form.get("gasto_id") or 0)
                if gasto_id:
                    db.execute("DELETE FROM economico_gastos_fijos WHERE id=?", (gasto_id,))
                    db.commit(); mensaje = "Gasto eliminado."
        except Exception as exc:
            error = str(exc)

    filas = db.execute(
        "SELECT id, mes, concepto, monto FROM economico_gastos_fijos WHERE mes LIKE ? ORDER BY mes, concepto",
        (f"{anio_sel}-%",)
    ).fetchall()

    # Totales por mes
    from collections import defaultdict as _dd
    por_mes = _dd(float)
    for _, mes, _, monto in filas:
        por_mes[mes] += float(monto or 0)

    # Años disponibles
    anios_db = db.execute(
        "SELECT DISTINCT substr(mes,1,4) FROM economico_gastos_fijos ORDER BY 1 DESC"
    ).fetchall()
    anios = list({r[0] for r in anios_db} | {str(_date.today().year)})
    anios.sort(reverse=True)

    filas_html = ""
    mes_actual = None
    for gid, mes, concepto, monto in filas:
        if mes != mes_actual:
            mes_actual = mes
            total_mes = por_mes[mes]
            filas_html += f"""<tr style="background:#f1f5f9;">
              <td colspan="2" style="font-weight:700;color:#1e293b;">{mes}</td>
              <td style="text-align:right;font-weight:700;color:#6366f1;">{_m(total_mes)}</td>
              <td></td>
            </tr>"""
        filas_html += f"""<tr>
          <td style="padding-left:20px;color:#374151;">{_E(concepto)}</td>
          <td></td>
          <td style="text-align:right;">{_m(float(monto or 0))}</td>
          <td style="text-align:center;">
            <form method="post" style="display:inline;" onsubmit="return confirm('¿Eliminar este gasto?')">
              <input type="hidden" name="accion" value="eliminar">
              <input type="hidden" name="gasto_id" value="{gid}">
              <button type="submit" style="background:none;border:none;cursor:pointer;color:#dc2626;font-size:1rem;">🗑️</button>
            </form>
          </td>
        </tr>"""

    total_anio = sum(por_mes.values())
    prom_mensual = total_anio / len(por_mes) if por_mes else 0.0

    anio_tabs = "".join(
        f'<a href="?anio={a}" style="padding:5px 12px;border-radius:5px;text-decoration:none;font-size:.82rem;font-weight:600;'
        f'{"background:#f59e0b;color:#fff;" if a==anio_sel else "background:#fef3c7;color:#92400e;"}">{a}</a>'
        for a in anios)




# ─────────────────────────────────────────────────────────────────────────────
# RUTA: DASHBOARD EJECUTIVO DE RENTABILIDAD
# ─────────────────────────────────────────────────────────────────────────────

def _semaforo(res):
    """Retorna (emoji, color_fondo, color_texto, etiqueta, detalle_riesgo).

    Mira el margen de obra: los gastos generales y fijos no entran.
    """
    margen, sobre = res["margen_obra"], res["sobrecosto"]
    if margen is None:
        return "⚪", "#f8fafc", "#6b7280", "Sin datos", "Sin presupuesto cargado"
    detalle = (f"Costo proyectado {sobre:.1f}% sobre el previsto" if sobre > 5
               else f"Margen de obra proyectado {margen:.1f}%")
    if margen < 5 or sobre > 15:
        return "🔴", "#fef2f2", "#991b1b", "Crítico", detalle
    if margen < 10 or sobre > 5:
        return "🟠", "#fff7ed", "#92400e", "Atención", detalle
    return "🟢", "#f0fdf4", "#166534", "En control", "Dentro del presupuesto"


@economico_bp.route("/modulo/economico/dashboard-ejecutivo")
def economico_dashboard_ejecutivo():
    db = get_db(); _ensure_schema(db)
    import datetime as _dtde

    _hoy_de = _dtde.date.today()
    _mes_fil = (request.args.get("mes") or _hoy_de.strftime("%Y-%m")).strip()[:7]
    try:
        _yr_de, _mo_de = int(_mes_fil[:4]), int(_mes_fil[5:7])
    except Exception:
        _yr_de, _mo_de = _hoy_de.year, _hoy_de.month
        _mes_fil = f"{_yr_de}-{_mo_de:02d}"
    _prev_de = (_dtde.date(_yr_de, _mo_de, 1) - _dtde.timedelta(days=1)).strftime("%Y-%m")
    _MESES_N_DE = ["Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"]
    def _lbl_de(m):
        try: return f"{_MESES_N_DE[int(m[5:7])-1]} {m[:4]}"
        except Exception: return m

    datos = _datos(db)
    obras_dict = {}   # obras productivas
    mant_dict  = {}   # obras de mantenimiento / overhead
    for o in datos["ots"].values():
        (mant_dict if o["mant"] else obras_dict).setdefault(o["obra"], []).append(o)

    # ── Acumular datos por obra ───────────────────────────────────────────────
    obras_data = []   # lista de dicts por obra
    for obra_key in sorted(obras_dict.keys()):
        grupo = obras_dict[obra_key]
        agg = eco.resumen(grupo)
        sem_em, sem_bg, sem_tc, sem_lbl, sem_det = _semaforo(agg)
        obras_data.append({
            "obra": obra_key, "cliente": grupo[0]["cliente"],
            "af": agg["avf"], "ae": agg["ave"], "agg": agg,
            "sem_em": sem_em, "sem_bg": sem_bg, "sem_tc": sem_tc,
            "sem_lbl": sem_lbl, "sem_det": sem_det,
        })
    total = eco.resumen(o for grupo in obras_dict.values() for o in grupo)

    n_obras = len(obras_data)
    if n_obras == 0:
        return "<p>Sin datos de obras.</p><a href='/modulo/economico'>← Volver</a>"

    # ── Mantenimiento / Overhead ──────────────────────────────────────────────
    mant_data = []
    for obra_key in sorted(mant_dict.keys()):
        grupo = mant_dict[obra_key]
        agg = eco.resumen(grupo)
        mant_data.append({
            "obra": obra_key, "cliente": grupo[0]["cliente"],
            "n_ots": len(grupo), "hh": agg["hh"],
            "p_tc": agg["p"]["cd"], "r_tot": agg["r"]["cd"],
        })

    total_mant_prev = sum(d["p_tc"]  for d in mant_data)
    total_mant_real = sum(d["r_tot"] for d in mant_data)
    total_prod_real = total["r"]["cd"]
    pct_overhead    = (total_mant_real / total_prod_real * 100.0) if total_prod_real > 0 else 0.0
    estructura = datos["estructura"]
    total_gg_prev = total["p"]["gg"]
    total_gf_real = estructura["gastos_fijos"]
    total_estructura_real = estructura["real"]
    total_estructura_proy = estructura["total"]
    saldo_prev = total_gg_prev - total_estructura_proy
    flujo = eco.flujo_mensual(datos)

    # ── KPIs globales ─────────────────────────────────────────────────────────
    n_riesgo    = sum(1 for o in obras_data if o["sem_lbl"] in ("Crítico","Atención"))
    n_criticos  = sum(1 for o in obras_data if o["sem_lbl"] == "Crítico")
    costo_cd      = total["r"]["cd"]
    costo_cd_prev = total["p"]["cd"]
    mg_obra, mg_neto = total["margen_obra"], total["margen_neto"]
    # Riesgo global — basado en margen de obra proyectado del portfolio
    # pct_riesgo actúa solo como agravante secundario en casos extremos.
    pct_riesgo  = n_riesgo / n_obras
    mg_riesgo = mg_obra if mg_obra is not None else 0.0
    if mg_riesgo < 5:
        riesgo_em, riesgo_lbl, riesgo_c = "🔴", "Alto", "#991b1b"
    elif mg_riesgo < 15:
        if pct_riesgo >= 0.5:
            riesgo_em, riesgo_lbl, riesgo_c = "🔴", "Alto", "#991b1b"
        else:
            riesgo_em, riesgo_lbl, riesgo_c = "🟠", "Medio", "#92400e"
    else:
        if pct_riesgo >= 0.5:
            riesgo_em, riesgo_lbl, riesgo_c = "🟠", "Medio", "#92400e"
        else:
            riesgo_em, riesgo_lbl, riesgo_c = "🟢", "Bajo", "#166534"

    # ── Resumen ejecutivo ─────────────────────────────────────────────────────
    n_ok       = sum(1 for o in obras_data if o["sem_lbl"] == "En control")
    n_atencion = sum(1 for o in obras_data if o["sem_lbl"] == "Atención")
    obras_mo   = [o["obra"] for o in obras_data
                  if o["agg"]["p"]["mo"] > 0 and o["agg"]["proy"]["mo"] > o["agg"]["p"]["mo"] * 1.05]

    resumen_items = [
        f"{n_obras} obra{'s' if n_obras != 1 else ''}.",
        f"{n_ok} obra{'s' if n_ok != 1 else ''} dentro del presupuesto.",
    ]
    if n_atencion:
        resumen_items.append(f"{n_atencion} obra{'s' if n_atencion!=1 else ''} con margen ajustado o sobrecosto proyectado.")
    if obras_mo:
        resumen_items.append(f"{', '.join(obras_mo)}: mano de obra proyectada por encima de lo previsto.")
    if mant_data:
        resumen_items.append("Las obras de mantenimiento se reportan aparte y forman parte de la estructura.")
    resumen_items.append(f"Con lo gastado a hoy: margen de obra {_mg(total['margen_obra_hoy'])}, "
                         f"neto {_mg(total['margen_neto_hoy'])}.")
    resumen_items.append(f"Margen de obra proyectado: {_mg(mg_obra)}. Margen neto proyectado: {_mg(mg_neto)}.")
    if total["sin_ppto"]:
        resumen_items.append("⚠️ OT con costos y sin presupuesto (su costo está incluido): "
                             + ", ".join(f"OT {x}" for x in total["sin_ppto"]) + ".")
    if n_criticos == 0:
        resumen_items.append("No se detectan riesgos críticos de rentabilidad.")
    else:
        resumen_items.append(f"⚠️ {n_criticos} obra{'s requieren' if n_criticos>1 else ' requiere'} atención inmediata.")

    resumen_html = "\n".join(f"<li>{_E(item)}</li>" for item in resumen_items)

    # ── Distribución de la estructura por costo proyectado ────────────────────
    _sum_proy = total["proy"]["cd"]
    dist_rows_html = ""
    for o in obras_data:
        agg = o["agg"]
        _pct_cd = (agg["proy"]["cd"] / _sum_proy * 100.0) if _sum_proy > 0 else 0.0
        dist_rows_html += f"""<tr>
          <td style="font-weight:700;color:#6366f1;">{_E(o['obra'])}</td>
          <td style="text-align:right;">{_m(agg['proy']['cd'])}</td>
          <td style="text-align:right;color:#6b7280;">{_pct_cd:.1f}%</td>
          <td style="text-align:right;font-weight:700;color:#f59e0b;">{_m(agg['estructura'])}</td>
          <td style="text-align:right;">{_m(agg['proy']['cd'] + agg['estructura'])}</td>
          <td style="text-align:right;">{_m(agg['p']['pv'])}</td>
          <td style="text-align:right;color:{_cm(agg['margen_obra'])};">{_mg(agg['margen_obra'])}</td>
          <td style="text-align:right;font-weight:700;color:{_cm(agg['margen_neto'])};">{_mg(agg['margen_neto'])}</td>
        </tr>"""

    # ── HTML ──────────────────────────────────────────────────────────────────
    # Tabla de obras
    tabla_obras = ""
    for o in obras_data:
        agg = o["agg"]
        af_bar = f'<div style="background:#e5e7eb;border-radius:3px;height:8px;width:100%;min-width:50px;"><div style="background:#3b82f6;border-radius:3px;height:8px;width:{min(o["af"],100):.1f}%;"></div></div><span style="font-size:.72rem;color:#6b7280;">{o["af"]:.1f}%</span>'
        ae_c   = "#991b1b" if o["ae"] > o["af"]+5 else ("#166534" if o["ae"] <= o["af"] else "#92400e")
        ae_bar = f'<div style="background:#e5e7eb;border-radius:3px;height:8px;width:100%;min-width:50px;"><div style="background:{ae_c};border-radius:3px;height:8px;width:{min(o["ae"],100):.1f}%;"></div></div><span style="font-size:.72rem;color:{ae_c};">{o["ae"]:.1f}%</span>'
        tabla_obras += f"""<tr>
          <td style="font-weight:700;"><a href="/modulo/economico/obra/{_E(o['obra'])}" style="color:#6366f1;text-decoration:none;">{_E(o['obra'])}</a></td>
          <td style="font-size:.75rem;color:#6b7280;">{_E(o['cliente'])}</td>
          <td>{af_bar}</td>
          <td>{ae_bar}</td>
          <td style="text-align:right;">{_doble(agg, "obra")}</td>
          <td style="text-align:right;">{_doble(agg, "neto")}</td>
          <td style="text-align:right;color:#6b7280;">{_m(agg['p']['cd'])}</td>
          <td style="text-align:right;color:#6b7280;">{_m(agg['r']['cd'])}</td>
          <td style="text-align:right;color:#6b7280;">{_m(agg['proy']['cd'])}</td>
          <td style="text-align:center;font-size:1.3rem;">{o['sem_em']}</td>
        </tr>"""
    # Fila de totales N1
    tabla_obras += f"""<tr style="background:#f1f5f9;font-weight:700;border-top:2px solid #cbd5e1;">
      <td colspan="2" style="font-size:.82rem;color:#374151;">TOTAL ({n_obras} obras)</td>
      <td></td><td></td>
      <td style="text-align:right;">{_doble(total, "obra")}</td>
      <td style="text-align:right;">{_doble(total, "neto")}</td>
      <td style="text-align:right;">{_m(costo_cd_prev)}</td>
      <td style="text-align:right;">{_m(costo_cd)}</td>
      <td style="text-align:right;">{_m(total['proy']['cd'])}</td>
      <td></td>
    </tr>"""

    # Semáforos
    semaforos_html = ""
    for o in obras_data:
        semaforos_html += f"""
        <div style="background:{o['sem_bg']};border:1px solid;border-color:{o['sem_tc']}44;border-radius:10px;padding:12px 16px;display:flex;align-items:center;gap:12px;">
          <span style="font-size:1.8rem;line-height:1;">{o['sem_em']}</span>
          <div>
            <div style="font-weight:700;color:{o['sem_tc']};font-size:.95rem;">{_E(o['obra'])}</div>
            <div style="font-size:.78rem;color:{o['sem_tc']};opacity:.85;">{_E(o['sem_det'])}</div>
          </div>
          <div style="margin-left:auto;text-align:right;">
            <div style="font-size:.7rem;color:#6b7280;">Margen de obra proy.</div>
            <div style="font-weight:800;color:{o['sem_tc']};font-size:.95rem;">{_mg(o['agg']['margen_obra'])}</div>
          </div>
        </div>"""

    ranking_html = _filas_rubros(total, por_desvio=True)

    # Datos para Chart.js — Avance
    chart_labels = [o["obra"] for o in obras_data]
    chart_af     = [round(o["af"], 1) for o in obras_data]
    chart_ae     = [round(o["ae"], 1) for o in obras_data]

    import json as _json
    chart_labels_js = _json.dumps(chart_labels)
    chart_af_js     = _json.dumps(chart_af)
    chart_ae_js     = _json.dumps(chart_ae)

    # Gastos fijos + mantenimiento por mes contra GG previstos repartidos según el ejecutado
    _meses_gf = sorted(m for m, v in flujo.items() if v["estructura"])
    gg_evo_labels_js = _json.dumps(_meses_gf)
    gg_evo_data_js   = _json.dumps([round(flujo[m]["estructura"]) for m in _meses_gf])
    _total_cd_prd = sum(flujo[m]["ejecutado"] for m in _meses_gf)
    gg_prev_mes_js = _json.dumps([
        round(total_gg_prev * (flujo[m]["ejecutado"] / _total_cd_prd if _total_cd_prd else 1 / len(_meses_gf)))
        for m in _meses_gf
    ])

    gg_pct_real_cd = (total_estructura_real / costo_cd * 100.0) if costo_cd > 0 else 0.0
    pv_total = total["p"]["pv"]

    # ── Chart Precio de Venta vs Costo Real por obra ────────────────────────
    import json as _json2
    chart2_labels_js = _json2.dumps([o["obra"] for o in obras_data])
    chart2_pv_js     = _json2.dumps([round(o["agg"]["p"]["cd"], 0) for o in obras_data])
    chart2_costo_js  = _json2.dumps([round(o["agg"]["r"]["cd"], 0) for o in obras_data])
    chart2_colors_js = _json2.dumps([
      "rgba(16,185,129,0.75)" if o["agg"]["r"]["cd"] <= o["agg"]["p"]["cd"] else "rgba(239,68,68,0.75)"
        for o in obras_data
    ])

    # ── Panel Mantenimiento HTML ──────────────────────────────────────────────
    if mant_data or total_gf_real > 0:
        mant_filas = ""
        for d in mant_data:
            mant_filas += f"""<tr>
              <td style="font-weight:600;"><a href="/modulo/economico/obra/{_E(d['obra'])}" style="color:#6366f1;text-decoration:none;">{_E(d['obra'])}</a></td>
              <td style="text-align:right;">{_m(d['r_tot'])}</td>
              <td style="text-align:right;font-size:.78rem;color:#6b7280;">{d['hh']:,.1f} HH</td>
            </tr>"""
        mant_destacadas = [d for d in mant_data if "adm" in d["obra"].lower() or "eemm" in d["obra"].lower()]
        mant_otros = [d for d in mant_data if d not in mant_destacadas]
        mant_destacadas_html = "".join(
            f"<div style='padding:8px 10px;border:1px solid #e5e7eb;border-radius:8px;background:#fff7ed;margin-bottom:6px;'>"
            f"<div style='font-weight:700;color:#92400e;'>{_E(d['obra'])}</div>"
            f"<div style='font-size:.76rem;color:#6b7280;'>Costo real { _m(d['r_tot']) } · {d['hh']:,.1f} HH</div>"
            f"</div>" for d in mant_destacadas
        ) or "<div style='color:#9ca3af;font-size:.8rem;'>Sin obras de mantenimiento destacadas.</div>"
        mant_otros_html = "".join(
            f"<div style='padding:8px 10px;border:1px solid #e5e7eb;border-radius:8px;background:#f8fafc;margin-bottom:6px;'>"
            f"<div style='font-weight:700;color:#1f2937;'>{_E(d['obra'])}</div>"
            f"<div style='font-size:.76rem;color:#6b7280;'>Costo real { _m(d['r_tot']) } · {d['hh']:,.1f} HH</div>"
            f"</div>" for d in mant_otros
        )
        gf_link = '<a href="/modulo/economico/gastos-fijos" style="font-size:.76rem;background:#fef3c7;color:#92400e;padding:3px 10px;border-radius:5px;text-decoration:none;font-weight:700;margin-left:10px;">+ Cargar gastos fijos</a>'
        pct_total_overhead = (total_estructura_real / total_prod_real * 100.0) if total_prod_real > 0 else 0.0
        pct_total_c = "#991b1b" if pct_total_overhead > 25 else ("#92400e" if pct_total_overhead > 15 else "#166534")
        mant_panel_html = f"""
    <!-- Costos de mantenimiento -->
    <div class="card" style="border-top:3px solid #f59e0b;">
      <div class="ct" style="background:#fefce8;color:#92400e;font-size:.95rem;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:6px;">
        <span>🏭 Costos de Mantenimiento</span>
      </div>
      <div class="cb">
        <div style="display:flex;flex-wrap:wrap;gap:14px;margin-bottom:16px;">
          <div style="background:#fff7ed;border-radius:10px;padding:16px 20px;flex:1;min-width:180px;border-left:5px solid #f59e0b;">
            <div style="font-size:.8rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:6px;">Previsto total</div>
            <div style="font-size:1.6rem;font-weight:900;color:#92400e;line-height:1;">{_m(total_mant_prev)}</div>
            <div style="font-size:.78rem;color:#6b7280;margin-top:4px;">presupuesto de mantenimientos</div>
          </div>
          <div style="background:#f0fdf4;border-radius:10px;padding:16px 20px;flex:1;min-width:180px;border-left:5px solid #16a34a;">
            <div style="font-size:.8rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:6px;">Real total</div>
            <div style="font-size:1.6rem;font-weight:900;color:#166534;line-height:1;">{_m(total_mant_real)}</div>
            <div style="font-size:.78rem;color:#6b7280;margin-top:4px;">costo ejecutado en mantenimiento</div>
          </div>
          <div style="background:#fff;border-radius:10px;padding:16px 20px;flex:1;min-width:180px;border-left:5px solid {'#991b1b' if total_mant_real > total_mant_prev else '#166534'};">
            <div style="font-size:.8rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:6px;">Desvío</div>
            <div style="font-size:1.6rem;font-weight:900;color:{'#991b1b' if total_mant_real > total_mant_prev else '#166534'};line-height:1;">{(lambda d: f'▲ {_m(abs(d))}' if d>0 else (f'▼ {_m(abs(d))}' if d<0 else '– 0'))(total_mant_real-total_mant_prev)}</div>
            <div style="font-size:.78rem;color:#6b7280;margin-top:4px;">{(lambda d,p: f'{((d/p)*100):.1f}%' if p>0 else '0.0%')(total_mant_real-total_mant_prev,total_mant_prev)}</div>
          </div>
        </div>

        <div class="two" style="margin-bottom:16px;">
          <div style="background:#fff7ed;border:1px solid #fde68a;border-radius:10px;padding:12px 14px;">
            <div style="font-size:.78rem;font-weight:700;color:#92400e;margin-bottom:8px;">🧱 Obras de mantenimiento</div>
            <div style="display:flex;flex-direction:column;gap:6px;">{mant_destacadas_html}</div>
            {f'<div style="margin-top:8px;font-size:.76rem;color:#6b7280;font-weight:700;">Otras obras de mantenimiento</div><div style="display:flex;flex-direction:column;gap:6px;margin-top:6px;">{mant_otros_html}</div>' if mant_otros else ''}
          </div>
        </div>

        <div style="margin-bottom:0;">
          {"<table style='font-size:.85rem;'><thead><tr><th>Obra mantenimiento</th><th style='text-align:right;'>Costo Real</th><th style='text-align:right;'>HH</th></tr></thead><tbody>" + mant_filas + "</tbody></table>" if mant_filas else ""}
        </div>
      </div>
    </div>"""
    else:
        mant_panel_html = ""

    # KPI cards top
    def _kpi(titulo, valor, color="#6366f1", sub=""):
        return (f'<div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);'
                f'padding:16px 20px;flex:1;min-width:150px;border-left:4px solid {color};">'
                f'<div style="font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;letter-spacing:.04em;">{titulo}</div>'
                f'<div style="font-size:1.45rem;font-weight:900;color:{color};margin:6px 0 2px;line-height:1;">{valor}</div>'
                f'<div style="font-size:.72rem;color:#9ca3af;">{sub}</div>'
                f'</div>')

    kpi_html = (
        _kpi("Obras con desvío",         f"{'🔴 ' if n_riesgo>0 else '🟢 '}{n_riesgo}",
             "#991b1b" if n_riesgo>0 else "#166534", f"de {n_obras} obras") +
        _kpi("Margen de obra", _doble(total, "obra"), "#3b82f6", "sin estructura") +
        _kpi("Margen neto",    _doble(total, "neto"), "#3b82f6", "con estructura") +
        _kpi("Costo directo ejecutado",  _m(costo_cd),      "#1e293b", "acumulado, sin impuestos") +
        _kpi("Costo directo proyectado", _m(total["proy"]["cd"]), "#b45309", f"previsto {_m(costo_cd_prev)}") +
        _kpi("Riesgo global",            f"{riesgo_em} {riesgo_lbl}", riesgo_c, f"{n_criticos} obra{'s' if n_criticos!=1 else ''} crítica{'s' if n_criticos!=1 else ''}")
    )

    # ── KPIs de período (mes seleccionado vs mes anterior) ────────────────────
    _vacio = dict.fromkeys(("previsto", "ejecutado", "estructura"), 0.0)
    _sel, _ant = flujo.get(_mes_fil, _vacio), flujo.get(_prev_de, _vacio)
    _en_curso = _mes_fil >= _hoy_de.strftime("%Y-%m")
    _saldo_s = _sel["previsto"] - _sel["ejecutado"]

    def _delta_de(val, prev):
        # Un mes sin terminar no se compara contra uno completo.
        if _en_curso or prev <= 0: return ""
        pct = (val - prev) / prev * 100
        ic = "▲" if pct > 0 else "▼"; c = "#dc2626" if pct > 0 else "#16a34a"
        return (f'<div style="font-size:.7rem;color:{c};font-weight:700;margin-top:2px;">'
                f'{ic} {abs(pct):.1f}% vs {_lbl_de(_prev_de)}</div>')

    def _kpi_per(tit, val, sub, clr, dh="", tip=""):
        tt = f' title="{tip}"' if tip else ""
        ti = ' <span style="opacity:.5;cursor:help;font-size:.68rem;">&#9432;</span>' if tip else ""
        return (f'<div style="background:#fff;border-radius:9px;box-shadow:0 1px 6px rgba(0,0,0,.07);'
                f'padding:14px 16px;flex:1;min-width:130px;border-left:4px solid {clr};"{tt}>'
                f'<div style="font-size:.68rem;color:#6b7280;font-weight:700;text-transform:uppercase;">{tit}{ti}</div>'
                f'<div style="font-size:1.15rem;font-weight:900;color:{clr};margin:4px 0 1px;">{val}</div>'
                f'<div style="font-size:.68rem;color:#9ca3af;">{sub}</div>{dh}</div>')

    _all_meses_de = sorted({*flujo, _hoy_de.strftime("%Y-%m")}, reverse=True)[:18]
    _opts_mes_de = "".join(
        f'<option value="{m}" {"selected" if m == _mes_fil else ""}>{_lbl_de(m)}</option>'
        for m in _all_meses_de
    )
    _nota_mes = " (mes en curso, parcial)" if _en_curso else ""
    _kpi_per_html = (
        _kpi_per("CD Previsto mensual", _m(_sel["previsto"]), "mes completo según cronograma", "#16a34a",
                 _delta_de(_sel["previsto"], _ant["previsto"]),
                 "Presupuesto de costo directo repartido por días según la programación de cada OT") +
        _kpi_per("CD Ejecutado mensual", _m(_sel["ejecutado"]), "compras + mano de obra" + _nota_mes, "#dc2626",
                 _delta_de(_sel["ejecutado"], _ant["ejecutado"]), "Sin estructura ni mantenimiento") +
        _kpi_per("Previsto − ejecutado", _m(abs(_saldo_s)),
                 ("✅ positivo" if _saldo_s >= 0 else "⚠ negativo") + _nota_mes,
                 "#16a34a" if _saldo_s >= 0 else "#dc2626", "",
                 "CD previsto del mes menos CD ejecutado del mes") +
        _kpi_per("Estructura", _m(_sel["estructura"]), "mantenimiento + gastos fijos" + _nota_mes, "#f59e0b",
                 _delta_de(_sel["estructura"], _ant["estructura"]),  "Gastos fijos del mes + costos de obras de mantenimiento")
    )

    return f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>Dashboard Ejecutivo — Rentabilidad</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
  <style>
    *{{box-sizing:border-box;}}
    body{{font-family:system-ui,sans-serif;background:#f1f5f9;margin:0;padding:0;}}
    .hdr{{background:linear-gradient(135deg,#1e293b,#334155);color:#fff;padding:16px 24px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;}}
    .hdr h1{{margin:0;font-size:1.1rem;letter-spacing:-.01em;}}
    .hdr a{{color:#fff;text-decoration:none;font-size:.8rem;background:rgba(255,255,255,.15);padding:5px 11px;border-radius:6px;}}
    .hdr a:hover{{background:rgba(255,255,255,.28);}}
    .body{{padding:18px;display:flex;flex-direction:column;gap:18px;}}
    .section-title{{font-size:.8rem;letter-spacing:.1em;text-transform:uppercase;font-weight:800;padding:11px 16px;border-radius:8px;box-shadow:0 1px 4px rgba(15,23,42,.08);display:flex;align-items:center;gap:10px;margin-top:6px;}}
    .section-title .nivel-badge{{display:inline-flex;align-items:center;justify-content:center;min-width:26px;height:26px;border-radius:6px;font-size:.72rem;font-weight:900;padding:0 7px;flex-shrink:0;letter-spacing:.04em;}}
    .n1{{background:linear-gradient(90deg,#dbeafe 0%,#f0f7ff 100%);border-left:5px solid #1d4ed8;color:#1e3a5f;}}.n1 .nivel-badge{{background:#1d4ed8;color:#fff;}}
    .n2{{background:linear-gradient(90deg,#fef3c7 0%,#fffbeb 100%);border-left:5px solid #d97706;color:#78350f;}}.n2 .nivel-badge{{background:#d97706;color:#fff;}}
    .n3{{background:linear-gradient(90deg,#dcfce7 0%,#f0fdf4 100%);border-left:5px solid #16a34a;color:#14532d;}}.n3 .nivel-badge{{background:#16a34a;color:#fff;}}
    .n4{{background:linear-gradient(90deg,#ffedd5 0%,#fff7ed 100%);border-left:5px solid #ea580c;color:#7c2d12;}}.n4 .nivel-badge{{background:#ea580c;color:#fff;}}
    .kpi-row{{display:flex;flex-wrap:wrap;gap:12px;}}
    .card{{background:#fff;border-radius:12px;box-shadow:0 2px 10px rgba(15,23,42,.06);overflow:hidden;border:1px solid rgba(148,163,184,.18);}}
    .ct{{background:linear-gradient(180deg,#f8fafc,#f1f5f9);border-bottom:1px solid #e5e7eb;padding:11px 16px;font-weight:800;font-size:.86rem;color:#1e293b;letter-spacing:.02em;}}
    .cb{{padding:16px;}}
    .two{{display:grid;grid-template-columns:3fr 2fr;gap:16px;}}
    @media(max-width:800px){{.two{{grid-template-columns:1fr;}}}}
    .three{{display:grid;grid-template-columns:repeat(3,minmax(180px,1fr));gap:16px;}}
    @media(max-width:800px){{.three{{grid-template-columns:1fr;}}}}
    table{{width:100%;border-collapse:collapse;font-size:.83rem;}}
    th{{background:#1e293b;color:#fff;padding:8px 10px;text-align:left;font-size:.76rem;white-space:nowrap;}}
    td{{padding:7px 10px;border-bottom:1px solid #f1f5f9;vertical-align:middle;}}
    tr:last-child td{{border-bottom:none;}}
    tr:hover td{{background:#f8fafc;}}
    .resumen{{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:8px;}}
    .resumen li{{padding:8px 12px;background:#f8fafc;border-left:3px solid #6366f1;border-radius:0 6px 6px 0;font-size:.85rem;color:#1e293b;}}
  </style>
</head>
<body>
  <div class="hdr">
    <div>
      <h1>📊 Dashboard Ejecutivo de Rentabilidad de Obras</h1>
      <div style="font-size:.74rem;opacity:.7;margin-top:2px;">Visión consolidada · {n_obras} obras · costos sin impuestos</div>
    </div>
    <div style="display:flex;gap:7px;flex-wrap:wrap;">
      <a href="/modulo/economico/reporte-economico" style="background:rgba(234,88,12,.85);font-weight:700;">🖨 Reporte Económico</a>
      <a href="/modulo/economico/curva-s" style="background:rgba(99,102,241,.3);font-weight:700;">📉 Curva S / EVM</a>
      <a href="/modulo/economico">← Módulo Económico</a>
      <a href="/">Inicio</a>
    </div>
  </div>

  <div class="body">

    <div class="section-title n1"><span class="nivel-badge">N1</span>CONTROL DE PRODUCCIÓN · COSTOS DIRECTOS</div>

    <div class="kpi-row">{kpi_html}</div>

    <div class="card" style="border-top:3px solid #dc2626;">
      <div class="ct" style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;">
        <span>📅 Balance por períodos</span>
        <form method="get" style="margin:0;display:flex;align-items:center;gap:8px;">
          <label style="font-size:.78rem;color:#6b7280;font-weight:600;">Mes:</label>
          <select name="mes" onchange="this.form.submit()"
            style="padding:5px 9px;border:1px solid #d1d5db;border-radius:6px;font-size:.83rem;background:#fff;">
            {_opts_mes_de}
          </select>
          <span style="font-size:.72rem;color:#9ca3af;">vs {_lbl_de(_prev_de)}</span>
          <a href="/modulo/economico/flujo-caja?mes={_mes_fil}"
             style="font-size:.75rem;background:#fef2f2;color:#dc2626;padding:4px 9px;border-radius:5px;text-decoration:none;font-weight:600;">
            📈 Ver flujo completo →
          </a>
        </form>
      </div>
      <div class="cb"><div style="display:flex;flex-wrap:wrap;gap:12px;">{_kpi_per_html}</div></div>
    </div>

    <div class="two">
      <div class="card">
        <div class="ct">📋 Estado de cada obra</div>
        <div style="overflow-x:auto;">
          <table>
            <thead><tr>
              <th>Obra</th><th>Cliente</th>
              <th style="min-width:110px;">Av. Físico <span title="Ponderado por kg y proceso, calculado desde los controles" style="cursor:help;opacity:.7;font-weight:400;">ⓘ</span></th>
              <th style="min-width:110px;">Av. Económico <span title="Costo directo ejecutado / costo directo previsto × 100" style="cursor:help;opacity:.7;font-weight:400;">ⓘ</span></th>
              <th style="text-align:right;">Margen de obra</th>
              <th style="text-align:right;">Margen neto</th>
              <th style="text-align:right;">Costos directos previstos</th>
              <th style="text-align:right;">Costo directo ejecutado</th>
              <th style="text-align:right;">Costo directo proyectado</th>
              <th style="text-align:center;">Estado</th>
            </tr></thead>
            <tbody>{tabla_obras}</tbody>
          </table>
        </div>
      </div>
      <div class="card">
        <div class="ct">🚦 Semáforos de obra</div>
        <div class="cb" style="display:flex;flex-direction:column;gap:8px;">
          {semaforos_html}
        </div>
      </div>
    </div>

    <div class="card">
      <div class="ct">📈 Avance físico vs Avance económico — Todas las obras</div>
      <div class="cb" style="position:relative;height:220px;">
        <canvas id="chartAvance"></canvas>
      </div>
    </div>

    <div class="card">
      <div class="ct">💵 Costos directos previstos vs Costo directo ejecutado — por obra</div>
      <div style="padding:6px 16px 0;font-size:.75rem;color:#6b7280;">
        Verde = bajo presupuesto (ejecutado ≤ previsto). Rojo = costo ejecutado supera el previsto.
      </div>
      <div class="cb" style="position:relative;height:260px;">
        <canvas id="chartIngEgr"></canvas>
      </div>
    </div>

    <div class="section-title n2"><span class="nivel-badge">N2</span>CONTROL DE ESTRUCTURA · GASTOS GENERALES</div>

    <div class="three">
      <div class="card" style="border-top:4px solid #2563eb;">
        <div class="ct">GG previstos</div>
        <div class="cb">
          <div style="font-size:1.9rem;font-weight:900;color:#2563eb;">{_m(total_gg_prev)}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">presupuesto de estructura</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #f59e0b;">
        <div class="ct">Estructura real</div>
        <div class="cb">
          <div style="font-size:1.9rem;font-weight:900;color:#b45309;">{_m(total_estructura_real)}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">gastos fijos {_m(total_gf_real)} + mantenimiento {_m(total_mant_real)}</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid {'#16a34a' if saldo_prev >= 0 else '#dc2626'};">
        <div class="ct">Estructura proyectada</div>
        <div class="cb">
          <div style="font-size:1.9rem;font-weight:900;color:{'#166534' if saldo_prev >= 0 else '#991b1b'};">{_m(total_estructura_proy)}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">real + GG pendientes · {_m(abs(saldo_prev))} {'por debajo' if saldo_prev >= 0 else 'por encima'} de lo previsto</div>
        </div>
      </div>
    </div>

    <div class="card" style="margin-top:16px;">
      <div class="ct">📊 % estructura real sobre costo directo real</div>
      <div class="cb" style="display:flex;justify-content:space-between;align-items:end;gap:16px;flex-wrap:wrap;">
        <div>
          <div style="font-size:2rem;font-weight:900;color:#0f172a;">{gg_pct_real_cd:.1f}%</div>
          <div style="font-size:.76rem;color:#64748b;">relación sobre costo directo real total</div>
        </div>
        <div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:10px 14px;font-size:.82rem;color:#475569;">
          Costo directo real: <b>{_m(costo_cd)}</b>
        </div>
      </div>
    </div>

    <div class="card" style="margin-top:16px;">
      <div class="ct">📉 Estructura real vs GG previstos distribuidos — por mes</div>
      <div class="cb" style="position:relative;height:260px;">
        <canvas id="chartGGMensual"></canvas>
      </div>
    </div>

    <div class="section-title n3"><span class="nivel-badge">N3</span>RESULTADO ECONÓMICO · RENTABILIDAD DE OBRA</div>

    <div class="three">
      <div class="card" style="border-top:4px solid #0ea5e9;">
        <div class="ct">Precio de venta</div>
        <div class="cb">
          <div style="font-size:1.8rem;font-weight:900;color:#0369a1;">{_m(pv_total)}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">impuestos previstos {_m(total['p']['imp'])}</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #10b981;">
        <div class="ct">Costo directo previsto</div>
        <div class="cb">
          <div style="font-size:1.8rem;font-weight:900;color:#047857;">{_m(costo_cd_prev)}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">base de presupuesto</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #f59e0b;">
        <div class="ct">Costo directo proyectado</div>
        <div class="cb">
          <div style="font-size:1.8rem;font-weight:900;color:#b45309;">{_m(total['proy']['cd'])}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">estimado al cierre</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #8b5cf6;">
        <div class="ct">Estructura proyectada</div>
        <div class="cb">
          <div style="font-size:1.8rem;font-weight:900;color:#6d28d9;">{_m(total['estructura'])}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">al cierre</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #14b8a6;">
        <div class="ct">Margen de obra</div>
        <div class="cb">
          <div style="font-size:1.8rem;">{_doble(total, "obra")}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">(venta − impuestos − costo directo) / venta</div>
        </div>
      </div>
      <div class="card" style="border-top:4px solid #64748b;">
        <div class="ct">Margen neto</div>
        <div class="cb">
          <div style="font-size:1.8rem;">{_doble(total, "neto")}</div>
          <div style="font-size:.76rem;color:#64748b;margin-top:6px;">además resta la estructura</div>
        </div>
      </div>
    </div>

    <div class="card" style="margin-top:16px;">
      <div class="ct">📉 Ranking de desvíos por rubro (mayor desvío al cierre primero)</div>
      <div style="overflow-x:auto;">
        <table>{_THEAD_RUBROS}<tbody>{ranking_html}</tbody></table>
      </div>
    </div>
    <div class="card">
      <div class="ct">📝 Resumen ejecutivo</div>
      <div class="cb">
        <div style="font-size:.8rem;font-weight:700;color:#374151;margin-bottom:10px;">Resumen de situación actual</div>
        <ul class="resumen">{resumen_html}</ul>
      </div>
    </div>

    <div class="section-title n4"><span class="nivel-badge">N4</span>COSTOS DE MANTENIMIENTO</div>
    {mant_panel_html}

    <div class="card" style="border-top:3px solid #f59e0b; margin-top:16px;">
      <div class="ct" style="background:#fefce8;color:#92400e;">
        ⚖️ Distribución de la estructura por obra
        <span style="font-size:.72rem;font-weight:400;color:#a16207;margin-left:8px;">
          {_m(total_estructura_proy)} repartidos según el costo directo proyectado
        </span>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead><tr>
            <th>Obra</th>
            <th style="text-align:right;">CD proyectado</th>
            <th style="text-align:right;">% del total</th>
            <th style="text-align:right;background:#fef3c7;color:#92400e;">Estructura asignada</th>
            <th style="text-align:right;">CD + estructura</th>
            <th style="text-align:right;">Precio de Venta</th>
            <th style="text-align:right;">Margen de obra (proy.)</th>
            <th style="text-align:right;">Margen neto (proy.)</th>
          </tr></thead>
          <tbody>
            {dist_rows_html}
            <tr style="background:#f1f5f9;font-weight:700;border-top:2px solid #cbd5e1;">
              <td>TOTAL</td>
              <td style="text-align:right;">{_m(total['proy']['cd'])}</td>
              <td style="text-align:right;">100%</td>
              <td style="text-align:right;color:#f59e0b;">{_m(total['estructura'])}</td>
              <td style="text-align:right;">{_m(total['proy']['cd'] + total['estructura'])}</td>
              <td style="text-align:right;">{_m(pv_total)}</td>
              <td style="text-align:right;">{_mg(mg_obra)}</td>
              <td style="text-align:right;">{_mg(mg_neto)}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <div style="padding:10px 16px;font-size:.74rem;color:#6b7280;border-top:1px solid #e5e7eb;">
        <b>Estructura al cierre</b> = gastos fijos cargados + mantenimiento + gastos generales previstos para el trabajo que falta.
      </div>
    </div>

  </div>

  <script>
  (function() {{
    // Chart 1: Avance
    const ctx1 = document.getElementById('chartAvance').getContext('2d');
    new Chart(ctx1, {{
      type: 'bar',
      data: {{
        labels: {chart_labels_js},
        datasets: [
          {{
            label: 'Avance Físico %',
            data: {chart_af_js},
            backgroundColor: 'rgba(59,130,246,0.7)',
            borderColor: 'rgba(59,130,246,1)',
            borderWidth: 1, borderRadius: 4,
          }},
          {{
            label: 'Avance Económico %',
            data: {chart_ae_js},
            backgroundColor: 'rgba(239,68,68,0.6)',
            borderColor: 'rgba(239,68,68,1)',
            borderWidth: 1, borderRadius: 4,
          }}
        ]
      }},
      options: {{
        responsive: true, maintainAspectRatio: false,
        plugins: {{
          legend: {{ position: 'top', labels: {{ font: {{ size: 11 }} }} }},
          tooltip: {{ callbacks: {{ label: c => ` ${{c.dataset.label}}: ${{c.parsed.y.toFixed(1)}}%` }} }}
        }},
        scales: {{
          y: {{ beginAtZero: true, max: 110,
                ticks: {{ callback: v => v + '%', font: {{ size: 10 }} }},
                grid: {{ color: '#f1f5f9' }} }},
          x: {{ ticks: {{ font: {{ size: 10 }} }} }}
        }}
      }}
    }});

    // Chart 2: Costos directos previstos vs ejecutados por obra
    const ctx2 = document.getElementById('chartIngEgr').getContext('2d');
    new Chart(ctx2, {{
      type: 'bar',
      data: {{
        labels: {chart2_labels_js},
        datasets: [
          {{
            label: 'Costos directos previstos',
            data: {chart2_pv_js},
            backgroundColor: 'rgba(99,102,241,0.7)',
            borderColor: 'rgba(99,102,241,1)',
            borderWidth: 1, borderRadius: 4,
          }},
          {{
            label: 'Costo directo ejecutado',
            data: {chart2_costo_js},
            backgroundColor: {chart2_colors_js},
            borderWidth: 1, borderRadius: 4,
          }}
        ]
      }},
      options: {{
        responsive: true, maintainAspectRatio: false,
        plugins: {{
          legend: {{ position: 'top', labels: {{ font: {{ size: 11 }} }} }},
          tooltip: {{
            callbacks: {{
              label: c => ` ${{c.dataset.label}}: ${{(c.parsed.y/1000000).toFixed(2)}} M`
            }}
          }}
        }},
        scales: {{
          y: {{
            beginAtZero: true,
            ticks: {{ callback: v => '$' + (v/1000000).toFixed(1) + 'M', font: {{ size: 10 }} }},
            grid: {{ color: '#f1f5f9' }}
          }},
          x: {{ ticks: {{ font: {{ size: 10 }}, maxRotation: 45 }} }}
        }}
      }}
    }});

    // Chart 3: Gastos fijos reales vs GG previstos por mes
    const ctx3 = document.getElementById('chartGGMensual').getContext('2d');
    new Chart(ctx3, {{
      type: 'bar',
      data: {{
        labels: {gg_evo_labels_js},
        datasets: [
          {{
            type: 'bar',
            label: 'Gastos fijos reales',
            data: {gg_evo_data_js},
            backgroundColor: 'rgba(245, 158, 11, 0.7)',
            borderColor: 'rgba(217, 119, 6, 1)',
            borderWidth: 1,
            borderRadius: 4,
            order: 2
          }},
          {{
            type: 'line',
            label: 'GG previsto (dist. mensual)',
            data: {gg_prev_mes_js},
            borderColor: 'rgba(37, 99, 235, 1)',
            backgroundColor: 'rgba(37, 99, 235, 0.08)',
            borderWidth: 2,
            pointRadius: 4,
            fill: false,
            tension: 0,
            order: 1
          }}
        ]
      }},
      options: {{
        responsive: true,
        maintainAspectRatio: false,
        plugins: {{
          legend: {{ display: true, position: 'top', labels: {{ font: {{ size: 11 }} }} }},
          tooltip: {{ callbacks: {{ label: c => ` ${{c.dataset.label}}: ${{(c.parsed.y/1000000).toFixed(2)}} M` }} }}
        }},
        scales: {{
          y: {{
            beginAtZero: true,
            ticks: {{ callback: v => '$' + (v/1000000).toFixed(1) + 'M', font: {{ size: 10 }} }},
            grid: {{ color: '#f1f5f9' }}
          }},
          x: {{ ticks: {{ font: {{ size: 10 }}, maxRotation: 35 }} }}
        }}
      }}
    }});

  }})();
  </script>
</body>
</html>"""


# ─────────────────────────────────────────────────────────────────────────────
# REPORTE ECONÓMICO — PDF gerencial (dashboard + curva S + flujo de caja)
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/reporte-economico")
def economico_reporte_economico():
    try:
        return _reporte_economico_impl()
    except Exception as _exc:
        import traceback as _tb; _err = _tb.format_exc(); print(_err)
        return (f'<h2 style="font-family:sans-serif;color:#dc2626">Error en Reporte Económico</h2>'
                f'<pre style="background:#fef2f2;padding:16px;font-size:.78rem;border-radius:8px;'
                f'overflow:auto;max-width:960px;margin:20px auto;">{html_lib.escape(_err)}</pre>'
                f'<a href="/modulo/economico/dashboard-ejecutivo" style="margin:20px;display:inline-block;">← Volver</a>'), 500


def _reporte_economico_impl():
    db = get_db(); _ensure_schema(db)
    import datetime as _dtrpt, json as _jrpt

    _today = _dtrpt.date.today()
    obra_fil = (request.args.get("obra") or "").strip()
    _mes_hoy = _today.strftime("%Y-%m")
    _MESES = ["Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"]
    def _lbl_m(m):
        try: return f"{_MESES[int(m[5:7])-1]} {m[:4]}"
        except Exception: return m

    # ── obras a analizar ──────────────────────────────────────────────────────
    datos = _datos(db)
    productivas = [o for o in datos["ots"].values() if not o["mant"]]
    all_obras_rpt = sorted({o["obra"] for o in productivas})
    if obra_fil in all_obras_rpt:
        ots_rpt = [o for o in productivas if o["obra"] == obra_fil]
    else:
        obra_fil = ""
        ots_rpt = productivas

    obra_opts_rpt = '<option value="">📊 Todas las obras (Portfolio)</option>' + "".join(
        f'<option value="{_E(o)}" {"selected" if o == obra_fil else ""} >{_E(o)}</option>'
        for o in all_obras_rpt
    )
    subtitulo_rpt = f"Obra: {obra_fil}" if obra_fil else f"{len(all_obras_rpt)} obras"

    obra_groups: dict = {}
    for o in ots_rpt:
        obra_groups.setdefault(o["obra"], []).append(o)

    obras_data_rpt = []
    for obra_key in sorted(obra_groups.keys()):
        agg = eco.resumen(obra_groups[obra_key])
        sem_em, sem_bg, sem_tc, sem_lbl, sem_det = _semaforo(agg)
        obras_data_rpt.append({
            "obra": obra_key, "cliente": obra_groups[obra_key][0]["cliente"],
            "af": agg["avf"], "ae": agg["ave"],
            "sem_em": sem_em, "sem_bg": sem_bg, "sem_tc": sem_tc,
            "sem_lbl": sem_lbl, "sem_det": sem_det, "agg": agg,
        })

    n_obras_rpt = len(obras_data_rpt)
    if n_obras_rpt == 0:
        return "<p>Sin datos para generar el reporte.</p><a href='/modulo/economico/dashboard-ejecutivo'>← Volver</a>"

    total = eco.resumen(ots_rpt)
    _pv_tot = total["p"]["pv"]
    mg_obra, mg_neto = total["margen_obra"], total["margen_neto"]
    costo_cd_rpt = total["r"]["cd"]
    n_riesgo_rpt = sum(1 for o in obras_data_rpt if o["sem_lbl"] in ("Crítico", "Atención"))
    n_ok_rpt = sum(1 for o in obras_data_rpt if o["sem_lbl"] == "En control")

    # ── tabla obras ───────────────────────────────────────────────────────────
    def _mc_r(pct):
        if pct is None:
            return "#6b7280"
        return "#166534" if pct >= 15 else ("#92400e" if pct >= 8 else "#991b1b")

    tabla_rpt = ""
    for o in obras_data_rpt:
        agg = o["agg"]
        tabla_rpt += f"""<tr>
          <td style="font-weight:700;color:#e36c09;">{_E(o['obra'])}</td>
          <td style="font-size:.78rem;color:#6b7280;">{_E(o['cliente'])}</td>
          <td style="text-align:center;">{o['af']:.1f}%</td>
          <td style="text-align:center;">{o['ae']:.1f}%</td>
          <td style="text-align:right;">{_doble(agg, "obra")}</td>
          <td style="text-align:right;">{_doble(agg, "neto")}</td>
          <td style="text-align:right;">{_m(agg['p']['pv'])}</td>
          <td style="text-align:right;">{_m(agg['r']['cd'])}</td>
          <td style="text-align:right;">{_m(agg['proy']['cd'])}</td>
          <td style="text-align:center;font-size:1.2rem;">{o['sem_em']}</td>
        </tr>"""
    tabla_rpt += f"""<tr style="background:#f1f5f9;font-weight:700;border-top:2px solid #cbd5e1;">
      <td colspan="2">TOTAL ({n_obras_rpt} obras)</td><td></td><td></td>
      <td style="text-align:right;">{_doble(total, "obra")}</td>
      <td style="text-align:right;">{_doble(total, "neto")}</td>
      <td style="text-align:right;">{_m(_pv_tot)}</td>
      <td style="text-align:right;">{_m(costo_cd_rpt)}</td>
      <td style="text-align:right;">{_m(total['proy']['cd'])}</td>
      <td></td>
    </tr>"""

    # ── semáforos ─────────────────────────────────────────────────────────────
    semafs_rpt = ""
    for o in obras_data_rpt:
        semafs_rpt += (f'<div style="background:{o["sem_bg"]};border:1px solid {o["sem_tc"]}33;'
                       f'border-radius:8px;padding:10px 14px;display:flex;align-items:center;gap:10px;">'
                       f'<span style="font-size:1.5rem;">{o["sem_em"]}</span>'
                       f'<div><div style="font-weight:700;color:{o["sem_tc"]};font-size:.88rem;">{_E(o["obra"])}</div>'
                       f'<div style="font-size:.73rem;color:{o["sem_tc"]};">{_E(o["sem_det"])}</div></div>'
                       f'<div style="margin-left:auto;text-align:right;">'
                       f'<div style="font-size:.68rem;color:#6b7280;">Margen de obra proy.</div>'
                       f'<div style="font-weight:800;color:{o["sem_tc"]};">{_mg(o["agg"]["margen_obra"])}</div>'
                       f'</div></div>')

    # ── EVM ───────────────────────────────────────────────────────────────────
    ev = eco.evm(ots_rpt)
    serie = eco.series_evm(ots_rpt)

    _evm_tabla_rows = ""
    for i in range(max(0, serie["hoy"] - 11), serie["hoy"] + 1):
        _sel_row = "font-weight:700;background:#f0f7ff;" if i == serie["hoy"] else ""
        _evm_tabla_rows += f"""<tr style="{_sel_row}">
          <td>{_lbl_m(serie['meses'][i])}</td>
          <td style="text-align:right;color:#6366f1;">{_m(serie['pv'][i])}</td>
          <td style="text-align:right;color:#0891b2;">{_m(serie['ev'][i])}</td>
          <td style="text-align:right;color:#dc2626;">{_m(serie['ac'][i])}</td>
        </tr>"""

    # ── flujo de caja mensual ─────────────────────────────────────────────────
    # Con filtro de obra solo se muestran los egresos de esa obra.
    flujo = eco.flujo_mensual(datos if not obra_fil else {
        "ots": {o["ot_id"]: o for o in ots_rpt}, "gastos_fijos_mes": {}
    })
    flujo = {m: v for m, v in flujo.items() if m <= _mes_hoy and v["total"]}
    _all_meses_rpt = list(flujo)

    _fc_rows_html = ""
    _acum_e = 0.0
    for _m_r, v in flujo.items():
        _acum_e += v["total"]
        _sel = "font-weight:700;background:#fff7ed;" if _m_r == _mes_hoy else ""
        _fc_rows_html += f"""<tr style="{_sel}">
          <td>{_lbl_m(_m_r)}{" ←" if _m_r == _mes_hoy else ""}</td>
          <td style="text-align:right;color:#dc2626;">{_m(v['total'])}</td>
          <td style="text-align:right;">{_m(v['mo'])}</td>
          <td style="text-align:right;">{_m(v['compras'])}</td>
          <td style="text-align:right;color:#f59e0b;">{_m(v['estructura'])}</td>
          <td style="text-align:right;color:#374151;">{_m(_acum_e)}</td>
        </tr>"""
    _fc_rows_html += f"""<tr style="background:#1e293b;color:#fff;font-weight:700;">
      <td>TOTAL ({len(_all_meses_rpt)} meses)</td>
      <td style="text-align:right;">{_m(_acum_e)}</td>
      <td style="text-align:right;">{_m(sum(v['mo'] for v in flujo.values()))}</td>
      <td style="text-align:right;">{_m(sum(v['compras'] for v in flujo.values()))}</td>
      <td style="text-align:right;">{_m(sum(v['estructura'] for v in flujo.values()))}</td>
      <td style="text-align:right;">{_m(_acum_e)}</td>
    </tr>"""

    # ── resumen ejecutivo ─────────────────────────────────────────────────────
    _res_items = [
        f"{n_obras_rpt} obra{'s' if n_obras_rpt!=1 else ''} analizada{'s' if n_obras_rpt!=1 else ''}.",
        f"{n_ok_rpt} obra{'s' if n_ok_rpt!=1 else ''} dentro del presupuesto · {n_riesgo_rpt} con desvío.",
        f"Con lo gastado a hoy: margen de obra {_mg(total['margen_obra_hoy'])} · neto {_mg(total['margen_neto_hoy'])}.",
        f"Margen de obra proyectado: {_mg(mg_obra)} · margen neto: {_mg(mg_neto)}.",
        f"Precio de venta total: {_m(_pv_tot)}.",
        f"Costo directo ejecutado: {_m(costo_cd_rpt)} · proyectado al cierre: {_m(total['proy']['cd'])}.",
    ]
    if total["sin_ppto"]:
        _res_items.append("OT con costos y sin presupuesto (incluidas en el costo): "
                          + ", ".join(f"OT {x}" for x in total["sin_ppto"]) + ".")
    if ev["bac"] > 0:
        _res_items += [
            f"EVM — BAC: {_m(ev['bac'])} · EV: {_m(ev['ev'])} · AC: {_m(ev['ac'])}.",
            f"SPI = {_idx(ev['spi'])} · CPI = {_idx(ev['cpi'])} · Completado = {ev['avance']:.1f}%.",
        ]
    _res_html = "".join(f"<li>{_E(it)}</li>" for it in _res_items)

    # ── EVM semáforos Q&A ─────────────────────────────────────────────────────
    _qa_rpt = "".join(
        f'<div style="background:#fff;border-radius:9px;box-shadow:0 1px 6px rgba(0,0,0,.07);'
        f'padding:14px 16px;flex:1;min-width:200px;border-left:5px solid {c};">'
        f'<div style="font-size:.68rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:3px;">{q}</div>'
        f'<div style="font-size:1rem;font-weight:900;color:{c};margin-bottom:2px;">{em} {lbl}</div>'
        f'<div style="font-size:.83rem;font-weight:700;color:{c};margin-bottom:3px;">{val}</div>'
        f'<div style="font-size:.74rem;color:#6b7280;">{det}</div></div>'
        for q, em, lbl, val, det, c in _tarjetas_evm(ev)
    )

    # ── ficha resumen superior ────────────────────────────────────────────────
    _fecha_rpt = _today.strftime("%d de %B de %Y")
    _ficha_rpt = f"""
    <div style="background:#fff;border:1px solid #e5e7eb;border-top:none;">
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;">
        <div style="padding:10px 16px;border-right:1px solid #e5e7eb;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Portfolio / Obra</span>
          <span style="display:block;font-size:1rem;font-weight:700;color:#e36c09;">{_E(obra_fil) if obra_fil else f'Portfolio completo ({n_obras_rpt} obras)'}</span>
        </div>
        <div style="padding:10px 16px;border-right:1px solid #e5e7eb;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Precio de Venta Total</span>
          <span style="display:block;font-size:1rem;font-weight:700;color:#1e3a5f;">{_m(_pv_tot)}</span>
        </div>
        <div style="padding:10px 16px;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Margen neto</span>
          <span style="display:block;font-size:1rem;">{_doble(total, "neto")}</span>
        </div>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr 1fr;border-top:1px solid #e5e7eb;">
        <div style="padding:10px 16px;border-right:1px solid #e5e7eb;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Fecha de emisión</span>
          <span style="display:block;font-size:.9rem;font-weight:700;">{_fecha_rpt}</span>
        </div>
        <div style="padding:10px 16px;border-right:1px solid #e5e7eb;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Costo directo ejecutado</span>
          <span style="display:block;font-size:.9rem;font-weight:700;">{_m(costo_cd_rpt)}</span>
        </div>
        <div style="padding:10px 16px;">
          <span style="display:block;font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:2px;">Obras con desvío</span>
          <span style="display:block;font-size:.9rem;font-weight:700;color:{'#991b1b' if n_riesgo_rpt>0 else '#166534'};">{n_riesgo_rpt} de {n_obras_rpt}</span>
        </div>
      </div>
    </div>"""

    # ── KPIs de rentabilidad (N3) ───────────────────────────────────────────────
    _ranking_html_rpt = _filas_rubros(total, por_desvio=True)

    # ── chart data ────────────────────────────────────────────────────────────
    _chart_meses_fc = _all_meses_rpt[-18:]
    _acum_fc = 0.0; _acum_fc_ser = []
    for _m_fc in _chart_meses_fc:
        _acum_fc += flujo[_m_fc]["total"]; _acum_fc_ser.append(round(_acum_fc))

    return f"""<!DOCTYPE html><html lang="es"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Reporte Económico — {_E(obra_fil) if obra_fil else 'Portfolio'}</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
*{{box-sizing:border-box;}}body{{font-family:Arial,Helvetica,sans-serif;background:#f8f9fa;margin:0;padding:0;font-size:13px;color:#1f2937;}}
.report-wrap{{max-width:980px;margin:0 auto;padding:16px 14px 40px;}}
.rpt-header{{background:linear-gradient(135deg,#c95a06 0%,#e36c09 60%,#f59e0b 100%);color:#fff;border-radius:10px 10px 0 0;padding:16px 22px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;}}
.rpt-header-left{{display:flex;align-items:center;gap:14px;}}
.rpt-header-logo{{height:42px;background:#fff;border-radius:6px;padding:4px 8px;object-fit:contain;}}
.rpt-title{{font-size:14px;font-weight:700;text-shadow:0 1px 2px rgba(0,0,0,.2);}}
.rpt-subtitle{{font-size:11px;opacity:.88;margin-top:2px;}}
.rpt-header-right{{text-align:right;font-size:11px;opacity:.85;}}
.rpt-badge{{display:inline-block;padding:3px 10px;border-radius:20px;font-size:10px;font-weight:700;background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.4);margin-bottom:3px;}}
.sec-lbl{{font-size:.76rem;letter-spacing:.1em;text-transform:uppercase;font-weight:800;padding:9px 14px;border-radius:7px;margin:16px 0 10px;display:flex;align-items:center;gap:9px;}}
.sec-lbl .nb{{display:inline-flex;align-items:center;justify-content:center;min-width:22px;height:22px;border-radius:5px;font-size:.7rem;font-weight:900;padding:0 6px;}}
.n1{{background:linear-gradient(90deg,#dbeafe,#f0f7ff);border-left:5px solid #1d4ed8;color:#1e3a5f;}}.n1 .nb{{background:#1d4ed8;color:#fff;}}
.n2{{background:linear-gradient(90deg,#fef3c7,#fffbeb);border-left:5px solid #d97706;color:#78350f;}}.n2 .nb{{background:#d97706;color:#fff;}}
.n3{{background:linear-gradient(90deg,#dcfce7,#f0fdf4);border-left:5px solid #16a34a;color:#14532d;}}.n3 .nb{{background:#16a34a;color:#fff;}}
.card{{background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);overflow:hidden;border:1px solid rgba(148,163,184,.18);margin-bottom:14px;}}
.ct{{background:#f8fafc;border-bottom:1px solid #e5e7eb;padding:10px 14px;font-weight:800;font-size:.85rem;color:#1e293b;}}
.cb{{padding:14px;}}
.kpi-row{{display:flex;flex-wrap:wrap;gap:10px;margin-bottom:14px;}}
.kpi-box{{background:#fff;border-radius:9px;box-shadow:0 1px 5px rgba(0,0,0,.06);padding:13px 16px;flex:1;min-width:140px;border-left:4px solid #e5e7eb;}}
.kpi-val{{font-size:1.35rem;font-weight:900;line-height:1;margin:5px 0 2px;}}
.kpi-lbl{{font-size:.7rem;color:#6b7280;text-transform:uppercase;font-weight:700;letter-spacing:.04em;}}
.kpi-sub{{font-size:.7rem;color:#9ca3af;margin-top:1px;}}
table{{width:100%;border-collapse:collapse;font-size:.82rem;}}
th{{background:#1e293b;color:#fff;padding:7px 9px;text-align:left;font-size:.75rem;white-space:nowrap;}}
td{{padding:6px 9px;border-bottom:1px solid #f1f5f9;vertical-align:middle;}}
tr:last-child td{{border-bottom:none;}}tr:hover td{{background:#f8fafc;}}
.resumen{{list-style:none;margin:0;padding:0;display:flex;flex-direction:column;gap:7px;}}
.resumen li{{padding:7px 11px;background:#f8fafc;border-left:3px solid #e36c09;border-radius:0 5px 5px 0;font-size:.82rem;}}
.semafs{{display:flex;flex-direction:column;gap:8px;}}
@media print{{
  html,body{{background:#fff;font-size:10.5px;}}
  .no-print{{display:none!important;}}
  .report-wrap{{max-width:100%;padding:0;}}
  .card{{box-shadow:none;border:1px solid #e5e7eb;break-inside:avoid;page-break-inside:avoid;}}
  .rpt-header{{border-radius:0;background:transparent!important;color:#111!important;border-top:3px solid #e36c09;border-bottom:2px solid #e2e8f0;padding:10px 0 8px;}}
  .rpt-title,.rpt-subtitle,.rpt-header-right{{color:#111!important;text-shadow:none!important;}}
  .rpt-badge{{background:#fff7ed!important;color:#9a3412!important;border:1px solid #fdba74!important;}}
  th{{background:#e5e7eb!important;color:#111!important;}}
  .kpi-box{{box-shadow:none;border:1px solid #e5e7eb;break-inside:avoid;}}
  .kpi-row,.sec-lbl+div{{break-inside:avoid;page-break-inside:avoid;}}
  .sec-lbl{{break-before:page;page-break-before:always;margin-top:0;}}
  .rpt-header+div{{break-before:avoid;page-break-before:avoid;}}
  .semafs{{break-inside:avoid;}}
  .resumen{{break-inside:avoid;}}
  @page{{size:A4;margin:12mm 12mm 14mm 12mm;}}
  *{{-webkit-print-color-adjust:exact!important;print-color-adjust:exact!important;}}
}}
</style></head><body>
<div class="report-wrap">

  <!-- Controles (no imprime) -->
  <div class="no-print" style="display:flex;gap:10px;margin-bottom:12px;align-items:center;flex-wrap:wrap;">
    <button onclick="window.print()" style="padding:8px 20px;background:#e36c09;color:#fff;border:none;border-radius:8px;font-weight:700;cursor:pointer;font-size:13px;">🖨 Imprimir / Guardar PDF</button>
    <a href="/modulo/economico/dashboard-ejecutivo" style="display:inline-flex;align-items:center;gap:6px;padding:8px 16px;background:#1e293b;color:#fff;border-radius:8px;font-size:13px;font-weight:700;text-decoration:none;">← Dashboard</a>
    <form method="get" style="display:flex;align-items:center;gap:8px;">
      <label style="font-size:.82rem;font-weight:700;color:#374151;">Obra:</label>
      <select name="obra" onchange="this.form.submit()" style="padding:6px 10px;border:1px solid #d1d5db;border-radius:6px;font-size:.85rem;">{obra_opts_rpt}</select>
    </form>
  </div>

  <!-- Encabezado -->
  <div class="rpt-header">
    <div class="rpt-header-left">
      <img src="/logo-a3" alt="A3" class="rpt-header-logo">
      <div>
        <div class="rpt-title">REPORTE ECONÓMICO DE GESTIÓN DE OBRAS</div>
        <div class="rpt-subtitle">{subtitulo_rpt} &nbsp;|&nbsp; Emitido el {_today.strftime('%d/%m/%Y')}</div>
      </div>
    </div>
    <div class="rpt-header-right">
      <div><span class="rpt-badge">USO INTERNO — GERENCIA</span></div>
      <div>{_today.strftime('%d %b %Y')}</div>
    </div>
  </div>
  {_ficha_rpt}

  <!-- SECCIÓN 1 -->
  <div class="sec-lbl n1"><span class="nb">N1</span>CONTROL DE PRODUCCIÓN · COSTOS DIRECTOS</div>
  <div class="kpi-row">
    <div class="kpi-box" style="border-left-color:{'#991b1b' if n_riesgo_rpt>0 else '#166534'};">
      <div class="kpi-lbl">Obras con desvío</div>
      <div class="kpi-val" style="color:{'#991b1b' if n_riesgo_rpt>0 else '#166534'};">{n_riesgo_rpt} <span style="font-size:.8rem;font-weight:400;">de {n_obras_rpt}</span></div>
      <div class="kpi-sub">{n_ok_rpt} dentro del presupuesto</div>
    </div>
    <div class="kpi-box" style="border-left-color:{_mc_r(mg_obra)};">
      <div class="kpi-lbl">Margen de obra</div>
      <div class="kpi-val">{_doble(total, "obra")}</div>
      <div class="kpi-sub">sin estructura</div>
    </div>
    <div class="kpi-box" style="border-left-color:{_mc_r(mg_neto)};">
      <div class="kpi-lbl">Margen neto</div>
      <div class="kpi-val">{_doble(total, "neto")}</div>
      <div class="kpi-sub">con estructura</div>
    </div>
    <div class="kpi-box" style="border-left-color:#1e293b;">
      <div class="kpi-lbl">Precio de venta total</div>
      <div class="kpi-val" style="color:#1e293b;">{_m(_pv_tot)}</div>
      <div class="kpi-sub">portfolio seleccionado</div>
    </div>
    <div class="kpi-box" style="border-left-color:#3b82f6;">
      <div class="kpi-lbl">Costo directo ejecutado</div>
      <div class="kpi-val" style="color:#1d4ed8;">{_m(costo_cd_rpt)}</div>
      <div class="kpi-sub">acumulado</div>
    </div>
  </div>
  <div class="card">
    <div class="ct">📋 Estado de cada obra</div>
    <div style="overflow-x:auto;"><table>
      <thead><tr><th>Obra</th><th>Cliente</th><th style="text-align:center;">Av. Físico</th><th style="text-align:center;">Av. Económico</th><th style="text-align:right;">Margen obra</th><th style="text-align:right;">Margen neto</th><th style="text-align:right;">Precio Venta</th><th style="text-align:right;">Costo ejecutado</th><th style="text-align:right;">Costo proyectado</th><th style="text-align:center;">Estado</th></tr></thead>
      <tbody>{tabla_rpt}</tbody>
    </table></div>
  </div>
  <div style="display:grid;grid-template-columns:1fr 1fr;gap:14px;margin-bottom:14px;">
    <div class="card">
      <div class="ct">🚦 Semáforos de obra</div>
      <div class="cb"><div class="semafs">{semafs_rpt}</div></div>
    </div>
    <div class="card">
      <div class="ct">📝 Resumen ejecutivo</div>
      <div class="cb"><ul class="resumen">{_res_html}</ul></div>
    </div>
  </div>

  <!-- SECCIÓN 2 -->
  <div class="sec-lbl n2"><span class="nb">N2</span>ANÁLISIS EVM · CURVA S</div>
  <div class="card">
    <div class="ct">🎯 Indicadores de situación EVM</div>
    <div class="cb"><div style="display:flex;flex-wrap:wrap;gap:10px;">{_qa_rpt}</div></div>
  </div>
  <div style="display:grid;grid-template-columns:3fr 2fr;gap:14px;margin-bottom:14px;">
    <div class="card">
      <div class="ct">📈 Curva S — PV · EV · AC acumulados</div>
      <div class="cb" style="position:relative;height:280px;"><canvas id="chartS_rpt"></canvas></div>
      <div style="padding:0 14px 10px;font-size:.72rem;color:#6b7280;display:flex;gap:16px;flex-wrap:wrap;">
        <span style="color:#6366f1;">■ PV planificado</span>
        <span style="color:#0891b2;">■ EV ganado</span>
        <span style="color:#dc2626;">■ AC costo real</span>
        <span style="color:#f59e0b;">- - Proyección EAC</span>
      </div>
      <div style="padding:0 14px 12px;">{_estado_hoy(ev, _today)}</div>
    </div>
    <div class="card">
      <div class="ct">📊 Indicadores EVM clave</div>
      <div class="cb"><table>
        <thead><tr><th>Indicador</th><th style="text-align:right;">Valor</th></tr></thead>
        <tbody>
          <tr><td>BAC — Costo directo previsto</td><td style="text-align:right;font-weight:700;">{_m(ev['bac'])}</td></tr>
          <tr><td>EV — Valor ganado</td><td style="text-align:right;font-weight:700;color:#0891b2;">{_m(ev['ev'])}</td></tr>
          <tr><td>PV — Planificado a hoy</td><td style="text-align:right;font-weight:700;color:#6366f1;">{_m(ev['pv'])}</td></tr>
          <tr><td>AC — Costo real</td><td style="text-align:right;font-weight:700;color:#dc2626;">{_m(ev['ac'])}</td></tr>
          <tr><td>SV — Desvío cronograma (OT programadas)</td><td style="text-align:right;font-weight:700;color:{'#166534' if ev['sv']>=0 else '#991b1b'};">{_m(ev['sv'])}</td></tr>
          <tr><td>SPI — Cronograma (cubre {ev['cobertura_spi']:.0f}%)</td><td style="text-align:right;font-weight:700;color:{_color_indice(ev['spi'])};">{_idx(ev['spi'])}</td></tr>
          <tr><td>CV — Desvío de MO y consumibles</td><td style="text-align:right;font-weight:700;color:{'#166534' if ev['cv']>=0 else '#991b1b'};">{_m(ev['cv'])}</td></tr>
          <tr><td>CPI — MO y consumibles</td><td style="text-align:right;font-weight:700;color:{_color_indice(ev['cpi'])};">{_idx(ev['cpi'])}</td></tr>
          <tr><td>Compras: comprado / presupuestado</td><td style="text-align:right;font-weight:700;">{_m(ev['compras_real'])} / {_m(ev['compras_prev'])}</td></tr>
          <tr><td>EAC — Costo proyectado al cierre</td><td style="text-align:right;font-weight:700;">{_m(ev['eac'])}</td></tr>
          <tr><td>VAC — Variación al cierre</td><td style="text-align:right;font-weight:700;color:{'#166534' if ev['vac']>=0 else '#991b1b'};">{_m(ev['vac'])}</td></tr>
          <tr><td>% Completitud (EV/BAC)</td><td style="text-align:right;font-weight:700;">{ev['avance']:.1f}%</td></tr>
        </tbody>
      </table></div>
    </div>
  </div>
  <div class="card">
    <div class="ct">📅 Serie mensual EVM (últimos 12 meses)</div>
    <div style="overflow-x:auto;"><table>
      <thead><tr><th>Mes</th><th style="text-align:right;color:#a5b4fc;">PV acum.</th><th style="text-align:right;color:#67e8f9;">EV acum.</th><th style="text-align:right;color:#fca5a5;">AC acum.</th></tr></thead>
      <tbody>{_evm_tabla_rows}</tbody>
    </table></div>
  </div>

  <!-- SECCIÓN 3: RENTABILIDAD -->
  <div class="sec-lbl n3"><span class="nb">N3</span>RESULTADO ECONÓMICO · RENTABILIDAD</div>
  <div style="display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:14px;">
    <div class="kpi-box" style="border-left-color:#0ea5e9;">
      <div class="kpi-lbl">Precio de venta</div>
      <div class="kpi-val" style="color:#0369a1;">{_m(_pv_tot)}</div>
      <div class="kpi-sub">impuestos previstos {_m(total['p']['imp'])}</div>
    </div>
    <div class="kpi-box" style="border-left-color:#10b981;">
      <div class="kpi-lbl">Costo directo previsto</div>
      <div class="kpi-val" style="color:#047857;">{_m(total['p']['cd'])}</div>
      <div class="kpi-sub">base de presupuesto</div>
    </div>
    <div class="kpi-box" style="border-left-color:#f59e0b;">
      <div class="kpi-lbl">Costo directo proyectado</div>
      <div class="kpi-val" style="color:#b45309;">{_m(total['proy']['cd'])}</div>
      <div class="kpi-sub">estimado al cierre</div>
    </div>
    <div class="kpi-box" style="border-left-color:#8b5cf6;">
      <div class="kpi-lbl">Estructura asignada</div>
      <div class="kpi-val" style="color:#6d28d9;">{_m(total['estructura'])}</div>
      <div class="kpi-sub">al cierre</div>
    </div>
    <div class="kpi-box" style="border-left-color:{_mc_r(mg_obra)};">
      <div class="kpi-lbl">Margen de obra</div>
      <div class="kpi-val">{_doble(total, "obra")}</div>
      <div class="kpi-sub">venta − impuestos − costo directo</div>
    </div>
    <div class="kpi-box" style="border-left-color:{_mc_r(mg_neto)};">
      <div class="kpi-lbl">Margen neto</div>
      <div class="kpi-val">{_doble(total, "neto")}</div>
      <div class="kpi-sub">además resta la estructura</div>
    </div>
  </div>
  <div class="card">
    <div class="ct">📊 Ranking de desvíos por rubro</div>
    <div style="overflow-x:auto;"><table>{_THEAD_RUBROS}<tbody>{_ranking_html_rpt}</tbody></table></div>
  </div>

  <!-- SECCIÓN 4: FLUJO DE CAJA -->
  <div class="sec-lbl" style="background:linear-gradient(90deg,#f0f9ff,#f8fafc);border-left:5px solid #0891b2;color:#0c4a6e;"><span class="nb" style="background:#0891b2;color:#fff;">N4</span>FLUJO DE CAJA · EGRESOS MENSUALES</div>
  <div class="card">
    <div class="ct">📈 Evolución de egresos mensuales</div>
    <div class="cb" style="position:relative;height:260px;"><canvas id="chartFC_rpt"></canvas></div>
    <div style="padding:0 14px 10px;font-size:.72rem;color:#6b7280;display:flex;gap:16px;flex-wrap:wrap;">
      <span style="color:rgba(99,102,241,.85);">■ Compras</span>
      <span style="color:rgba(8,145,178,.85);">■ Mano de Obra</span>
      <span style="color:rgba(245,158,11,.85);">■ Estructura / GF</span>
      <span style="color:#dc2626;">— Egresos acum.</span>
    </div>
  </div>
  <div class="card">
    <div class="ct">📋 Detalle mensual completo</div>
    <div style="overflow-x:auto;"><table>
      <thead><tr><th>Mes</th><th style="text-align:right;">Total egresos</th><th style="text-align:right;">Mano de Obra</th><th style="text-align:right;">Compras</th><th style="text-align:right;">Estructura / GF</th><th style="text-align:right;">Acumulado</th></tr></thead>
      <tbody>{_fc_rows_html}</tbody>
    </table></div>
  </div>

  <!-- Firma coordinador -->
  <div style="margin-top:32px;padding:20px 0 0;border-top:1px solid #e2e8f0;display:flex;justify-content:flex-end;">
    <div style="text-align:center;min-width:220px;">
      <img src="/firma-supervisor/003-Gabi.png" alt="Firma Gabriel Ibarra"
           style="height:50px;object-fit:contain;margin-bottom:8px;display:block;margin-left:auto;margin-right:auto;">
      <div style="border-top:1px solid #374151;margin:0 10%;padding-top:6px;"></div>
      <div style="font-size:11px;color:#6b7280;margin-top:4px;">Coordinador de Proyectos</div>
      <div style="font-size:12px;font-weight:600;color:#1f2937;margin-top:2px;">Gabriel Ibarra</div>
    </div>
  </div>

</div>
<script>
(function(){{
  const lbl_s = {_jrpt.dumps([_lbl_m(m) for m in serie['meses']])};
  const pv_s  = {_jrpt.dumps(serie['pv'])};
  const ev_s  = {_jrpt.dumps(serie['ev'])};
  const ac_s  = {_jrpt.dumps(serie['ac'])};
  const eac_s = {_jrpt.dumps(serie['eac'])};
  new Chart(document.getElementById('chartS_rpt').getContext('2d'), {{
    type:'line', data:{{ labels:lbl_s, datasets:[
      {{label:'PV',data:pv_s,borderColor:'#6366f1',borderWidth:2.5,pointRadius:1,tension:.35,fill:false}},
      {{label:'EV',data:ev_s,borderColor:'#0891b2',borderWidth:2.5,pointRadius:1,tension:.35,fill:false}},
      {{label:'AC',data:ac_s,borderColor:'#dc2626',borderWidth:2.5,pointRadius:1,tension:.35,fill:false}},
      {{label:'EAC',data:eac_s,borderColor:'#f59e0b',borderWidth:2,borderDash:[7,4],pointRadius:0,fill:false}},
    ]}},
    options:{{responsive:true,maintainAspectRatio:false,plugins:{{legend:{{display:false}},tooltip:{{callbacks:{{label:c=>` ${{c.dataset.label}}: ${{(c.parsed.y/1000000).toFixed(2)}}M`}}}}}},
      scales:{{y:{{beginAtZero:true,ticks:{{callback:v=>'$'+(v/1000000).toFixed(1)+'M',font:{{size:9}}}},grid:{{color:'#f1f5f9'}}}},x:{{ticks:{{font:{{size:9}},maxRotation:45}}}}}}}},
    plugins:[{_js_linea_hoy(serie['hoy'], _today)}]
  }});
  const lbl_f = {_jrpt.dumps([_lbl_m(m) for m in _chart_meses_fc])};
  const cv_f  = {_jrpt.dumps([round(flujo[m]["compras"]) for m in _chart_meses_fc])};
  const mo_f  = {_jrpt.dumps([round(flujo[m]["mo"]) for m in _chart_meses_fc])};
  const gf_f  = {_jrpt.dumps([round(flujo[m]["estructura"]) for m in _chart_meses_fc])};
  const acum_f= {_jrpt.dumps(_acum_fc_ser)};
  new Chart(document.getElementById('chartFC_rpt').getContext('2d'), {{
    type:'bar', data:{{ labels:lbl_f, datasets:[
      {{label:'Compras',data:cv_f,backgroundColor:'rgba(99,102,241,.75)',stack:'e',borderRadius:3}},
      {{label:'Mano de Obra',data:mo_f,backgroundColor:'rgba(8,145,178,.75)',stack:'e',borderRadius:3}},
      {{label:'Estructura/GF',data:gf_f,backgroundColor:'rgba(245,158,11,.75)',stack:'e',borderRadius:3}},
      {{label:'Acumulado',data:acum_f,type:'line',yAxisID:'yA',borderColor:'#dc2626',borderWidth:2,pointRadius:2,fill:false,tension:.3,order:0}},
    ]}},
    options:{{responsive:true,maintainAspectRatio:false,plugins:{{legend:{{display:false}},tooltip:{{callbacks:{{label:c=>` ${{c.dataset.label}}: ${{(c.parsed.y/1000000).toFixed(2)}}M`}}}}}},
      scales:{{x:{{stacked:true,ticks:{{font:{{size:9}},maxRotation:45}}}},y:{{stacked:true,beginAtZero:true,ticks:{{callback:v=>'$'+(v/1000000).toFixed(1)+'M',font:{{size:9}}}},grid:{{color:'#f1f5f9'}}}},
        yA:{{position:'right',beginAtZero:true,ticks:{{callback:v=>'$'+(v/1000000).toFixed(1)+'M',font:{{size:9}}}},grid:{{drawOnChartArea:false}}}}}}}}
  }});
}})();
</script>
</body></html>"""


# ─────────────────────────────────────────────────────────────────────────────
# FLUJO DE CAJA — análisis temporal mensual
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/flujo-caja")
def economico_flujo_caja():
    db = get_db(); _ensure_schema(db)
    import json as _jfc
    import datetime as _dtfc

    hoy = _dtfc.date.today()
    mes_sel = (request.args.get("mes") or hoy.strftime("%Y-%m")).strip()[:7]
    try:
        _yr, _mo = int(mes_sel[:4]), int(mes_sel[5:7])
    except Exception:
        _yr, _mo = hoy.year, hoy.month
        mes_sel = f"{_yr}-{_mo:02d}"

    _prev_dt = _dtfc.date(_yr, _mo, 1) - _dtfc.timedelta(days=1)
    mes_prev = _prev_dt.strftime("%Y-%m")

    _MESES_N = ["Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"]
    def _lbl(m):
        try: return f"{_MESES_N[int(m[5:7])-1]} {m[:4]}"
        except Exception: return m

    datos = _datos(db)
    flujo = eco.flujo_mensual(datos)
    vacio = dict.fromkeys(("previsto", "ejecutado", "compras", "mo", "estructura", "total"), 0.0)
    def _f(m): return flujo.get(m, vacio)
    mes_hoy = hoy.strftime("%Y-%m")
    tabla_meses = sorted(flujo) or [mes_sel]
    sin_fecha = sum(o["p"]["cd"] for o in datos["ots"].values() if not o["mant"] and not o["fechas"])

    # Chart: 12 meses que terminan en el seleccionado, con acumulados desde el inicio
    todos = sorted(set(tabla_meses) | {mes_sel})
    chart_meses = todos[:todos.index(mes_sel) + 1][-12:]
    acum_egr, acum_ing = 0.0, 0.0
    acum_vals, acum_ing_vals, saldo_vals = [], [], []
    for m in todos:
        acum_egr += _f(m)["ejecutado"]; acum_ing += _f(m)["previsto"]
        if m in chart_meses:
            acum_vals.append(round(acum_egr))
            acum_ing_vals.append(round(acum_ing))
            saldo_vals.append(round(acum_ing - acum_egr))

    chart_lbl_js   = _jfc.dumps([_lbl(m) for m in chart_meses])
    chart_cv_js    = _jfc.dumps([round(_f(m)["compras"])    for m in chart_meses])
    chart_mo_js    = _jfc.dumps([round(_f(m)["mo"])         for m in chart_meses])
    chart_gf_js    = _jfc.dumps([round(_f(m)["estructura"]) for m in chart_meses])
    chart_acum_js  = _jfc.dumps(acum_vals)
    chart_acum_ing_js = _jfc.dumps(acum_ing_vals)
    chart_saldo_js = _jfc.dumps(saldo_vals)
    chart_sel_js   = _jfc.dumps(chart_meses.index(mes_sel))

    # ── KPIs del período ──────────────────────────────────────────────────────
    sel, prv = _f(mes_sel), _f(mes_prev)
    en_curso = mes_sel >= mes_hoy
    nota = " (mes en curso, parcial)" if en_curso else ""
    saldo_sel = sel["previsto"] - sel["ejecutado"]

    def _d(clave):
        # Un mes sin terminar no se compara contra uno completo.
        if en_curso or prv[clave] <= 0: return ""
        pct = (sel[clave] - prv[clave]) / prv[clave] * 100
        ic = "▲" if pct > 0 else "▼"
        c  = "#dc2626" if pct > 0 else "#16a34a"
        return (f'<div style="font-size:.72rem;color:{c};font-weight:700;margin-top:3px;">'
                f'{ic} {abs(pct):.1f}% vs {_lbl(mes_prev)}</div>')

    def _kpi(tit, val, sub, clr, delta_html="", tip=""):
        tt = f' title="{tip}"' if tip else ""
        ti = ' <span style="opacity:.5;cursor:help;font-size:.7rem;">&#9432;</span>' if tip else ""
        return (f'<div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);'
                f'padding:16px 18px;flex:1;min-width:140px;border-left:4px solid {clr};"{tt}>'
                f'<div style="font-size:.72rem;color:#6b7280;font-weight:700;text-transform:uppercase;">{tit}{ti}</div>'
                f'<div style="font-size:1.25rem;font-weight:900;color:{clr};margin:4px 0 1px;">{val}</div>'
                f'<div style="font-size:.72rem;color:#9ca3af;">{sub}</div>'
                f'{delta_html}</div>')

    kpis_html = (
        _kpi("CD Previsto mensual", _m(sel["previsto"]), "mes completo según cronograma", "#16a34a", _d("previsto"),
             "Presupuesto de costo directo repartido por días según la programación de cada OT") +
        _kpi("CD Ejecutado mensual", _m(sel["ejecutado"]), "compras + mano de obra" + nota, "#dc2626", _d("ejecutado"),
             "Costos directos reales del mes. Sin estructura ni mantenimiento.") +
        _kpi("Previsto − ejecutado", _m(abs(saldo_sel)),
             ("✅ positivo" if saldo_sel >= 0 else "⚠ negativo") + nota,
             "#16a34a" if saldo_sel >= 0 else "#dc2626", "",
             "CD previsto del mes menos CD ejecutado") +
        _kpi("Mano de Obra", _m(sel["mo"]), "HH × tarifa por obra" + nota, "#0891b2", _d("mo"),
             "Calculado desde partes de trabajo × precio_hora configurado por obra") +
        _kpi("Estructura / GF", _m(sel["estructura"]), "gastos fijos + mantenimiento" + nota, "#f59e0b",
             _d("estructura"), "Gastos fijos del mes más costos de obras marcadas como mantenimiento")
    )

    # Selector de meses disponibles
    opts_meses = "".join(
        f'<option value="{m}" {"selected" if m == mes_sel else ""}>{_lbl(m)}</option>'
        for m in sorted(set(list(flujo) + [mes_hoy, mes_sel]), reverse=True)[:18]
    )

    def _td(valor, color="", negrita=False):
        estilo = (f"color:{color};" if color else "") + ("font-weight:700;" if negrita else "")
        return f'<td style="padding:7px 10px;text-align:right;border-bottom:1px solid #f1f5f9;{estilo}">{valor}</td>'

    def _saldo(m):
        if m > mes_hoy:
            return _td("–", "#9ca3af")
        dif = _f(m)["previsto"] - _f(m)["ejecutado"]
        return _td(("+" if dif >= 0 else "") + _m(dif), "#16a34a" if dif >= 0 else "#dc2626", True)

    filas_fc = "".join(
        f'<tr style="background:{"#fef2f2" if m == mes_sel else ("#f8fafc" if i%2==0 else "#fff")};'
        f'{"font-weight:700;" if m == mes_sel else ""}">'
        f'<td style="padding:7px 10px;border-bottom:1px solid #f1f5f9;">{_lbl(m)}{"  ←" if m == mes_sel else ""}</td>'
        + _td(_m(_f(m)["previsto"]), "#166534", True) + _td(_m(_f(m)["ejecutado"]), "#dc2626", True) + _saldo(m)
        + _td(_m(_f(m)["compras"])) + _td(_m(_f(m)["mo"])) + _td(_m(_f(m)["estructura"]))
        + _td(_m(_f(m)["total"]), "", True) + "</tr>"
        for i, m in enumerate(tabla_meses)
    )
    suma = {k: sum(_f(m)[k] for m in tabla_meses) for k in vacio}
    saldo_total = sum(_f(m)["previsto"] - _f(m)["ejecutado"] for m in tabla_meses if m <= mes_hoy)
    totales_fc = "".join(
        f'<td style="padding:8px 10px;text-align:right;">{_m(v)}</td>'
        for v in (suma["previsto"], suma["ejecutado"], saldo_total,
                  suma["compras"], suma["mo"], suma["estructura"], suma["total"])
    )
    nota_sin_fecha = (f" Hay {_m(sin_fecha)} de presupuesto en OT sin fechas, que no figura por mes."
                      if sin_fecha > 1 else "")

    return f"""<!DOCTYPE html><html lang="es"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Flujo de Caja — Económico</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
*{{box-sizing:border-box;}}body{{font-family:system-ui,sans-serif;background:#f1f5f9;margin:0;padding:0;}}
.hdr{{background:linear-gradient(135deg,#1e293b,#334155);color:#fff;padding:16px 24px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;}}
.hdr h1{{margin:0;font-size:1.1rem;}} .hdr a{{color:#fff;text-decoration:none;font-size:.8rem;background:rgba(255,255,255,.15);padding:5px 11px;border-radius:6px;}}
.hdr a:hover{{background:rgba(255,255,255,.28);}}
.body{{padding:18px;display:flex;flex-direction:column;gap:16px;}}
.card{{background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);overflow:hidden;}}
.ct{{background:#f8fafc;border-bottom:1px solid #e5e7eb;padding:11px 16px;font-weight:700;font-size:.88rem;color:#1e293b;}}
.cb{{padding:16px;}}
.kpi-row{{display:flex;flex-wrap:wrap;gap:12px;}}
select{{padding:7px 10px;border:1px solid #d1d5db;border-radius:7px;font-size:.9rem;background:#fff;color:#1e293b;}}
select:focus{{outline:none;border-color:#334155;}}
.legend{{display:flex;flex-wrap:wrap;gap:10px;margin-top:8px;font-size:.75rem;color:#6b7280;}}
.leg{{display:flex;align-items:center;gap:4px;}}
.dot{{width:10px;height:10px;border-radius:2px;}}
</style></head><body>
<div class="hdr">
  <div><h1>💹 Flujo de Caja — Análisis Temporal</h1>
    <div style="font-size:.74rem;opacity:.7;margin-top:2px;">Egresos mensuales · Comparación de períodos · Tendencia acumulada</div></div>
  <div style="display:flex;gap:7px;flex-wrap:wrap;">
    <a href="/modulo/economico/dashboard-ejecutivo">📊 Dashboard</a>
    <a href="/modulo/economico">← Módulo</a>
    <a href="/">Inicio</a>
  </div>
</div>
<div class="body">

  <!-- Filtro de período -->
  <div class="card"><div class="cb" style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;">
    <div style="font-size:.85rem;font-weight:700;color:#374151;">📅 Período:</div>
    <form method="get" style="display:flex;align-items:center;gap:8px;">
      <select name="mes" onchange="this.form.submit()">{opts_meses}</select>
    </form>
    <div style="font-size:.78rem;color:#9ca3af;">Comparando con {_lbl(mes_prev)}</div>
  </div></div>

  <!-- KPIs del período -->
  <div class="card"><div class="ct">📊 KPIs — {_lbl(mes_sel)}</div>
    <div class="cb"><div class="kpi-row">{kpis_html}</div></div>
  </div>

  <!-- Gráfico flujo de caja -->
  <div class="card"><div class="ct">📈 Flujo de Caja — Egresos mensuales y acumulado</div>
    <div class="cb">
      <div style="position:relative;height:320px;"><canvas id="chartFlujo"></canvas></div>
      <div class="legend">
        <span class="leg"><span class="dot" style="background:rgba(99,102,241,.75)"></span>Compras</span>
        <span class="leg"><span class="dot" style="background:rgba(8,145,178,.75)"></span>Mano de Obra</span>
        <span class="leg"><span class="dot" style="background:rgba(245,158,11,.75)"></span>Estructura / GF</span>
        <span class="leg"><span class="dot" style="background:#16a34a;height:2px;width:18px;border-radius:2px;"></span>CD previsto acum.</span>
        <span class="leg"><span class="dot" style="background:#dc2626;height:2px;width:18px;border-radius:2px;"></span>CD ejecutado acum.</span>
        <span class="leg"><span class="dot" style="background:#6366f1;height:2px;width:18px;border-radius:2px;border-top:2px dashed #6366f1;"></span>Previsto − ejecutado acum.</span>
      </div>
      <div style="font-size:.73rem;color:#9ca3af;margin-top:6px;">
        Barras = egresos mensuales. Líneas = costo directo acumulado desde el inicio. Costos sin impuestos.
      </div>
    </div>
  </div>

  <!-- Tabla mensual detallada -->
  <div class="card"><div class="ct">📋 Detalle mensual</div>
    <div class="cb" style="overflow-x:auto;">
      <table style="width:100%;border-collapse:collapse;font-size:.83rem;">
        <thead>
          <tr style="background:#1e293b;color:#fff;">
            <th style="padding:8px 10px;text-align:left;">Mes</th>
            <th style="padding:8px 10px;text-align:right;background:#166534;">CD previsto</th>
            <th style="padding:8px 10px;text-align:right;background:#dc2626;">CD ejecutado</th>
            <th style="padding:8px 10px;text-align:right;">Previsto − ejecutado</th>
            <th style="padding:8px 10px;text-align:right;">Compras</th>
            <th style="padding:8px 10px;text-align:right;">MO y consumibles</th>
            <th style="padding:8px 10px;text-align:right;">Estructura</th>
            <th style="padding:8px 10px;text-align:right;">Total egresos</th>
          </tr>
        </thead>
        <tbody>
          {filas_fc}
        </tbody>
        <tfoot>
          <tr style="background:#1e293b;color:#fff;font-weight:700;">
            <td style="padding:8px 10px;">TOTAL ({len(tabla_meses)} meses)</td>
            {totales_fc}
          </tr>
        </tfoot>
      </table>
      <div style="font-size:.73rem;color:#9ca3af;margin-top:6px;">CD ejecutado = compras + MO y consumibles de obras. Total egresos = CD ejecutado + estructura. La diferencia total llega hasta el mes actual.{nota_sin_fecha}</div>
    </div>
  </div>

</div>
<script>
(function(){{
  const ctx = document.getElementById('chartFlujo').getContext('2d');
  const sel = {chart_sel_js};
  new Chart(ctx, {{
    type: 'bar',
    data: {{
      labels: {chart_lbl_js},
      datasets: [
        {{
          label: 'Compras',
          data: {chart_cv_js},
          backgroundColor: ctx_i => ctx_i.dataIndex === sel ? 'rgba(99,102,241,.95)' : 'rgba(99,102,241,.65)',
          stack: 'egresos', borderRadius: 3, borderWidth: 0,
        }},
        {{
          label: 'Mano de Obra',
          data: {chart_mo_js},
          backgroundColor: ctx_i => ctx_i.dataIndex === sel ? 'rgba(8,145,178,.95)' : 'rgba(8,145,178,.65)',
          stack: 'egresos', borderRadius: 3, borderWidth: 0,
        }},
        {{
          label: 'Estructura / GF',
          data: {chart_gf_js},
          backgroundColor: ctx_i => ctx_i.dataIndex === sel ? 'rgba(245,158,11,.95)' : 'rgba(245,158,11,.65)',
          stack: 'egresos', borderRadius: 3, borderWidth: 0,
        }},
        {{
          label: 'CD previsto acumulado',
          data: {chart_acum_ing_js},
          type: 'line', yAxisID: 'yAcum',
          borderColor: '#16a34a', backgroundColor: 'rgba(22,163,74,.07)',
          borderWidth: 2.5, pointRadius: 3, pointBackgroundColor: '#16a34a',
          fill: false, tension: 0.3, order: 0,
        }},
        {{
          label: 'CD ejecutado acumulado',
          data: {chart_acum_js},
          type: 'line', yAxisID: 'yAcum',
          borderColor: '#dc2626', backgroundColor: 'rgba(220,38,38,.07)',
          borderWidth: 2, pointRadius: 3, pointBackgroundColor: '#dc2626',
          fill: false, tension: 0.3, order: 0,
        }},
        {{
          label: 'Previsto − ejecutado',
          data: {chart_saldo_js},
          type: 'line', yAxisID: 'yAcum',
          borderColor: '#6366f1', borderDash: [6,3],
          backgroundColor: 'transparent',
          borderWidth: 1.5, pointRadius: 2, pointBackgroundColor: '#6366f1',
          fill: false, tension: 0.3, order: 0,
        }}
      ]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      interaction: {{ mode: 'index', intersect: false }},
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{
          callbacks: {{
            label: c => ` ${{c.dataset.label}}: ${{(c.parsed.y/1000000).toFixed(2)}} M`
          }}
        }}
      }},
      scales: {{
        x: {{ stacked: true, ticks: {{ font: {{ size: 10 }}, maxRotation: 45 }} }},
        y: {{ stacked: true, beginAtZero: true,
              title: {{ display: true, text: 'Egresos mensuales ($)', font: {{ size: 10 }} }},
              ticks: {{ callback: v => '$' + (v/1000000).toFixed(1) + 'M', font: {{ size: 10 }} }},
              grid: {{ color: '#f1f5f9' }} }},
        yAcum: {{
          position: 'right',
          beginAtZero: true,
          title: {{ display: true, text: 'Acumulado ($)', font: {{ size: 10 }} }},
          ticks: {{ callback: v => '$' + (v/1000000).toFixed(1) + 'M', font: {{ size: 10 }} }},
          grid: {{ drawOnChartArea: false }}
        }}
      }}
    }}
  }});
}})();
</script>
</body></html>"""


# ─────────────────────────────────────────────────────────────────────────────
# CURVA S / EVM — Earned Value Management
# ─────────────────────────────────────────────────────────────────────────────

@economico_bp.route("/modulo/economico/curva-s")
def economico_curva_s():
    try:
        return _curva_s_impl()
    except Exception as _cs_exc:
        import traceback as _tb
        _err = _tb.format_exc()
        print(_err)  # visible en logs de Railway
        return (f'<h2 style="font-family:sans-serif;color:#dc2626">Error en Curva S/EVM</h2>'
                f'<pre style="background:#fef2f2;padding:16px;font-size:.78rem;border-radius:8px;'
                f'overflow:auto;max-width:960px;margin:20px auto;">{html_lib.escape(_err)}</pre>'
                f'<a href="/modulo/economico" style="margin:20px;display:inline-block;">← Volver</a>'), 500


def _curva_s_impl():
    db = get_db(); _ensure_schema(db)
    import json as _jcs
    import datetime as _dtcs

    hoy = _dtcs.date.today()
    mes_hoy = hoy.strftime("%Y-%m")
    obra_fil = (request.args.get("obra") or "").strip()

    _MESES_N = ["Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"]
    def _lbl(m):
        try: return f"{_MESES_N[int(m[5:7])-1]} {m[:4]}"
        except Exception: return m

    ots = [o for o in _datos(db)["ots"].values() if not o["mant"]]
    all_obras = sorted({o["obra"] for o in ots if o["obra"] != "Sin obra"})
    if obra_fil in all_obras:
        ots = [o for o in ots if o["obra"] == obra_fil]
    else:
        obra_fil = ""
    if not ots:
        return "<p>Sin OTs.</p><a href='/modulo/economico'>← Volver</a>"

    ot_ids = [o["ot_id"] for o in ots]
    ot_map = {o["ot_id"]: {"fe": o["entrega"], "avance": o["avf"]} for o in ots}
    prog_map = {o["ot_id"]: tuple(str(f) for f in o["fechas"]) for o in ots if o["programada"]}

    ev_hoy = eco.evm(ots)
    serie = eco.series_evm(ots, hoy)
    BAC, EV, PV, AC = ev_hoy["bac"], ev_hoy["ev"], ev_hoy["pv"], ev_hoy["ac"]
    SV, CV, SPI, CPI = ev_hoy["sv"], ev_hoy["cv"], ev_hoy["spi"], ev_hoy["cpi"]
    EAC, VAC, TCPI = ev_hoy["eac"], ev_hoy["vac"], ev_hoy["tcpi"]
    pct_complete = ev_hoy["avance"]
    all_m, today_idx = serie["meses"], serie["hoy"]
    pv_ser, ev_ser, ac_ser, eac_ser = serie["pv"], serie["ev"], serie["ac"], serie["eac"]

    sin_programacion = [o for o in ots if o["p"]["cd"] > 0 and not o["programada"]]
    if sin_programacion:
        _pv_warn_rows = "".join(
            f'<li><b>OT {o["ot_id"]}</b> · {_E(o["obra"])} · BAC {_m(o["p"]["cd"])}'
            f' — {"PV estimado con partes y fecha de entrega" if o["fechas"] else "sin PV: falta fecha de entrega"}</li>'
            for o in sin_programacion
        )
        pv_alert_html = (
            '<div class="card" style="border-left:5px solid #f59e0b;background:#fffbeb;">'
            '<div class="cb" style="color:#92400e;">'
            '<div style="font-weight:800;margin-bottom:5px;">⚠️ OT sin programación</div>'
            '<div style="font-size:.8rem;margin-bottom:6px;">Tienen presupuesto pero no cronograma: su PV es una estimación y no entran en el SPI.</div>'
            f'<ul style="margin:0;padding-left:20px;font-size:.78rem;line-height:1.6;">{_pv_warn_rows}</ul>'
            '</div></div>'
        )
    else:
        pv_alert_html = ""

    # Desvío en meses (solo cuando el PV mensual es válido y el desvío no es absurdo).
    # El SV es una variación de valor, no de tiempo; no se debe convertir a meses sin un
    # filtro razonable porque en proyectos con PV bajo o fechas raras puede producir valores
    # irreales como "361.8 meses".
    pv_rate = PV / max(today_idx + 1, 1)
    sv_months = 0.0
    if pv_rate > 0 and PV > 0 and abs(SV) <= max(PV, 1.0):
        sv_months = SV / pv_rate
    if abs(sv_months) > 24:
        sv_months = 0.0

    # ── Semáforos Q&A ─────────────────────────────────────────────────────────
    def _qa_card(q, em, lbl, val, detail, color):
        return (f'<div style="background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);'
                f'padding:16px 18px;flex:1;min-width:210px;border-left:5px solid {color};">'
                f'<div style="font-size:.7rem;color:#6b7280;font-weight:700;text-transform:uppercase;margin-bottom:4px;">{q}</div>'
                f'<div style="font-size:1rem;font-weight:900;color:{color};margin-bottom:2px;">{em} {lbl}</div>'
                f'<div style="font-size:.85rem;font-weight:700;color:{color};margin-bottom:4px;">{val}</div>'
                f'<div style="font-size:.76rem;color:#6b7280;">{detail}</div></div>')

    # ── Plazo: para portfolio, N/A; para obra, prioriza fechas reales de plan/entrega y solo usa SV como fallback ──
    import datetime as _dtpl
    _today = _dtpl.date.today()
    if not obra_fil:
        _c4 = "#94a3b8"; _em4 = "—"
        sv_tiempo_txt = "N/A"
        sv_tiempo_desc = "No aplicable"
        sv_tiempo_detail = "El indicador de plazo no es comparable en el portfolio total; revisar por obra."
    else:
        _need_dates = []
        _planned_end_dates = []
        for _oid, _od in ot_map.items():
            _fe = _od.get("fe", "")
            _av = _od.get("avance", 0.0)
            if not _fe or _av >= 100:
                continue
            try:
                _need_dates.append(_dtpl.date.fromisoformat(_fe[:10]))
            except Exception:
                pass

            _fi, _ff = prog_map.get(_oid, ("", ""))
            try:
                if _ff:
                    _planned_end_dates.append(_dtpl.date.fromisoformat(_ff[:10]))
            except Exception:
                pass

        if not _need_dates and not _planned_end_dates:
            _c4 = "#6b7280"; _em4 = "⚪"
            sv_tiempo_txt = "N/A"
            sv_tiempo_desc = "No aplicable"
            sv_tiempo_detail = "No hay datos de programa ni de entrega válidos para esta obra."
        else:
            _effective_due = max(_planned_end_dates) if _planned_end_dates else max(_need_dates)
            _need_date = max(_need_dates) if _need_dates else _effective_due
            _gap_days = (_need_date - _effective_due).days

            # Fecha real del plan tiene prioridad sobre el SV financiero.
            if _gap_days < 0:
                _overdue_days = abs(_gap_days)
                _c4 = "#f59e0b" if _overdue_days <= 15 else "#dc2626"
                _em4 = "⚠️" if _overdue_days <= 15 else "🔴"
                sv_tiempo_txt = f"{_overdue_days} día{'s' if _overdue_days != 1 else ''} de retraso"
                sv_tiempo_desc = "Retraso leve en la entrega" if _overdue_days <= 15 else "Retraso en la entrega"
                sv_tiempo_detail = f"Fecha real de programa vencida: fin {_effective_due.isoformat()} vs necesidad {_need_date.isoformat()}"
            else:
                _margin_days = _gap_days
                _c4 = "#16a34a" if _margin_days >= 7 else "#f59e0b"
                _em4 = "✅" if _margin_days >= 7 else "⚠️"
                sv_tiempo_txt = f"{_margin_days} día{'s' if _margin_days != 1 else ''} de margen"
                sv_tiempo_desc = "Plazo razonable" if _margin_days >= 7 else "Margen acotado"
                sv_tiempo_detail = f"Plan finalizó el {_effective_due.isoformat()} y la necesidad es el {_need_date.isoformat()}"

                if sv_months != 0 and abs(sv_months) <= 24:
                    sv_tiempo_detail += f" · SV = {_m(SV)}"

            if not _need_dates and not _planned_end_dates:
                _c4 = "#6b7280"; _em4 = "⚪"
                sv_tiempo_txt = "N/A"
                sv_tiempo_desc = "No aplicable"
                sv_tiempo_detail = "Sin datos suficientes para calcular el plazo."

    qa_html = "".join(
        _qa_card(*tarjeta) for tarjeta in _tarjetas_evm(ev_hoy)
    ) + _qa_card("¿El plazo comprometido es razonable?",
                 _em4,
                 sv_tiempo_txt,
                 sv_tiempo_desc,
                 sv_tiempo_detail, _c4)

    # ── Tabla de indicadores EVM ──────────────────────────────────────────────
    def _evm_row(lbl, val, interp, color, tip=""):
        tt = f' title="{tip}"' if tip else ""
        ti = f' <span style="opacity:.5;cursor:help;font-size:.7rem;"{tt}>&#9432;</span>' if tip else ""
        return (f'<tr><td style="padding:7px 10px;font-weight:600;color:#374151;">{lbl}{ti}</td>'
                f'<td style="padding:7px 10px;text-align:right;font-weight:800;color:{color};">{val}</td>'
                f'<td style="padding:7px 10px;font-size:.8rem;color:{color};">{interp}</td></tr>')

    evm_rows = (
        _evm_row("BAC — Presupuesto total",   _m(BAC), "Costo directo previsto", "#1e293b",
                 "Costo directo presupuestado de todas las OT") +
        _evm_row("PV — Valor planificado",    _m(PV),  f"{_pct(PV/BAC*100 if BAC else 0)} del BAC", "#6366f1",
                 "Presupuesto repartido por días según la programación, hasta hoy") +
        _evm_row("EV — Valor ganado",         _m(EV),  f"{_pct(pct_complete)} completado", "#0891b2",
                 "Avance físico ponderado por kg × presupuesto de cada OT") +
        _evm_row("AC — Costo real",           _m(AC),  "gastado hasta hoy", "#dc2626" if AC > EV else "#374151",
                 "Compras + mano de obra y consumibles, sin impuestos") +
        _evm_row("Compras",                   _m(ev_hoy["compras_real"]),
                 f"de {_m(ev_hoy['compras_prev'])} presupuestados", "#374151",
                 "Materiales, pintura, fletes, subcontratos e ingeniería") +
        _evm_row("SV — Varianza de plazo",    _m(SV),  f"{'Adelantado' if SV >= 0 else 'Atrasado'} {_m(abs(SV))}",
                 "#16a34a" if SV >= 0 else "#dc2626",
                 "EV − PV de las OT con programación") +
        _evm_row("SPI — Índice de plazo",     _idx(SPI), f"OT programadas: {ev_hoy['cobertura_spi']:.0f}% del BAC",
                 _color_indice(SPI), "EV / PV de las OT con programación") +
        _evm_row("CV — Varianza de costo MO", _m(CV),  f"{'Bajo presupuesto' if CV >= 0 else 'Sobrecosto'} {_m(abs(CV))}",
                 "#16a34a" if CV >= 0 else "#dc2626",
                 "Ganado − gastado en mano de obra y consumibles") +
        _evm_row("CPI — Índice de costo MO",  _idx(CPI), "≥ 1 = eficiente · < 1 = sobrecosto",
                 _color_indice(CPI),
                 "Solo mano de obra y consumibles: los materiales se compran por adelantado") +
        _evm_row("TCPI — Eficiencia necesaria MO", _idx(TCPI), "CPI requerido para terminar en presupuesto",
                 "#6b7280" if TCPI is None else
                 ("#16a34a" if TCPI <= 1.0 else ("#f59e0b" if TCPI <= 1.1 else "#dc2626")),
                 "Trabajo de MO que falta / presupuesto de MO que queda") +
        _evm_row("EAC — Estimado al término", _m(EAC), f"VAC {'+' if VAC>=0 else ''}{_m(VAC)}",
                 "#16a34a" if VAC >= 0 else "#dc2626",
                 "Costo directo proyectado, igual que en las demás pantallas") +
        _evm_row("SV (tiempo)",              "N/D" if sv_months == 0 else f"{sv_months:+.1f} meses",
                 "No aplicable" if sv_months == 0 else ("Adelantado" if sv_months >= 0 else "Atrasado"),
                 "#6b7280" if sv_months == 0 else ("#16a34a" if sv_months >= -0.5 else ("#f59e0b" if sv_months >= -2 else "#dc2626")),
                 "El SV en $ no se convierte a meses si la tasa de PV mensual no es válida")
    )

    # ── Chart JS data ─────────────────────────────────────────────────────────
    obra_opts = f'<option value="">📊 Todas las obras</option>' + "".join(
        f'<option value="{_E(o)}" {"selected" if o == obra_fil else ""}>{_E(o)}</option>'
        for o in all_obras
    )
    titulo = f"Curva S EVM — {_E(obra_fil)}" if obra_fil else "Curva S EVM — Portfolio"

    return f"""<!DOCTYPE html><html lang="es"><head>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
<style>
*{{box-sizing:border-box;}}body{{font-family:system-ui,sans-serif;background:#f1f5f9;margin:0;padding:0;}}
.hdr{{background:linear-gradient(135deg,#1e293b,#4338ca);color:#fff;padding:16px 24px;display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;}}
.hdr h1{{margin:0;font-size:1.05rem;}}
.hdr a{{color:#fff;text-decoration:none;font-size:.8rem;background:rgba(255,255,255,.15);padding:5px 11px;border-radius:6px;}}
.hdr a:hover{{background:rgba(255,255,255,.28);}}
.body{{padding:18px;display:flex;flex-direction:column;gap:16px;}}
.card{{background:#fff;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.07);overflow:hidden;}}
.ct{{background:#f8fafc;border-bottom:1px solid #e5e7eb;padding:11px 16px;font-weight:700;font-size:.88rem;color:#1e293b;}}
.cb{{padding:16px;}}
table{{width:100%;border-collapse:collapse;font-size:.84rem;}}
th{{background:#1e293b;color:#fff;padding:8px 10px;text-align:left;font-size:.78rem;}}
td{{padding:7px 10px;border-bottom:1px solid #f1f5f9;vertical-align:middle;}}
tr:last-child td{{border-bottom:none;}}
.leg{{display:flex;flex-wrap:wrap;gap:12px;margin-top:8px;font-size:.76rem;color:#6b7280;}}
.leg span{{display:flex;align-items:center;gap:5px;}}
.print-hdr{{display:none;}}
@media print{{
  html,body{{background:#fff;font-size:10.5px;}}
  .no-print,.hdr{{display:none!important;}}
  .print-hdr{{display:flex!important;align-items:center;justify-content:space-between;padding:10px 0 8px;margin-bottom:10px;
    border-top:3px solid #e36c09;border-bottom:2px solid #e2e8f0;gap:14px;flex-wrap:wrap;}}
  .print-hdr-logo{{height:34px;object-fit:contain;}}
  .print-hdr-title{{font-size:12px;font-weight:700;color:#111;}}
  .print-hdr-sub{{font-size:10px;color:#6b7280;margin-top:2px;}}
  .body{{padding:0;gap:8px;max-width:100%;overflow:hidden;}}
  .card{{box-shadow:none;border:1px solid #e5e7eb;overflow:hidden;max-width:100%;}}
  .card.chart-card canvas{{max-height:200px!important;height:200px!important;}}
  .ct{{background:#f1f5f9!important;}}
  th{{background:#e5e7eb!important;color:#111!important;}}
  td,th{{padding:5px 7px!important;font-size:10px!important;}}
  .leg{{font-size:9px!important;gap:8px!important;}}
  .cb{{padding:10px!important;}}
  @page{{size:A3 landscape;margin:10mm 12mm 12mm 12mm;}}
  *{{-webkit-print-color-adjust:exact!important;print-color-adjust:exact!important;}}
}}
</style></head><body>
<div class="hdr">
  <div>
    <h1>📉 Curva S — Análisis de Valor Ganado (EVM)</h1>
    <div style="font-size:.73rem;opacity:.7;margin-top:2px;">{titulo} · {len(ot_ids)} OTs · BAC {_m(BAC)}</div>
  </div>
  <div style="display:flex;gap:7px;flex-wrap:wrap;">
    <button onclick="window.print()" class="no-print"
      style="background:#e36c09;color:#fff;border:none;border-radius:6px;padding:5px 12px;font-size:.8rem;font-weight:700;cursor:pointer;">
      🖨 Imprimir / PDF
    </button>
    <a href="/modulo/economico/dashboard-ejecutivo">📊 Dashboard</a>
    <a href="/modulo/economico">← Módulo</a>
    <a href="/">Inicio</a>
  </div>
</div>
<div class="print-hdr">
  <div style="display:flex;align-items:center;gap:12px;">
    <img src="/logo-a3" alt="A3" class="print-hdr-logo">
    <div>
      <div class="print-hdr-title">CURVA S — ANÁLISIS DE VALOR GANADO (EVM)</div>
      <div class="print-hdr-sub">{titulo} · {len(ot_ids)} OTs · Emitido {hoy.strftime('%d/%m/%Y')}</div>
    </div>
  </div>
  <div style="text-align:right;font-size:11px;color:#6b7280;">
    <div style="font-weight:700;color:#111;">BAC {_m(BAC)}</div>
    <div>{hoy.strftime('%d %b %Y')}</div>
  </div>
</div>
<div class="body">

  <!-- Filtro de obra -->
  <div class="card filter-card"><div class="cb" style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;">
    <div style="font-weight:700;font-size:.85rem;color:#374151;">🏗 Obra:</div>
    <form method="get" style="display:flex;align-items:center;gap:8px;">
      <select name="obra" onchange="this.form.submit()"
        style="padding:6px 10px;border:1px solid #d1d5db;border-radius:7px;font-size:.88rem;background:#fff;min-width:200px;">
        {obra_opts}
      </select>
    </form>
    <div style="font-size:.78rem;color:#9ca3af;">Datos hasta: {hoy.strftime("%d/%m/%Y")}</div>
  </div></div>

  <!-- Q&A cards -->
  <div class="card"><div class="ct">🎯 Indicadores de situación</div>
    <div class="cb"><div class="qa-card-wrap" style="display:flex;flex-wrap:wrap;gap:12px;">{qa_html}</div></div>
  </div>

  <!-- Gráfico + Tabla lado a lado (pantalla y PDF) -->
  <div class="evm-layout" style="display:grid;grid-template-columns:3fr 2fr;gap:14px;align-items:start;">

  <!-- Curva S chart -->
  <div class="card chart-card"><div class="ct">📈 Curva S — PV · EV · AC</div>
    <div class="cb">
      <div style="position:relative;height:340px;"><canvas id="chartS"></canvas></div>
      <div class="leg">
        <span><span style="display:inline-block;width:24px;height:3px;background:#6366f1;border-radius:2px;"></span>PV — Valor Planificado (BCWS)</span>
        <span><span style="display:inline-block;width:24px;height:3px;background:#0891b2;border-radius:2px;"></span>EV — Valor Ganado (BCWP)</span>
        <span><span style="display:inline-block;width:24px;height:3px;background:#dc2626;border-radius:2px;"></span>AC — Costo Real (ACWP)</span>
        <span><span style="display:inline-block;width:24px;height:3px;background:#f59e0b;border-radius:2px;border-top:2px dashed #f59e0b;"></span>EAC — Proyección</span>
        <span style="font-size:.7rem;color:#9ca3af;">| Línea vertical = hoy</span>
      </div>
      {_estado_hoy(ev_hoy, hoy)}
    </div>
  </div>

  <!-- Tabla EVM -->
  <div class="card"><div class="ct">📊 Indicadores EVM detallados</div>
    <div class="cb" style="overflow-x:auto;">
      <table>
        <thead><tr><th style="width:45%;">Indicador</th><th style="text-align:right;width:20%;">Valor</th><th>Interpretación</th></tr></thead>
        <tbody>{evm_rows}</tbody>
      </table>
    </div>
  </div>

  </div><!-- /evm-layout -->

  {pv_alert_html}

</div>
<script>
(function(){{
  const labels = {_jcs.dumps([_lbl(m) for m in all_m])};
  const pvData = {_jcs.dumps(pv_ser)};
  const evData = {_jcs.dumps(ev_ser)};
  const acData = {_jcs.dumps(ac_ser)};
  const eacData = {_jcs.dumps(eac_ser)};
  const todayIdx = {today_idx};

  new Chart(document.getElementById('chartS').getContext('2d'), {{
    type: 'line',
    data: {{
      labels,
      datasets: [
        {{
          label: 'PV (Planificado)',
          data: pvData,
          borderColor: '#6366f1', backgroundColor: 'rgba(99,102,241,.07)',
          borderWidth: 2.5, pointRadius: 2, tension: 0.35, fill: false, order: 2,
        }},
        {{
          label: 'EV (Ganado)',
          data: evData,
          borderColor: '#0891b2', backgroundColor: 'rgba(8,145,178,.07)',
          borderWidth: 2.5, pointRadius: 2, tension: 0.35, fill: false, order: 1,
        }},
        {{
          label: 'AC (Real)',
          data: acData,
          borderColor: '#dc2626', backgroundColor: 'rgba(220,38,38,.06)',
          borderWidth: 2.5, pointRadius: 2, tension: 0.35, fill: false, order: 1,
        }},
        {{
          label: 'EAC (Proyección)',
          data: eacData,
          borderColor: '#f59e0b', backgroundColor: 'transparent',
          borderWidth: 2, borderDash: [7, 4],
          pointRadius: ctx_i => ctx_i.dataIndex === todayIdx ? 5 : 0,
          tension: 0.25, fill: false, order: 0, spanGaps: false,
        }}
      ]
    }},
    options: {{
      responsive: true, maintainAspectRatio: false,
      interaction: {{ mode: 'index', intersect: false }},
      plugins: {{
        legend: {{ display: false }},
        tooltip: {{
          callbacks: {{
            label: c => ` ${{c.dataset.label}}: $${{(c.parsed.y/1000000).toFixed(2)}}M`
          }}
        }},
        annotation: {{}}
      }},
      scales: {{
        x: {{ ticks: {{ font: {{ size: 10 }}, maxRotation: 45 }} }},
        y: {{
          beginAtZero: true,
          ticks: {{ callback: v => '$' + (v/1000000).toFixed(1) + 'M', font: {{ size: 10 }} }},
          grid: {{ color: '#f1f5f9' }}
        }}
      }}
    }},
    plugins: [{_js_linea_hoy(today_idx, hoy)}]
  }});
}})();
</script>
</body></html>"""
