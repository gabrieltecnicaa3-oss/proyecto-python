import unittest
from datetime import date

import economia as eco


def _ot(avance, previsto, real, pv=0.0, gg=0.0, mant=False, cerrada=False, programada=True):
    base = dict.fromkeys(eco.CLAVES, 0.0)
    p = {**base, **previsto}
    r = {**base, **real}
    proyectado = eco.proyectar(p, r, avance, cerrada)
    for grupo in (p, r, proyectado):
        grupo["cd"] = sum(grupo[c] for c in eco.CLAVES)
    p.update({"gg": gg, "imp": 0.0, "ben": 0.0, "pv": pv})
    return {"ot_id": 1, "avf": avance, "p": p, "r": r, "proy": proyectado, "plan": dict(p),
            "mant": mant, "fce": cerrada or None, "kg": 1.0, "hh": 0.0,
            "estructura": 0.0, "estructura_hoy": 0.0, "programada": programada}


class ProyeccionTest(unittest.TestCase):
    def test_compras_no_se_extrapolan_y_mo_suma_lo_que_falta(self):
        ot = _ot(25, {"mat": 100, "mo": 80}, {"mat": 120, "mo": 30})
        self.assertEqual(ot["proy"]["mat"], 120)
        self.assertEqual(ot["proy"]["mo"], 30 + 80 * 0.75)

    def test_cerrada_usa_el_real(self):
        ot = _ot(25, {"mat": 100, "mo": 80}, {"mat": 60, "mo": 30}, cerrada=True)
        self.assertEqual(ot["proy"]["cd"], 90)

    def test_fabricada_al_100_usa_el_real(self):
        ot = _ot(100, {"mat": 100, "mo": 80}, {"mat": 60, "mo": 30})
        self.assertEqual(ot["proy"]["cd"], 90)


class MargenTest(unittest.TestCase):
    def test_margenes(self):
        self.assertEqual(eco.margenes(1000, 20, 600, 80), (38.0, 30.0))
        self.assertEqual(eco.margenes(0, 0, 100, 0), (None, None))


class EstructuraTest(unittest.TestCase):
    def test_mantenimiento_y_gastos_fijos_se_reparten_una_sola_vez(self):
        a = _ot(50, {"mat": 300}, {}, gg=40)
        b = _ot(100, {"mat": 100}, {"mat": 100}, gg=10)
        mant = _ot(0, {}, {"mat": 30}, mant=True)
        info = eco.asignar_estructura([a, b, mant], 50)
        self.assertEqual(info["total"], 50 + 30 + 40 * 0.5)
        self.assertAlmostEqual(a["estructura"] + b["estructura"], info["total"])
        self.assertAlmostEqual(a["estructura"], info["total"] * 0.75)


class EvmTest(unittest.TestCase):
    def test_margen_a_hoy_usa_lo_gastado_e_ignora_ot_sin_gastos(self):
        empezada = _ot(100, {"mat": 800}, {"mat": 300}, pv=1000)
        sin_empezar = _ot(0, {"mat": 400}, {}, pv=500)
        eco.asignar_estructura([empezada, sin_empezar], 100)
        res = eco.resumen([empezada, sin_empezar])
        self.assertAlmostEqual(res["margen_obra_hoy"], 70.0)
        self.assertAlmostEqual(res["margen_neto_hoy"], 60.0)
    def test_resumen_no_cuenta_dos_veces_el_mantenimiento(self):
        obra = _ot(50, {"mat": 100}, {"mat": 60})
        mant = _ot(0, {}, {"mat": 30}, mant=True)
        self.assertEqual(eco.resumen([obra, mant])["r"]["cd"], 60)
        self.assertEqual(eco.resumen([mant])["r"]["cd"], 30)
    def test_cpi_ignora_materiales_comprados_por_adelantado(self):
        ot = _ot(50, {"mat": 1000, "mo": 200}, {"mat": 1000, "mo": 100})
        self.assertEqual(eco.evm([ot])["cpi"], 1.0)

    def test_spi_solo_con_programacion(self):
        sin_plan = _ot(100, {"mat": 100}, {}, programada=False)
        datos = eco.evm([sin_plan])
        self.assertIsNone(datos["spi"])
        self.assertEqual(datos["cobertura_spi"], 0.0)

    def test_venta_ejecutada_por_mes_segun_avance(self):
        aprobado = {"ARMADO": date(2026, 11, 20), "SOLDADURA": date(2026, 12, 5)}
        piezas = [eco.ind.Pieza(1, "P1", "PINTADA", 1, 100, aprobados=aprobado)]
        ot = {"p": {"pv": 1000.0}, "piezas": piezas}
        meses = ["2026-10", "2026-11", "2026-12"]
        self.assertEqual(eco.venta_por_mes([ot], meses, hoy=date(2026, 12, 23)), [0.0, 700.0, 100.0])

    def test_reparto_mensual_suma_el_total(self):
        partes = eco.repartir_por_mes(100.0, date(2026, 1, 31), date(2026, 3, 1))
        self.assertEqual(list(partes), ["2026-01", "2026-02", "2026-03"])
        self.assertEqual(sum(partes.values()), 100.0)
        self.assertAlmostEqual(partes["2026-02"], 100 * 28 / 30)


if __name__ == "__main__":
    unittest.main()
