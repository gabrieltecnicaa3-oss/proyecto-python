import sqlite3
import unittest
from datetime import date

import indicadores as ind
from proceso_utils import _tipo_hallazgo_control


class IndicadoresTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.execute(
            "CREATE TABLE ordenes_trabajo (id INTEGER, obra TEXT, esquema_pintura TEXT, es_mantenimiento INTEGER)"
        )
        self.db.execute(
            "CREATE TABLE procesos (id INTEGER PRIMARY KEY, posicion TEXT, obra TEXT, ot_id INTEGER, proceso TEXT,"
            " fecha TEXT, estado TEXT, reproceso TEXT, re_inspeccion TEXT, cantidad REAL, peso REAL,"
            " descripcion TEXT, eliminado INTEGER DEFAULT 0)"
        )
        self.db.execute(
            "CREATE TABLE partes_trabajo (fecha TEXT, ot_id INTEGER, horas REAL,"
            " lun REAL, mar REAL, mie REAL, jue REAL, vie REAL, sab REAL)"
        )
        self.db.executemany(
            "INSERT INTO ordenes_trabajo VALUES (?,?,?,?)",
            [(1, "A", "Epoxi", 0), (2, "B", "Galvanizado", 0), (3, "ADM", "", 1)],
        )

    def fila(self, posicion, proceso=None, ot_id=1, cantidad=1, peso=10, estado="OK", fecha="2026-12-10", **extra):
        valores = {
            "posicion": posicion, "obra": "A" if ot_id != 2 else "B", "ot_id": ot_id, "proceso": proceso,
            "fecha": fecha if proceso else None, "estado": estado if proceso else None,
            "cantidad": cantidad, "peso": peso, **extra,
        }
        self.db.execute(
            f"INSERT INTO procesos ({','.join(valores)}) VALUES ({','.join('?' * len(valores))})",
            list(valores.values()),
        )

    def piezas(self):
        return {(p.ot_id, p.posicion): p for p in ind.cargar_piezas(self.db)[0]}

    def test_cada_tipo_completo_llega_a_100(self):
        for posicion, ot_id in (("B1", 1), ("B2", 2), ("INS1", 1)):
            self.fila(posicion, ot_id=ot_id)
            for proceso in ("ARMADO", "SOLDADURA", "PINTURA", "DESPACHO"):
                self.fila(posicion, proceso, ot_id=ot_id)
        self.assertEqual([p.avance for p in self.piezas().values()], [100, 100, 100])

    def test_galvanizada_soldada_sin_despachar(self):
        self.fila("B1", ot_id=2)
        self.fila("B1", "ARMADO", ot_id=2)
        self.fila("B1", "SOLDADURA", ot_id=2)
        self.assertEqual(ind.avance(self.piezas().values()), 95)

    def test_instancias_cuentan_una_unidad_cada_una(self):
        for n in (1, 2, 3):
            self.fila(f"C1-{n}", cantidad=3, peso=100)
        self.fila("C1-1", "ARMADO", cantidad=None, peso=None)
        piezas = self.piezas().values()
        self.assertEqual(ind.kg_totales(piezas), 300)
        self.assertEqual(ind.kg_fabricados(piezas), 100)
        self.assertAlmostEqual(ind.avance(piezas), 70 / 3)

    def test_unidades_sin_expandir_y_casos_dudosos(self):
        self.fila("A6", cantidad=18, peso=2)
        self.fila("V-1", cantidad=2)
        self.fila("C2-1", cantidad=2)
        self.fila("C2-2", cantidad=2, eliminado=1)
        piezas = self.piezas()
        self.assertEqual(piezas[1, "A6"].kg, 36)
        self.assertEqual((piezas[1, "V-1"].unidades, piezas[1, "V-1"].revisar_unidades), (2, True))
        self.assertEqual(piezas[1, "C2-1"].unidades, 1)

    def test_secuencia_etapas_de_pintura_y_reinspeccion(self):
        self.fila("B1")
        self.fila("B1", "SOLDADURA")
        self.assertEqual(self.piezas()[1, "B1"].avance, 0)
        self.fila(
            "B1", "ARMADO", estado="NC", fecha="2026-11-20",
            re_inspeccion="Ciclo: 1 | Proceso: ARMADO | Fecha: 2026-12-02 | Operario: x | Estado: OK",
        )
        self.fila("B1", "PINTURA", reproceso="ETAPA:SUPERFICIE")
        pieza = self.piezas()[1, "B1"]
        self.assertEqual(pieza.avance, 80)
        self.assertEqual(pieza.aprobados["ARMADO"], date(2026, 12, 2))
        self.assertEqual(ind.kg_fabricados([pieza], date(2026, 12, 1), date(2026, 12, 31)), 10)
        self.assertEqual(ind.kg_fabricados([pieza], date(2026, 11, 1), date(2026, 11, 30)), 0)

    def test_control_sin_ot(self):
        self.fila("B1")
        self.fila("B1", "ARMADO", ot_id=None)
        self.fila("ZZ", "ARMADO", ot_id=None)
        piezas, sin_ot = ind.cargar_piezas(self.db)
        self.assertEqual((piezas[0].avance, sin_ot), (70, 1))

    def test_plan_y_eficiencia_sobre_las_mismas_ot(self):
        for ot_id in (1, 2):
            self.fila("B1", ot_id=ot_id)
        self.fila("B1", "ARMADO", fecha="2026-12-05")
        self.fila("B1", "SOLDADURA", fecha="2026-12-20")
        piezas = ind.cargar_piezas(self.db, ot_ids=[1, 2])[0]

        plan = ind.real_contra_plan(piezas, {1: (date(2026, 12, 1), date(2026, 12, 20))}, date(2026, 12, 10))
        self.assertEqual((plan["real"], plan["plan"], plan["cobertura"]), (70, 50, 50))

        self.db.execute("INSERT INTO partes_trabajo VALUES ('2026-12-07',1,35,35,0,0,0,0,0)")
        registros = ind.cargar_horas(self.db)
        self.assertEqual(ind.eficiencia_hs(piezas, {1: 100, 2: 0}, registros, date(2026, 12, 10)), (70, 35))
        self.assertEqual(ind.eficiencia_hs(piezas, {1: 100}, registros)[0], 80)

    def test_horas_por_dia_trabajado(self):
        self.db.executemany(
            "INSERT INTO partes_trabajo VALUES (?,?,?,?,?,?,?,?,?)",
            [
                ("2026-11-30", 1, 30, 5, 5, 5, 5, 5, 5),
                ("2026-11-30", 1, 10, 0, 0, 0, 0, 0, 0),
                ("2026-11-30", 3, 8, 8, 0, 0, 0, 0, 0),
            ],
        )
        registros = ind.cargar_horas(self.db)
        productivas = ind.ots_productivas(self.db)
        self.assertEqual(ind.horas(registros, hasta=date(2026, 11, 30), ot_ids=productivas), 7)
        self.assertEqual(ind.horas(registros, desde=date(2026, 12, 1), ot_ids=productivas), 33)
        self.assertEqual(ind.horas(registros), 48)


class HallazgoControlTest(unittest.TestCase):
    def test_hallazgo_sigue_contando_tras_aprobar_la_reinspeccion(self):
        ciclo = "Ciclo: 1 | Proceso: PINTURA | Fecha: 2026-12-16 | Operario: x | Estado: OK | Motivo: {}"
        casos = [
            ("NO CONFORME", "", "NC"),
            ("OK", ciclo.format("falta espesor"), "NC"),
            ("OK", ciclo.format("[FONDO] OBS. Accion correctiva: lijar"), "OBS"),
            ("OK", ciclo.format("[FONDO] OP MEJORA"), "OM"),
            ("OK", "", None),
        ]
        for estado, reinspeccion, esperado in casos:
            self.assertEqual(_tipo_hallazgo_control(estado, reinspeccion), esperado, (estado, reinspeccion))


class PeriodoComparableTest(unittest.TestCase):
    def _rango(self, *args):
        p = ind.periodo_comparable(*args)
        return [p["desde"], p["hasta"], p["anterior_desde"], p["anterior_hasta"], p["en_curso"]]

    def test_periodos_en_curso_usan_los_mismos_dias(self):
        miercoles = date(2026, 12, 23)
        self.assertEqual(self._rango("semana", miercoles), [
            date(2026, 12, 21), miercoles, date(2026, 12, 14), date(2026, 12, 16), True])
        self.assertEqual(self._rango("mes", date(2027, 3, 31))[2:4], [date(2027, 2, 1), date(2027, 2, 28)])

    def test_periodos_cerrados_y_rango(self):
        hoy = date(2026, 12, 23)
        self.assertEqual(self._rango("semana_anterior", hoy), [
            date(2026, 12, 14), date(2026, 12, 20), date(2026, 12, 7), date(2026, 12, 13), False])
        self.assertEqual(self._rango("mes_anterior", hoy), [
            date(2026, 11, 1), date(2026, 11, 30), date(2026, 10, 1), date(2026, 10, 31), False])
        self.assertEqual(self._rango("custom", hoy, date(2026, 12, 30), date(2026, 12, 14)), [
            date(2026, 12, 14), hoy, date(2026, 12, 4), date(2026, 12, 13), True])

    def test_sin_base_o_sin_carga_no_hay_variacion(self):
        self.assertIsNone(ind.variacion(0, 198, en_curso=True))
        self.assertIsNone(ind.variacion(50, 0))
        self.assertEqual(ind.variacion(0, 198), -100.0)

    def test_atraso_por_entrega_o_por_programa(self):
        hoy = date(2026, 12, 23)
        self.assertEqual(ind.estado_atraso(98, None, date(2026, 12, 20), hoy), "Entrega vencida")
        self.assertEqual(ind.estado_atraso(40, 46, None, hoy), "Atrasada")
        self.assertIsNone(ind.estado_atraso(41, 46, date(2026, 12, 30), hoy))


if __name__ == "__main__":
    unittest.main()
