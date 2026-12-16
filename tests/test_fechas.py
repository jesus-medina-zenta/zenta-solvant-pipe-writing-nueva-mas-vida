from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from src.utils.fechas import fecha_reporte

CHILE = ZoneInfo("America/Santiago")


def test_usa_la_fecha_configurada():
    assert fecha_reporte(date(2026, 10, 10), CHILE) == date(2026, 10, 10)


def test_a_las_20_en_chile_es_el_mismo_dia():
    assert fecha_reporte(None, CHILE, datetime(2026, 10, 13, 23, 5, tzinfo=timezone.utc)) == date(2026, 10, 13)


def test_despues_de_las_21_en_chile_no_salta_al_dia_siguiente():
    # 00:30 UTC del 14 son las 21:30 del 13 en Chile: el archivo debe seguir siendo del 13.
    assert fecha_reporte(None, CHILE, datetime(2026, 10, 14, 0, 30, tzinfo=timezone.utc)) == date(2026, 10, 13)
