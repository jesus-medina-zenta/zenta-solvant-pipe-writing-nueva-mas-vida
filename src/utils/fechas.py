"""Fecha del reporte diario, independiente de la hora UTC del contenedor."""
from datetime import date, datetime
from typing import Optional
from zoneinfo import ZoneInfo


def fecha_reporte(fecha_objetivo: Optional[date], zona_horaria: ZoneInfo, ahora: Optional[datetime] = None) -> date:
    """Dia que nombra los archivos 200/600: el configurado o, si no hay, hoy en la zona del negocio."""
    if fecha_objetivo:
        return fecha_objetivo
    return (ahora or datetime.now(zona_horaria)).astimezone(zona_horaria).date()
