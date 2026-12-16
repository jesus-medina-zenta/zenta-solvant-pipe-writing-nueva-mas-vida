from datetime import datetime, timezone

from src.models.firestore_records import Document200


def test_document_200_build_line_has_fixed_width_175():
    document = Document200(
        rut="1234567",
        processed_at=datetime(2026, 6, 3, 12, 30, 45, tzinfo=timezone.utc),
        codigo_resultado="NC",
        agent_name="ZNT_TRI",
        phone_number="+56930012345",
        call_duration=120,
    )

    line = document.build_line()

    assert len(line) == 175
    assert line[:4] == "2006"
    assert line[4:29] == "TRI01234567".ljust(25)
    assert line[132:137] == "00009"
    assert line[137:] == " " * 38


def test_document_200_build_line_does_not_mutate_rut():
    document = Document200(
        rut="1234567",
        processed_at=datetime(2026, 6, 3, 12, 30, 45, tzinfo=timezone.utc),
        codigo_resultado="NC",
        agent_name="ZNT_TRI",
    )

    document.build_line()

    assert document.rut == "1234567"
