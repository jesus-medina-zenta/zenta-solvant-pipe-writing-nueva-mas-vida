from collections import Counter
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.cloud.firestore_v1.base_query import FieldFilter

from src.models.firestore_records import FirestoreCallRecord
from src.pipeline import Pipeline
from src.services.firestore_service import FirestoreService


def main() -> None:
    service = FirestoreService()
    print("connect", service.connect())
    target_date = service.target_date
    if target_date is None:
        from datetime import datetime

        target_date = datetime.now(service.target_timezone).date()

    start_utc, end_utc = service._get_utc_bounds_for_target_date(target_date)
    all_today_by_agent = Counter()
    all_today = 0
    query = (
        service.client.collection(service.collection)
        .where(filter=FieldFilter("processed_at", ">=", start_utc.isoformat()))
        .where(filter=FieldFilter("processed_at", "<", end_utc.isoformat()))
    )
    for snapshot in query.stream():
        data = snapshot.to_dict()
        data["document_id"] = snapshot.id
        service._normalize_agent_id(data)
        date_match = service._is_target_date_record(data, target_date)
        if date_match:
            all_today += 1
            all_today_by_agent[data.get("agent_id") or "<sin_agent_id>"] += 1

    print("all_today_any_agent", all_today)
    print("all_today_by_agent", dict(all_today_by_agent))

    docs = service.extract(service.collection)

    pipeline = Pipeline()
    doc_600, doc_200, errors = pipeline.process_and_classify_documents(docs)

    reasons = Counter()
    outcomes = Counter()
    agents = Counter()
    missing_rut = []
    model_errors = []

    for record in docs:
        try:
            call_record = FirestoreCallRecord(**record)
            agents[call_record.agent_id] += 1

            rut = call_record.get_rut()
            outcome = call_record.get_final_call_outcome()
            outcomes[outcome] += 1

            if not rut:
                reasons["sin_rut_valido"] += 1
                dynamic_variables = record.get("dynamic_variables", {})
                missing_rut.append(
                    (
                        record.get("conversation_id"),
                        record.get("document_id"),
                        dynamic_variables.get("rut")
                        if isinstance(dynamic_variables, dict)
                        else None,
                    )
                )
            elif not outcome:
                reasons["sin_outcome"] += 1
            else:
                reasons["ok_200"] += 1
        except Exception as exc:
            reasons["error_modelo"] += 1
            model_errors.append(
                (
                    record.get("conversation_id"),
                    type(exc).__name__,
                    str(exc)[:160],
                )
            )

    print("docs_filtrados", len(docs))
    print("doc200_generables", len(doc_200))
    print("doc600_generables", len(doc_600))
    print("errores_pipeline", errors)
    print("reasons", dict(reasons))
    print("outcomes", dict(outcomes))
    print("agents", dict(agents))
    print("missing_rut_count", len(missing_rut))
    print("missing_rut_samples", missing_rut[:20])
    print("model_errors", model_errors[:20])


if __name__ == "__main__":
    main()
