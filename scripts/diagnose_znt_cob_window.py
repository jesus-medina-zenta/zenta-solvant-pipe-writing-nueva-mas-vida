from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

from google.cloud.firestore_v1.base_query import FieldFilter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.services.firestore_service import FirestoreService
from src.pipeline import Pipeline
from src.models.firestore_records import FirestoreCallRecord


TARGET_AGENT = "agent_3601kreacq35erza9c88pxx7rvhn"
TARGET_AGENT_NAME = "ZNT_COB"
WINDOW_DAYS = 7


def get_agent_id(data):
    if data.get("agent_id"):
        return data.get("agent_id")
    if data.get("system__current_agent_id"):
        return data.get("system__current_agent_id")
    dynamic = data.get("dynamic_variables")
    if isinstance(dynamic, dict):
        return dynamic.get("system__current_agent_id")
    return None


def main():
    service = FirestoreService()
    if not service.connect():
        print("connect False")
        return

    tz = service.target_timezone or ZoneInfo("America/Santiago")
    end_local_date = service.target_date or datetime.now(tz).date()
    start_local_date = end_local_date - timedelta(days=WINDOW_DAYS - 1)
    start_utc, _ = service._get_utc_bounds_for_target_date(start_local_date)
    _, end_utc = service._get_utc_bounds_for_target_date(end_local_date)

    docs = (
        service.client.collection(service.collection)
        .where(filter=FieldFilter("processed_at", ">=", start_utc.isoformat()))
        .where(filter=FieldFilter("processed_at", "<", end_utc.isoformat()))
        .stream()
    )

    by_date_agent = defaultdict(Counter)
    by_agent = Counter()
    cob_docs = []
    cob_outcomes = Counter()
    cob_errors = Counter()
    cob_doc200 = 0
    cob_doc600 = 0

    total = 0
    missing_processed_at = 0
    missing_agent = 0
    for doc in docs:
        total += 1
        data = doc.to_dict()
        data["document_id"] = doc.id
        agent_id = get_agent_id(data)
        processed_at = data.get("processed_at")
        if not processed_at:
            missing_processed_at += 1
            continue
        if not agent_id:
            missing_agent += 1
            agent_id = "<sin_agent_id>"

        processed_dt = datetime.fromisoformat(str(processed_at).replace("Z", "+00:00"))
        if processed_dt.tzinfo is None:
            processed_dt = processed_dt.replace(tzinfo=ZoneInfo("UTC"))
        local_date = processed_dt.astimezone(tz).date().isoformat()

        by_date_agent[local_date][agent_id] += 1
        by_agent[agent_id] += 1

        if agent_id == TARGET_AGENT:
            cob_docs.append((doc.id, data))
            try:
                record = FirestoreCallRecord(**data)
                outcome = record.get_final_call_outcome() or "<sin_outcome>"
                cob_outcomes[outcome] += 1
                rut = record.get_rut()
                if not rut:
                    cob_errors["sin_rut_valido"] += 1
                    continue
                cob_doc200 += 1
                if outcome == "PP" and record.get_due_date() and record.get_amount_due():
                    cob_doc600 += 1
            except Exception as exc:
                cob_errors[f"model_error:{type(exc).__name__}"] += 1

    print(f"window_local_dates {start_local_date.isoformat()}..{end_local_date.isoformat()}")
    print(f"collection {service.collection}")
    print(f"total_window_docs {total}")
    print(f"missing_processed_at {missing_processed_at}")
    print(f"missing_agent {missing_agent}")
    print(f"by_agent {dict(by_agent)}")
    print(f"{TARGET_AGENT_NAME}_docs {len(cob_docs)}")
    print(f"{TARGET_AGENT_NAME}_outcomes {dict(cob_outcomes)}")
    print(f"{TARGET_AGENT_NAME}_doc200_generables {cob_doc200}")
    print(f"{TARGET_AGENT_NAME}_doc600_generables {cob_doc600}")
    print(f"{TARGET_AGENT_NAME}_errors {dict(cob_errors)}")
    print("by_date_agent")
    for day in sorted(by_date_agent):
        print(day, dict(by_date_agent[day]))
    print(f"{TARGET_AGENT_NAME}_sample_ids {[doc_id for doc_id, _ in cob_docs[:20]]}")


if __name__ == "__main__":
    main()
