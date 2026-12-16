from collections import Counter
from datetime import datetime
from pathlib import Path
import json
import sys

from google.cloud.firestore_v1.base_query import FieldFilter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.services.firestore_service import FirestoreService


def main():
    service = FirestoreService()
    if not service.connect():
        print("connect False")
        return

    tz = service.target_timezone
    target_date = service.target_date or datetime.now(tz).date()
    start_utc, end_utc = service._get_utc_bounds_for_target_date(target_date)

    collection = "registro_archivos"
    docs = (
        service.client.collection(collection)
        .where(filter=FieldFilter("created_at", ">=", start_utc))
        .where(filter=FieldFilter("created_at", "<", end_utc))
        .stream()
    )

    rows = []
    agents = Counter()
    for doc in docs:
        data = doc.to_dict()
        agents[data.get("agent_id") or "<missing>"] += 1
        rows.append(
            {
                "id": doc.id,
                "agent_id": data.get("agent_id"),
                "agent_phone_number_id": data.get("agent_phone_number_id"),
                "call_name": data.get("call_name"),
                "status": data.get("status"),
                "created_at": data.get("created_at"),
                "updated_at": data.get("updated_at"),
                "file_name": data.get("file_name"),
            }
        )

    print(f"target_date {target_date.isoformat()}")
    print(f"collection {collection}")
    print(f"total {len(rows)}")
    print(f"agents {dict(agents)}")
    print(json.dumps(rows, indent=2, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
