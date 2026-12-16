from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
import json
import sys

from google.cloud.firestore_v1.base_query import FieldFilter

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.services.firestore_service import FirestoreService


def flat_get(data, path):
    cur = data
    for part in path.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def main():
    service = FirestoreService()
    if not service.connect():
        print("connect False")
        return

    target_date = service.target_date or datetime.now(service.target_timezone).date()
    start_utc, end_utc = service._get_utc_bounds_for_target_date(target_date)

    docs = (
        service.client.collection(service.collection)
        .where(filter=FieldFilter("processed_at", ">=", start_utc.isoformat()))
        .where(filter=FieldFilter("processed_at", "<", end_utc.isoformat()))
        .stream()
    )

    agents = Counter()
    batch_by_agent = defaultdict(Counter)
    call_names = Counter()
    phone_by_agent = defaultdict(Counter)
    sample_by_agent = defaultdict(list)
    dynamic_agent_fields = Counter()
    total = 0

    for doc in docs:
        total += 1
        data = doc.to_dict()
        agent_id = data.get("agent_id")
        agents[agent_id or "<missing>"] += 1
        batch_id = flat_get(data, "batch_call.batch_call_id") or "<no_batch>"
        batch_by_agent[agent_id or "<missing>"][batch_id] += 1
        call_name = data.get("call_name") or flat_get(data, "metadata.call_name") or flat_get(data, "dynamic_variables.call_name")
        if call_name:
            call_names[call_name] += 1
        phone = data.get("system__caller_id") or flat_get(data, "dynamic_variables.system__caller_id") or "<no_phone>"
        phone_by_agent[agent_id or "<missing>"][phone] += 1
        for key in [
            "system__current_agent_id",
            "system__agent_id",
            "dynamic_variables.system__current_agent_id",
            "dynamic_variables.system__agent_id",
            "dynamic_variables.agent_id",
            "metadata.agent_id",
        ]:
            val = flat_get(data, key)
            if val:
                dynamic_agent_fields[f"{key}={val}"] += 1
        if len(sample_by_agent[agent_id or "<missing>"]) < 5:
            sample_by_agent[agent_id or "<missing>"].append(
                {
                    "doc": doc.id,
                    "conversation_id": data.get("conversation_id"),
                    "agent_id": agent_id,
                    "processed_at": data.get("processed_at"),
                    "event_timestamp": data.get("event_timestamp"),
                    "batch_call": data.get("batch_call"),
                    "final_call_outcome": flat_get(data, "analysis.data_collection_results.final_call_outcome.value"),
                }
            )

    print(f"target_date {target_date.isoformat()}")
    print(f"utc_bounds {start_utc.isoformat()}..{end_utc.isoformat()}")
    print(f"total {total}")
    print(f"agents {dict(agents)}")
    print("batch_by_agent")
    for agent, counter in batch_by_agent.items():
        print(agent, dict(counter.most_common(20)))
    print(f"call_names {dict(call_names.most_common(20))}")
    print("phone_by_agent")
    for agent, counter in phone_by_agent.items():
        print(agent, dict(counter.most_common(20)))
    print(f"dynamic_agent_fields {dict(dynamic_agent_fields.most_common(50))}")
    print("samples")
    print(json.dumps(sample_by_agent, indent=2, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
