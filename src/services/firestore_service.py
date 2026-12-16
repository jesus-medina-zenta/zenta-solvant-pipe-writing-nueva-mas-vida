from datetime import date, datetime, time, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo
from google.cloud import firestore
from google.cloud.firestore_v1.base_query import FieldFilter
from src.models.data_models import DataRecord
from src.utils.logger import get_logger
from src.config import get_firestore_config
import os
from dotenv import load_dotenv
load_dotenv()

logger = get_logger(__name__)

class FirestoreService:
    def __init__(self):
        self.client: Optional[firestore.Client] = None
        self.firestore_config = get_firestore_config()
        self.project_id = self.firestore_config.project_id
        self.collection = self.firestore_config.collection
        self.database = self.firestore_config.database
        self.agent_ids = [a.strip() for a in self.firestore_config.agent_ids.split(",") if a.strip()]
        self.agent_filter_ids = [a.split("=", 1)[0].strip() for a in self.agent_ids]
        self.target_timezone = ZoneInfo(self.firestore_config.target_timezone)
        self.target_date = self._parse_target_date(self.firestore_config.target_date)
        self.is_connected = False

    def connect(self) -> bool:
        if self.is_connected and self.client:
            return True
            
        try:
            if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
                logger.warning("GOOGLE_APPLICATION_CREDENTIALS no estÃ¡ configurado.")
            
            logger.info("Conectando a Firestore")
            self.client = firestore.Client(
                project=self.project_id, 
                database=self.database
            )
            
            # Validar conexiÃ³n real
            self.client.collection(self.collection).limit(1).get()
            
            self.is_connected = True
            logger.info("ConexiÃ³n establecida exitosamente")
            return True
        except Exception as e:
            logger.error("Error conectando a Firestore: %s", e, exc_info=True)
            self.is_connected = False
            return False

    def disconnect(self) -> None:
        if self.client:
            self.client = None
            self.is_connected = False
            logger.info("ConexiÃ³n a Firestore cerrada")

    def save_transformed_records(self, records: list, carga_id: str):
        collection_ref = self.client.collection(self.collection)
        for idx, record in enumerate(records):
            if isinstance(record, DataRecord):
                record_dict = record.model_dump(mode="json")
            else:
                record_dict = record
            doc_id = f"{carga_id}_{idx+1}"
            collection_ref.document(doc_id).set(record_dict)
        logger.info(f"{len(records)} registros guardados en la colecciÃ³n '{self.collection}'")

    def extract(self, collection: str, **kwargs) -> list[dict]:
        if not self.is_connected or not self.client:
            raise RuntimeError("No hay conexiÃ³n activa a Firestore. Llama a connect() primero.")
        
        try:
            #obtener colecciÃ³n
            collection_ref = self.client.collection(collection)

            #construir query hacia la colecciÃ³n
            target_date = self.target_date or datetime.now(self.target_timezone).date()
            start_utc, end_utc = self._get_utc_bounds_for_target_date(target_date)
            query = (
                collection_ref
                .where(filter=FieldFilter("processed_at", ">=", start_utc.isoformat()))
                .where(filter=FieldFilter("processed_at", "<", end_utc.isoformat()))
            )

            #filtro 2: fecha actual
            #query = self._apply_today_filter(query)

            #ordenar por fecha
            #query = query.order_by("processed_at", direction=firestore.Query.DESCENDING)

            docs = query.stream()
            
            documents = []
            stats = {
                "total": 0,
                "agent_match": 0,
                "date_match": 0,
                "skipped_agent": 0,
                "skipped_date": 0,
                "missing_processed_at": 0,
            }
            logger.info(
                f"Filtrando registros del dia: {target_date.isoformat()} "
                f"zona {self.firestore_config.target_timezone} "
                f"(processed_at >= {start_utc.isoformat()} y < {end_utc.isoformat()})"
            )
            for doc in docs:
                stats["total"] += 1
                doc_data = doc.to_dict()
                doc_data["document_id"] = doc.id
                self._normalize_agent_id(doc_data)
                if doc_data.get("agent_id") not in self.agent_filter_ids:
                    stats["skipped_agent"] += 1
                    continue

                stats["agent_match"] += 1
                date_match = self._is_target_date_record(doc_data, target_date)
                if date_match is None:
                    stats["missing_processed_at"] += 1
                    continue
                if not date_match:
                    stats["skipped_date"] += 1
                    continue

                stats["date_match"] += 1
                documents.append(doc_data)

            logger.info(
                "Resumen filtro Firestore: "
                f"total_leidos={stats['total']}, "
                f"agentes_validos={stats['agent_match']}, "
                f"fecha_valida={stats['date_match']}, "
                f"descartados_por_agente={stats['skipped_agent']}, "
                f"descartados_por_fecha={stats['skipped_date']}, "
                f"sin_processed_at={stats['missing_processed_at']}"
            )
            logger.info(f"{len(documents)} documentos extraidos de la coleccion '{collection}' para los agentes '{self.agent_filter_ids}'")
            return documents
        except Exception as e:
            logger.error("Error extrayendo datos de Firestore: %s", e, exc_info=True)
            raise
    
    def _is_target_date_record(self, doc_data: Dict[str, Any], target_date: date) -> Optional[bool]:
        """Verifica si un registro corresponde a la fecha objetivo."""
        try:
            processed_at_str = doc_data.get("processed_at")
            if not processed_at_str:
                logger.warning(f"Documento {doc_data.get('document_id')} sin campo 'processed_at'")
                return None

            processed_at_str = str(processed_at_str)
            if processed_at_str.endswith("Z"):
                processed_at_str = processed_at_str.replace("Z", "+00:00")

            processed_dt = datetime.fromisoformat(processed_at_str)
            if processed_dt.tzinfo is None:
                processed_dt = processed_dt.replace(tzinfo=timezone.utc)

            processed_date = processed_dt.astimezone(self.target_timezone).date()
            is_target_date = processed_date == target_date

            if is_target_date:
                logger.debug(f"Registro de la fecha objetivo: {processed_at_str}")

            return is_target_date
        except Exception as e:
            logger.warning(f"Error procesando fecha 'processed_at' en documento {doc_data.get('document_id')}: {e}")
            return False

    @staticmethod
    def _normalize_agent_id(doc_data: Dict[str, Any]) -> None:
        if doc_data.get("agent_id"):
            return

        agent_id = doc_data.get("system__current_agent_id")
        if not agent_id:
            dynamic_variables = doc_data.get("dynamic_variables")
            if isinstance(dynamic_variables, dict):
                agent_id = dynamic_variables.get("system__current_agent_id")

        if agent_id:
            doc_data["agent_id"] = agent_id

    def _get_utc_bounds_for_target_date(
        self,
        target_date: date,
    ) -> tuple[datetime, datetime]:
        start_local = datetime.combine(
            target_date,
            time.min,
            tzinfo=self.target_timezone,
        )
        end_local = datetime.combine(
            target_date,
            time.max,
            tzinfo=self.target_timezone,
        )

        return (
            start_local.astimezone(timezone.utc),
            end_local.astimezone(timezone.utc),
        )

    @staticmethod
    def _parse_target_date(target_date: Optional[str]) -> Optional[date]:
        if not target_date:
            return None

        for date_format in ("%Y-%m-%d", "%Y%m%d", "%d%m%Y"):
            try:
                return datetime.strptime(target_date, date_format).date()
            except ValueError:
                continue

        raise ValueError(
            "FIRESTORE_TARGET_DATE debe usar formato YYYY-MM-DD, YYYYMMDD o DDMMYYYY"
        )
