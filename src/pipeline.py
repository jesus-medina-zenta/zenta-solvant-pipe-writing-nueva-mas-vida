"""
LÃ³gica principal del pipeline ETL.
"""
import asyncio
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone

# models
from src.utils.fechas import fecha_reporte
from src.models.firestore_records import FirestoreCallRecord, Document600, Document200

# Services
from src.services.firestore_service import FirestoreService
from src.services.sftp_service import SFTPService
from src.services.file_service import FileService

from .config import (
    get_sftp_config,
    get_firestore_config,
    get_file_export_config,
)
from .utils.logger import get_logger

logger = get_logger(__name__)


class Pipeline:
    """
    Pipeline principal para procesamiento ETL.
    """

    def __init__(self):
        # Configs
        self.sftp_config = get_sftp_config()
        self.firestore_config = get_firestore_config()

        # Services
        self.sftp_service = SFTPService(self.sftp_config)
        self.firestore_service = FirestoreService()
        self.file_service = FileService("./temp")
        self.export_config = get_file_export_config()

        self.agent_names_by_id = self._parse_agent_names(self.firestore_config.agent_ids)
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None

    @staticmethod
    def _parse_agent_names(agent_ids: str) -> Dict[str, str]:
        agent_names_by_id = {}

        for item in agent_ids.split(","):
            item = item.strip()

            if not item or "=" not in item:
                continue

            agent_id, agent_name = item.split("=", 1)
            agent_id = agent_id.strip()
            agent_name = agent_name.strip()

            if agent_id and agent_name:
                agent_names_by_id[agent_id] = agent_name

        return agent_names_by_id

    async def run(self) -> bool:
        """
        Ejecuta el pipeline completo.

        Returns:
            bool: True si el pipeline fue exitoso, False en caso contrario.
        """
        self.start_time = datetime.now(timezone.utc)
        logger.info("Iniciando ejecuciÃ³n del pipeline")

        try:
            logger.info("Iniciando extracciÃ³n de Firestore")
            firestore_data = await self.extract_from_firestore()

            logger.debug(
                f"Datos extraÃ­dos: {len(firestore_data) if firestore_data else 0} registros"
            )

            if firestore_data is None:
                logger.error("Extraccion de Firestore fallida")
                return False

            if not firestore_data:
                logger.warning("No se encontraron datos en Firestore")
                return True

            logger.info("Procesando y clasificando documentos...")
            doc_600_list, doc_200_list, errors = self.process_and_classify_documents(
                firestore_data
            )

            success = True

            if doc_600_list:
                logger.info(f"Generando archivo 600 con {len(doc_600_list)} registros...")
                success_600 = await self.generate_file_600(doc_600_list)
                success = success and success_600

            if doc_200_list:
                logger.info(f"Generando archivo 200 con {len(doc_200_list)} registros...")
                success_200 = await self.generate_file_200(doc_200_list)
                success = success and success_200

            if success:
                logger.info("Pipeline completado exitosamente")
            else:
                logger.error("Pipeline completado con errores")

            return success

        except Exception as e:
            logger.exception(f"Error en el pipeline: {e}")
            return False

        finally:
            self.end_time = datetime.now(timezone.utc)
            duration = (self.end_time - self.start_time).total_seconds()
            logger.info(f"Pipeline finalizado. DuraciÃ³n: {duration:.2f} segundos")

    async def extract_from_firestore(self) -> Optional[List[Dict[str, Any]]]:
        """
        Extrae registros de llamadas desde Firestore.
        """
        try:
            if not self.firestore_config.agent_ids.strip():
                raise ValueError("FIRESTORE_AGENT_IDS debe estar configurado")

            if not self.firestore_service.connect():
                logger.error("No se pudo conectar a Firestore")
                return None

            documents = await asyncio.to_thread(
                self.firestore_service.extract,
                get_firestore_config().collection,
            )

            logger.info(
                f"ExtracciÃ³n completada: {len(documents)} registros del dÃ­a actual "
                f"para agentes {self.firestore_config.agent_ids}"
            )

            return documents

        except Exception as e:
            logger.error(f"Error en extracciÃ³n de Firestore: {e}")
            return None

    def process_and_classify_documents(
        self,
        raw_records: List[Dict[str, Any]],
    ) -> tuple[List[Document600], List[Document200], int]:
        """
        Procesa registros y los clasifica para archivos 600 y 200.
        PP genera ambos archivos: 600 y 200.
        """
        doc_600_list = []
        doc_200_list = []
        errors = 0

        for record in raw_records:
            try:
                call_record = FirestoreCallRecord(**record)
                rut = call_record.get_rut() or "00000000"

                if rut == "00000000":
                    logger.warning(
                        f"Registro sin RUT valido, se usa fallback 00000000: "
                        f"{call_record.conversation_id}"
                    )

                final_outcome = call_record.get_final_call_outcome()

                if not final_outcome:
                    logger.warning(
                        f"Registro sin outcome: {call_record.conversation_id}"
                    )
                    errors += 1
                    continue

                agent_name = call_record.get_agent_name(self.agent_names_by_id)

                if final_outcome == "PP":
                    due_date = call_record.get_due_date()
                    amount_due = call_record.get_amount_due()

                    if not due_date or amount_due is None:
                        logger.warning(
                            f"Promesa de pago sin datos completos, se genera 600 "
                            f"con fallback de fecha/monto: "
                            f"{call_record.conversation_id}"
                        )

                    doc_600 = Document600(
                        rut=rut,
                        agent_id=agent_name,
                        processed_at=call_record.get_processed_datetime(),
                        due_date=due_date or "",
                        amount_due=amount_due if amount_due is not None else 0,
                    )
                    doc_600_list.append(doc_600)
                    logger.debug(
                        f"Documento 600 creado para: {call_record.conversation_id}"
                    )

                doc_200 = Document200(
                    rut=rut,
                    processed_at=call_record.get_processed_datetime(),
                    codigo_resultado=final_outcome,
                    agent_name=agent_name,
                    phone_number=call_record.get_phone_number(),
                    call_duration=call_record.call_duration_secs,
                )
                doc_200_list.append(doc_200)

                logger.debug(
                    f"Documento 200 ({final_outcome}) creado para: "
                    f"{call_record.conversation_id}"
                )

            except Exception as e:
                logger.error(
                    f"Error procesando registro "
                    f"{record.get('conversation_id', 'unknown')}: {e}"
                )
                errors += 1

        logger.info(
            f"Procesamiento completado: {len(doc_600_list)} archivo 600, "
            f"{len(doc_200_list)} archivo 200, {errors} errores"
        )

        return doc_600_list, doc_200_list, errors

    async def generate_file_600(self, documents: List[Document600]) -> bool:
        """
        Genera archivo 600 con estructura de posiciones fijas.
        """
        try:
            await self.file_service.connect()

            timestamp = fecha_reporte(self.firestore_service.target_date, self.firestore_service.target_timezone).strftime("%Y%m%d")
            filename = f"{timestamp}_600ZENTA.txt"

            content_lines = [doc.build_line() for doc in documents]
            self._validate_fixed_width_lines(content_lines, 87, "600")

            temp_path = self.file_service.base_path / filename
            self._write_crlf_file(temp_path, content_lines)

            logger.info(
                f"Archivo 600 generado: {filename} con {len(content_lines)} lÃ­neas"
            )

            remote_path = f"{self.export_config.sftp_txt_path}/{filename}"
            success = await self._upload_to_sftp(str(temp_path), remote_path)

            if temp_path.exists():
                temp_path.unlink()

            return success

        except Exception as e:
            logger.error(f"Error generando archivo 600: {e}")
            return False

    async def generate_file_200(self, documents: List[Document200]) -> bool:
        """
        Genera archivo 200 con estructura de posiciones fijas.
        Cada lÃ­nea debe tener 175 caracteres y terminar con CRLF.
        """
        try:
            await self.file_service.connect()

            timestamp = fecha_reporte(self.firestore_service.target_date, self.firestore_service.target_timezone).strftime("%Y%m%d")
            filename = f"{timestamp}_200ZENTA.txt"

            content_lines = [doc.build_line() for doc in documents]
            self._validate_fixed_width_lines(content_lines, 175, "200")

            temp_path = self.file_service.base_path / filename
            self._write_crlf_file(temp_path, content_lines)

            logger.info(
                f"Archivo 200 generado: {filename} con {len(content_lines)} lÃ­neas"
            )

            remote_path = f"{self.export_config.sftp_txt_path}/{filename}"
            success = await self._upload_to_sftp(str(temp_path), remote_path)

            if temp_path.exists():
                temp_path.unlink()

            return success

        except Exception as e:
            logger.error(f"Error generando archivo 200: {e}")
            return False

    @staticmethod
    def _validate_fixed_width_lines(
        content_lines: List[str],
        expected_length: int,
        file_type: str,
    ) -> None:
        bad_lines = [
            (index + 1, len(line))
            for index, line in enumerate(content_lines)
            if len(line) != expected_length
        ]

        if bad_lines:
            raise ValueError(
                f"Archivo {file_type} con lÃ­neas de largo incorrecto. "
                f"Esperado: {expected_length}. Errores: {bad_lines[:10]}"
            )

    @staticmethod
    def _write_crlf_file(temp_path, content_lines: List[str]) -> None:
        with open(temp_path, "w", encoding="utf-8", newline="") as f:
            f.write("\r\n".join(content_lines) + "\r\n")

    async def _upload_to_sftp(self, local_path: str, remote_path: str) -> bool:
        """
        Sube un archivo al SFTP.
        """
        try:
            success = await asyncio.to_thread(
                self._sync_upload_to_sftp,
                local_path,
                remote_path,
            )

            if success:
                logger.info(f"Archivo subido exitosamente: {remote_path}")
            else:
                logger.error(f"Error subiendo archivo: {remote_path}")

            return success

        except Exception as e:
            logger.error(f"Error en _upload_to_sftp: {e}")
            return False

    def _sync_upload_to_sftp(self, local_path: str, remote_path: str) -> bool:
        """
        OperaciÃ³n sÃ­ncrona de subida a SFTP.
        """
        try:
            if not self.sftp_service.connect():
                logger.error("No se pudo conectar al servidor SFTP")
                return False

            return self.sftp_service.upload_file(local_path, remote_path)

        except Exception as e:
            logger.error(f"Error en _sync_upload_to_sftp: {e}")
            return False

        finally:
            self.sftp_service.disconnect()

