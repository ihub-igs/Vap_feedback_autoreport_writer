"""
Pipeline completo de feedback:

1. Lee el último punto de control exitoso.
2. Consulta MySQL desde ese instante hasta la hora actual.
3. Conserva el registro más completo por cada name.
4. Calcula la similitud semántica.
5. Sincroniza Resultados, Filtro general y meta data en Google Sheets.
6. Genera los tres XLSX locales únicamente si SAVE_LOCAL_RESULTS=True.
7. Actualiza el punto de control solo cuando todo termina correctamente.

Dependencias:
    pip install mysql-connector-python python-dotenv pandas openpyxl \
        sentence-transformers filelock gspread google-auth
"""

import argparse
import hashlib
import math
import os
import platform
import random
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import mysql.connector
import pandas as pd
import gspread
from dotenv import load_dotenv
from filelock import FileLock, Timeout
from gspread.exceptions import APIError, SpreadsheetNotFound, WorksheetNotFound
from mysql.connector import Error as MySQLError
from openpyxl.chart import BarChart, LineChart, PieChart, Reference
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from sentence_transformers import SentenceTransformer, util


# ============================================================
# VARIABLES CONFIGURABLES
# ============================================================

# Carpeta donde está ubicado este archivo .py.
# Se obtiene automáticamente, sin depender de /home/ubuntu/VAP-Operations.
PROJECT_DIR = Path(__file__).resolve().parent

# Archivo .env ubicado junto al script.
ENV_PATH = PROJECT_DIR / ".env"

# Carpeta donde se guardarán todos los resultados.
RESULTS_DIR = PROJECT_DIR / "results"

# Cuando es False, no se crean archivos XLSX en la máquina. Google Sheets
# seguirá actualizándose y los DataFrames continuarán procesándose en memoria.
# Cámbialo a True si necesitas los tres respaldos locales.
SAVE_LOCAL_RESULTS = False

# Punto de control incremental. Para la primera ejecución, crea manualmente
# este TXT con una fecha como: 2026-07-13 o 2026-07-13 00:00:00
LAST_SUCCESSFUL_SYNC_PATH = PROJECT_DIR / "ultima_sincronizacion_exitosa.txt"

# Impide que dos ejecuciones del cron se superpongan en la misma máquina.
PROCESS_LOCK_PATH = PROJECT_DIR / ".feedback_vap_automatizado.lock"

# El límite final se obtiene mediante SELECT NOW() desde MySQL, por lo que
# utiliza el mismo reloj de referencia que cfr.created_at.
CHECKPOINT_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"

# Archivos de salida dentro de la carpeta "results".
RAW_QUERY_OUTPUT_PATH = RESULTS_DIR / "consulta_feedback_bruta.xlsx"
FILTERED_OUTPUT_PATH = RESULTS_DIR / "consulta_feedback_unicos.xlsx"
EXCEL_OUTPUT_PATH = RESULTS_DIR / "resultados_similitud_feedback.xlsx"

# Llave JSON de la cuenta de servicio. Puede sobrescribirse con la variable
# GOOGLE_SERVICE_ACCOUNT_PATH del .env. Si allí se usa una ruta relativa, se
# resolverá desde PROJECT_DIR.
DEFAULT_GOOGLE_SERVICE_ACCOUNT_PATH = (
    PROJECT_DIR / "credentials" / "google_service_account.json"
)

# La URL completa (o solo el ID) se lee desde GOOGLE_SPREADSHEET_URL. Por
# compatibilidad también se acepta GOOGLE_SPREADSHEET_ID.
GOOGLE_RESULTS_WORKSHEET = "Resultados"
GOOGLE_FILTER_WORKSHEET = "Filtro general"
GOOGLE_METADATA_WORKSHEET = "meta data"
GOOGLE_APPEND_BATCH_SIZE = 500
GOOGLE_RESERVED_DATA_ROWS = 50000
GOOGLE_API_MAX_RETRIES = 5
GOOGLE_API_BASE_DELAY_SECONDS = 2
GOOGLE_API_MAX_DELAY_SECONDS = 30

# Google Sheets cambia el separador de argumentos de las fórmulas según la
# configuración regional del documento. Déjalo en None para detectarlo de
# forma automática. Solo usa "," o ";" si necesitas forzarlo manualmente.
GOOGLE_FORMULA_SEPARATOR_OVERRIDE = None

# Idiomas cuyas hojas de cálculo normalmente usan punto y coma como separador
# de argumentos. La detección se hace con Spreadsheet.locale de Google Sheets.
GOOGLE_SEMICOLON_FORMULA_LANGUAGES = {
    "af", "bg", "ca", "cs", "da", "de", "el", "es", "et", "eu",
    "fi", "fr", "gl", "hr", "hu", "id", "is", "it", "lt", "lv",
    "nl", "no", "pl", "pt", "ro", "ru", "sk", "sl", "sr", "sv",
    "tr", "uk", "vi",
}

GOOGLE_METADATA_COLUMNS = [
    "execution_id",
    "status",
    "process_started_at",
    "process_finished_at",
    "duration_seconds",
    "query_start_inclusive",
    "query_end_exclusive",
    "raw_rows",
    "unique_rows",
    "evaluated_rows",
    "not_evaluated_rows",
    "new_rows_resultados",
    "duplicates_omitted_resultados",
    "new_rows_filtro_general",
    "duplicates_omitted_filtro_general",
    "checkpoint_updated_to",
    "local_files_saved",
    "embedding_model",
    "machine",
    "detail",
]

# Configuración de conexión y reintentos.
DB_CONNECT_MAX_RETRIES = 5
DB_CONNECT_BASE_DELAY_SECONDS = 2
DB_CONNECT_MAX_DELAY_SECONDS = 30
DB_CONNECT_TIMEOUT_SECONDS = 20

# Configuración de la primera etapa: conservar registros únicos.
RETRAINING_ID_COLUMN = "_call_feedback_retraining_id"
UNIQUE_COLUMN = "name"
IGNORED_COLUMNS = ["name_agent", RETRAINING_ID_COLUMN]

RAW_QUERY_OUTPUT_SHEET = "consulta_bruta"
FILTERED_OUTPUT_SHEET = "unicos_mejor_registro"

OUTPUT_SHEET_ORIGINAL = "original"
OUTPUT_SHEET_WITH_SIMILARITY = "con_similitud"
OUTPUT_SHEET_ANALYSIS = "analisis"
OUTPUT_SHEET_FILTERABLE_SUMMARY = "resumen_filtrable"

MODEL_NAME = "sentence-transformers/paraphrase-multilingual-mpnet-base-v2"

#algo más liviano:
# MODEL_NAME = "intfloat/multilingual-e5-small"

# Dimensiones categóricas que se analizarán en la hoja "analisis".
# Si en algún Excel falta una columna, el script simplemente la omite.
ANALYSIS_DIMENSIONS = [
    "country",
    "sponsor",
    "campaign",
    "name_analist",
]

# Umbrales sugeridos para análisis del score.
HIGH_SIMILARITY_THRESHOLD = 0.80
MEDIUM_SIMILARITY_THRESHOLD = 0.65
LOW_SIMILARITY_THRESHOLD = 0.50
PERFECT_SIMILARITY_THRESHOLD = 1.00


# ============================================================
# CONSULTA MYSQL
# ============================================================

# Las fechas se envían como parámetros; no se concatenan dentro del SQL.
REPORT_QUERY = """
SELECT
    cfr.id AS _call_feedback_retraining_id,
    mc.country,
    mc.sponsor,
    mc.campaign,
    aad.name,
    ag.name AS name_agent,
    us.name AS name_analist,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(ca.summary_rejection, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS summary_rejection,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(tcf.text_feedback, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS text_feedback,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(cfr.text_for_retraining, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS text_for_retraining,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(vm.mac_phrase, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS mac_phrase,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(vm.price_phrase, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS price_phrase,
    REPLACE(
        REPLACE(
            REPLACE(COALESCE(vm.mac_reinforcement, ''), CHAR(13), ' '),
            CHAR(10), ' '
        ),
        CHAR(9), ' '
    ) AS mac_reinforcement,
    cfr.created_at AS created_at
FROM call_feedback_retrainings AS cfr
LEFT JOIN call_feedback AS cf
    ON cf.id = cfr.call_feedback_id
LEFT JOIN agent_audio_data AS aad
    ON aad.id = cf.agent_audio_data_id
LEFT JOIN marketing_campaigns AS mc
    ON mc.campaign_id = aad.campaign_id
LEFT JOIN users AS us
    ON us.id = cf.user_id
LEFT JOIN agents AS ag
    ON ag.id = aad.agent_id
LEFT JOIN text_call_feedback AS tcf
    ON tcf.id = cfr.text_call_feedback_id
LEFT JOIN call_affecteds AS ca
    ON ca.agent_audio_data_id = aad.id
LEFT JOIN vap_matrix AS vm
    ON vm.sponsor_id = mc.sponsor_id
WHERE cfr.created_at >= %s
  AND cfr.created_at < %s
ORDER BY cfr.created_at DESC;
"""


# ============================================================
# COLUMNAS ESPERADAS
# ============================================================

COL_TEXT_RETRAINING = "text_for_retraining"
COL_FEEDBACK = "text_feedback"
COL_MAC_PHRASE = "mac_phrase"
COL_PRICE_PHRASE = "price_phrase"
COL_SIMILARITY = "semantic_similarity"
COL_STATUS = "similarity_status"
COL_TARGET_COLUMN = "compared_against_column"


# ============================================================
# PUNTO DE CONTROL Y BLOQUEO DE EJECUCIÓN
# ============================================================

@contextmanager
def acquire_process_lock(lock_path: Path):
    """Evita ejecuciones simultáneas tanto en Windows como en Linux."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    process_lock = FileLock(str(lock_path), timeout=0)

    try:
        with process_lock:
            yield
    except Timeout as error:
        raise RuntimeError(
            "Ya existe otra ejecución de Feedback VAP Automatizado "
            "en esta máquina."
        ) from error


def read_last_successful_sync(checkpoint_path: Path) -> datetime:
    """Lee la fecha manual inicial o el último timestamp exitoso."""
    if not checkpoint_path.is_file():
        raise FileNotFoundError(
            "No existe el archivo de punto de control: "
            f"{checkpoint_path}. Créalo con una fecha como "
            "2026-07-13 o 2026-07-13 00:00:00."
        )

    raw_value = checkpoint_path.read_text(
        encoding="utf-8-sig"
    ).strip()

    if not raw_value:
        raise ValueError(
            f"El archivo de punto de control está vacío: {checkpoint_path}"
        )

    accepted_formats = [
        CHECKPOINT_DATETIME_FORMAT,
        "%Y-%m-%d",
    ]
    for date_format in accepted_formats:
        try:
            return datetime.strptime(raw_value, date_format)
        except ValueError:
            continue

    raise ValueError(
        "La fecha del punto de control debe usar AAAA-MM-DD o "
        f"{CHECKPOINT_DATETIME_FORMAT}. Valor recibido: {raw_value!r}"
    )


def get_current_database_time(
    connection: mysql.connector.MySQLConnection,
) -> datetime:
    """Obtiene el límite final desde el reloj de la propia sesión MySQL."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT NOW();")
        row = cursor.fetchone()

    if not row or row[0] is None:
        raise RuntimeError("MySQL no devolvió un valor válido para NOW().")

    database_now = row[0]
    if isinstance(database_now, str):
        try:
            database_now = datetime.strptime(
                database_now,
                CHECKPOINT_DATETIME_FORMAT,
            )
        except ValueError as error:
            raise ValueError(
                f"MySQL devolvió una fecha inesperada: {database_now!r}"
            ) from error

    if not isinstance(database_now, datetime):
        raise TypeError(
            "El valor devuelto por SELECT NOW() no es datetime: "
            f"{type(database_now).__name__}"
        )

    return database_now.replace(microsecond=0)


def validate_sync_window(start_datetime: datetime, end_datetime: datetime):
    """Impide ventanas vacías o puntos de control ubicados en el futuro."""
    if start_datetime >= end_datetime:
        raise ValueError(
            "El punto de control debe ser anterior a la hora actual de la "
            f"base. Inicio={start_datetime}, fin={end_datetime}."
        )


def format_query_datetime(value: datetime) -> str:
    """Convierte un datetime al formato enviado como parámetro a MySQL."""
    return value.strftime(CHECKPOINT_DATETIME_FORMAT)


def write_last_successful_sync(
    checkpoint_path: Path,
    successful_end: datetime,
) -> None:
    """Actualiza el punto de control de forma atómica."""
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = checkpoint_path.with_name(
        f"{checkpoint_path.name}.tmp"
    )

    with temporary_path.open("w", encoding="utf-8") as checkpoint_file:
        checkpoint_file.write(
            format_query_datetime(successful_end) + "\n"
        )
        checkpoint_file.flush()
        os.fsync(checkpoint_file.fileno())

    os.replace(temporary_path, checkpoint_path)


# ============================================================
# CONEXIÓN Y EXTRACCIÓN DESDE MYSQL
# ============================================================

def load_database_config(env_path: Path) -> dict[str, str | int]:
    """Carga y valida únicamente las credenciales de la base VAP."""
    if not env_path.is_file():
        raise FileNotFoundError(
            f"No se encontró el archivo de variables de entorno: {env_path}"
        )

    load_dotenv(dotenv_path=env_path, override=False)

    variable_names = [
        "HOST_DB_VAP",
        "PORT_DB_VAP",
        "DB_NAME_VAP",
        "USER_DB_VAP",
        "PASSWORD_DB_VAP",
    ]
    values = {name: os.getenv(name) for name in variable_names}
    missing = [name for name, value in values.items() if not value]

    if missing:
        raise RuntimeError(
            "Faltan variables obligatorias en el .env: "
            + ", ".join(missing)
        )

    try:
        port = int(values["PORT_DB_VAP"])
    except (TypeError, ValueError) as error:
        raise ValueError("PORT_DB_VAP debe ser un número entero.") from error

    if not 1 <= port <= 65535:
        raise ValueError("PORT_DB_VAP debe estar entre 1 y 65535.")

    return {
        "host": values["HOST_DB_VAP"],
        "port": port,
        "database": values["DB_NAME_VAP"],
        "user": values["USER_DB_VAP"],
        "password": values["PASSWORD_DB_VAP"],
    }


def connect_to_database(
    database_config: dict[str, str | int],
) -> mysql.connector.MySQLConnection:
    """Conecta a MySQL con reintentos y espera exponencial."""
    for attempt in range(1, DB_CONNECT_MAX_RETRIES + 1):
        try:
            connection = mysql.connector.connect(
                **database_config,
                autocommit=True,
                connection_timeout=DB_CONNECT_TIMEOUT_SECONDS,
                charset="utf8mb4",
                use_unicode=True,
            )
            print(f"Conexión a MySQL establecida en el intento {attempt}.")
            return connection
        except MySQLError as error:
            if attempt == DB_CONNECT_MAX_RETRIES:
                raise ConnectionError(
                    "No fue posible establecer la conexión con MySQL después "
                    f"de {DB_CONNECT_MAX_RETRIES} intentos."
                ) from error

            wait_seconds = min(
                DB_CONNECT_BASE_DELAY_SECONDS * 2 ** (attempt - 1),
                DB_CONNECT_MAX_DELAY_SECONDS,
            )
            wait_seconds *= 1 + 0.3 * random.random()
            print(
                "No fue posible conectar a MySQL. "
                f"Nuevo intento en {wait_seconds:.1f} segundos..."
            )
            time.sleep(wait_seconds)

    raise RuntimeError("No fue posible iniciar la conexión con MySQL.")


def fetch_report_dataframe(
    connection: mysql.connector.MySQLConnection,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """Ejecuta la consulta parametrizada y devuelve el resultado en memoria."""
    with connection.cursor(dictionary=True) as cursor:
        cursor.execute(REPORT_QUERY, (start_date, end_date))
        rows = cursor.fetchall()
        column_names = list(cursor.column_names)

    dataframe = pd.DataFrame(rows, columns=column_names)

    # El formateo se hace en Python para evitar mezclar los marcadores %s de
    # mysql.connector con los especificadores de DATE_FORMAT de MySQL.
    if not dataframe.empty and "created_at" in dataframe.columns:
        dataframe["created_at"] = pd.to_datetime(
            dataframe["created_at"],
            errors="coerce",
        ).dt.strftime("%Y-%m-%d %H:%M:%S")

    return dataframe


def update_semantic_similarity_in_database(
    connection: mysql.connector.MySQLConnection,
    dataframe: pd.DataFrame,
) -> int:
    """Guarda semantic_similarity en la fila original de call_feedback_retrainings."""

    required_columns = [
        RETRAINING_ID_COLUMN,
        COL_SIMILARITY,
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in dataframe.columns
    ]

    if missing_columns:
        raise ValueError(
            "Faltan columnas para actualizar semantic_similarity en MySQL: "
            + ", ".join(missing_columns)
        )

    updates = []

    for _, row in dataframe.iterrows():
        retraining_id = row[RETRAINING_ID_COLUMN]

        if pd.isna(retraining_id):
            raise ValueError(
                "Se encontró una fila sin id de call_feedback_retrainings."
            )

        similarity = row[COL_SIMILARITY]

        similarity_value = (
            None
            if pd.isna(similarity)
            else round(float(similarity), 4)
        )

        updates.append(
            (
                similarity_value,
                int(retraining_id),
            )
        )

    if not updates:
        return 0

    update_query = """
    UPDATE call_feedback_retrainings
    SET semantic_similarity = %s
    WHERE id = %s;
    """

    with connection.cursor() as cursor:
        cursor.executemany(
            update_query,
            updates,
        )

    return len(updates)


def save_dataframe_to_excel(
    dataframe: pd.DataFrame,
    output_path: Path,
    sheet_name: str,
) -> None:
    """Guarda un DataFrame como XLSX conservando caracteres Unicode."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_excel(output_path, sheet_name=sheet_name, index=False)


# ============================================================
# SINCRONIZACIÓN CON GOOGLE SHEETS
# ============================================================

def load_google_sheets_config(env_path: Path) -> dict[str, str | Path]:
    """Carga la URL/ID del documento y la ruta de la cuenta de servicio."""
    load_dotenv(dotenv_path=env_path, override=False)

    spreadsheet_reference = (
        os.getenv("GOOGLE_SPREADSHEET_URL")
        or os.getenv("GOOGLE_SPREADSHEET_ID")
        or ""
    ).strip()
    if not spreadsheet_reference:
        raise RuntimeError(
            "Falta GOOGLE_SPREADSHEET_URL en el .env. También se acepta "
            "GOOGLE_SPREADSHEET_ID por compatibilidad."
        )

    credentials_value = os.getenv("GOOGLE_SERVICE_ACCOUNT_PATH", "").strip()
    credentials_path = (
        Path(credentials_value)
        if credentials_value
        else DEFAULT_GOOGLE_SERVICE_ACCOUNT_PATH
    )
    if not credentials_path.is_absolute():
        credentials_path = PROJECT_DIR / credentials_path
    credentials_path = credentials_path.resolve()

    if not credentials_path.is_file():
        raise FileNotFoundError(
            "No se encontró la llave JSON de Google en: "
            f"{credentials_path}. Define GOOGLE_SERVICE_ACCOUNT_PATH en "
            "el .env o guarda el archivo en credentials/"
            "google_service_account.json."
        )

    return {
        "spreadsheet_reference": spreadsheet_reference,
        "credentials_path": credentials_path,
    }


def run_google_operation_with_retry(operation_name, operation):
    """Reintenta errores transitorios 429 y 5xx de las APIs de Google."""
    for attempt in range(1, GOOGLE_API_MAX_RETRIES + 1):
        try:
            return operation()
        except APIError as error:
            status_code = getattr(error.response, "status_code", None)
            retryable = status_code == 429 or (
                status_code is not None and 500 <= status_code < 600
            )
            if not retryable or attempt == GOOGLE_API_MAX_RETRIES:
                raise

            wait_seconds = min(
                GOOGLE_API_BASE_DELAY_SECONDS * 2 ** (attempt - 1),
                GOOGLE_API_MAX_DELAY_SECONDS,
            )
            wait_seconds *= 1 + 0.3 * random.random()
            print(
                f"Google Sheets: {operation_name} falló temporalmente. "
                f"Nuevo intento en {wait_seconds:.1f} segundos..."
            )
            time.sleep(wait_seconds)

    raise RuntimeError(
        f"No fue posible completar la operación de Google: {operation_name}"
    )


def open_google_spreadsheet(config: dict[str, str | Path]):
    """Autentica la cuenta de servicio y abre el documento configurado."""
    client = gspread.service_account(
        filename=str(config["credentials_path"]),
    )
    reference = str(config["spreadsheet_reference"])

    try:
        if reference.lower().startswith(("http://", "https://")):
            return run_google_operation_with_retry(
                "abrir el documento por URL",
                lambda: client.open_by_url(reference),
            )
        return run_google_operation_with_retry(
            "abrir el documento por ID",
            lambda: client.open_by_key(reference),
        )
    except SpreadsheetNotFound as error:
        raise PermissionError(
            "No fue posible abrir el Google Sheet. Verifica la URL/ID y "
            "compártelo como editor con el client_email de la llave JSON."
        ) from error


def get_or_create_google_worksheet(
    spreadsheet,
    title: str,
    rows: int,
    cols: int,
):
    """Obtiene una pestaña o la crea con el nombre requerido."""
    try:
        worksheet = run_google_operation_with_retry(
            f"abrir la pestaña {title}",
            lambda: spreadsheet.worksheet(title),
        )
        return worksheet, False
    except WorksheetNotFound:
        worksheet = run_google_operation_with_retry(
            f"crear la pestaña {title}",
            lambda: spreadsheet.add_worksheet(
                title=title,
                rows=rows,
                cols=cols,
            ),
        )
        return worksheet, True


def normalize_google_key(value) -> str:
    """Normaliza una clave de deduplicación sin alterar mayúsculas."""
    if value is None:
        return ""
    return str(value).strip()


def convert_value_for_google_sheets(value):
    """Convierte tipos de pandas/numpy a valores aceptados por la API."""
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, datetime):
        return value.strftime(CHECKPOINT_DATETIME_FORMAT)
    if hasattr(value, "item"):
        value = value.item()
    return value


def ensure_google_header(worksheet, headers, header_row: int) -> bool:
    """Crea el encabezado o valida que el esquema existente sea idéntico."""
    existing_header = run_google_operation_with_retry(
        f"leer encabezado de {worksheet.title}",
        lambda: worksheet.row_values(header_row),
    )
    normalized_existing = [str(value).strip() for value in existing_header]
    while normalized_existing and not normalized_existing[-1]:
        normalized_existing.pop()

    if not normalized_existing:
        last_column = get_column_letter(len(headers))
        run_google_operation_with_retry(
            f"crear encabezado de {worksheet.title}",
            lambda: worksheet.update(
                range_name=f"A{header_row}:{last_column}{header_row}",
                values=[list(headers)],
                value_input_option="RAW",
            ),
        )
        return True

    if normalized_existing != list(headers):
        raise RuntimeError(
            f"El encabezado de la pestaña {worksheet.title!r} no coincide "
            "con el esquema esperado. No se escribió información para "
            "evitar desplazar columnas."
        )
    return False


def append_dataframe_idempotently(
    worksheet,
    dataframe: pd.DataFrame,
    header_row: int,
    key_column: str,
) -> dict[str, int | bool]:
    """Agrega solo claves nuevas y devuelve estadísticas de la operación."""
    headers = list(dataframe.columns)
    if key_column not in headers:
        raise ValueError(
            f"La columna de deduplicación {key_column!r} no existe en "
            f"{worksheet.title!r}."
        )

    initialized = ensure_google_header(
        worksheet=worksheet,
        headers=headers,
        header_row=header_row,
    )
    key_column_index = headers.index(key_column) + 1
    existing_column = run_google_operation_with_retry(
        f"leer claves existentes de {worksheet.title}",
        lambda: worksheet.col_values(key_column_index),
    )
    existing_keys = {
        normalize_google_key(value)
        for value in existing_column[header_row:]
        if normalize_google_key(value)
    }

    rows_to_append = []
    seen_keys = set(existing_keys)
    duplicates_omitted = 0

    for row in dataframe.loc[:, headers].itertuples(index=False, name=None):
        key = normalize_google_key(row[key_column_index - 1])
        if not key:
            raise ValueError(
                f"Se encontró una fila sin {key_column!r} en "
                f"{worksheet.title!r}."
            )
        if key in seen_keys:
            duplicates_omitted += 1
            continue

        seen_keys.add(key)
        rows_to_append.append(
            [convert_value_for_google_sheets(value) for value in row]
        )

    for batch_start in range(0, len(rows_to_append), GOOGLE_APPEND_BATCH_SIZE):
        batch = rows_to_append[
            batch_start:batch_start + GOOGLE_APPEND_BATCH_SIZE
        ]
        run_google_operation_with_retry(
            f"agregar filas a {worksheet.title}",
            lambda batch=batch: worksheet.append_rows(
                batch,
                value_input_option="RAW",
                insert_data_option="INSERT_ROWS",
            ),
        )

    return {
        "initialized": initialized,
        "existing_rows": len(existing_keys),
        "appended_rows": len(rows_to_append),
        "duplicates_omitted": duplicates_omitted,
        "total_rows": len(existing_keys) + len(rows_to_append),
    }


def google_color(hex_color: str) -> dict[str, float]:
    """Convierte un color hexadecimal al formato RGB de Google Sheets."""
    value = hex_color.lstrip("#")
    return {
        "red": int(value[0:2], 16) / 255,
        "green": int(value[2:4], 16) / 255,
        "blue": int(value[4:6], 16) / 255,
    }


def ensure_google_sheet_size(worksheet, minimum_rows: int, minimum_cols: int):
    """Amplía una pestaña sin reducir ni eliminar contenido existente."""
    target_rows = max(worksheet.row_count, minimum_rows)
    target_cols = max(worksheet.col_count, minimum_cols)
    if target_rows == worksheet.row_count and target_cols == worksheet.col_count:
        return
    run_google_operation_with_retry(
        f"ampliar la pestaña {worksheet.title}",
        lambda: worksheet.resize(rows=target_rows, cols=target_cols),
    )


def format_results_google_worksheet(
    worksheet,
    headers,
    statistics: dict[str, int | bool],
):
    """Aplica encabezado, congelado y filtro a Resultados."""
    minimum_rows = max(
        GOOGLE_RESERVED_DATA_ROWS + 1,
        int(statistics["total_rows"]) + 101,
    )
    ensure_google_sheet_size(worksheet, minimum_rows, len(headers))
    last_column = get_column_letter(len(headers))

    run_google_operation_with_retry(
        "formatear encabezado de Resultados",
        lambda: worksheet.format(
            f"A1:{last_column}1",
            {
                "backgroundColor": google_color("1F4E78"),
                "textFormat": {
                    "foregroundColor": google_color("FFFFFF"),
                    "bold": True,
                },
                "horizontalAlignment": "CENTER",
                "verticalAlignment": "MIDDLE",
                "wrapStrategy": "WRAP",
            },
        ),
    )
    run_google_operation_with_retry(
        "congelar encabezado de Resultados",
        lambda: worksheet.freeze(rows=1),
    )

    if statistics["initialized"] or (
        int(statistics["total_rows"]) > GOOGLE_RESERVED_DATA_ROWS
    ):
        filter_end = max(
            GOOGLE_RESERVED_DATA_ROWS + 1,
            int(statistics["total_rows"]) + 1,
        )
        run_google_operation_with_retry(
            "configurar filtro de Resultados",
            lambda: worksheet.set_basic_filter(
                f"A1:{last_column}{filter_end}"
            ),
        )


def build_filterable_detail_dataframe(df_result: pd.DataFrame) -> pd.DataFrame:
    """Construye el mismo detalle usado por resumen_filtrable en Excel."""
    filter_dimensions = [
        column
        for column in ANALYSIS_DIMENSIONS
        if column in df_result.columns
    ]
    detail_columns = filter_dimensions + [
        column
        for column in [
            "name",
            "name_agent",
            COL_TARGET_COLUMN,
            COL_SIMILARITY,
            COL_STATUS,
        ]
        if column in df_result.columns
        and column not in filter_dimensions
    ]
    detail_df = df_result[detail_columns].copy()

    for dimension in filter_dimensions:
        detail_df[dimension] = (
            detail_df[dimension].fillna("Sin dato").astype(str)
        )

    numeric_scores = pd.to_numeric(
        df_result[COL_SIMILARITY],
        errors="coerce",
    )
    detail_df["es_registro"] = 1
    detail_df["es_evaluado"] = numeric_scores.notna().astype(int)
    detail_df["es_alta"] = (
        numeric_scores.ge(HIGH_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)
    detail_df["es_baja"] = (
        numeric_scores.lt(LOW_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)
    detail_df["es_similitud_100"] = (
        numeric_scores.ge(PERFECT_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)
    return detail_df


def get_google_formula_separator(worksheet) -> tuple[str, str]:
    """Obtiene el separador de fórmulas según el locale del Google Sheets."""
    override = GOOGLE_FORMULA_SEPARATOR_OVERRIDE
    if override is not None:
        if override not in {",", ";"}:
            raise ValueError(
                "GOOGLE_FORMULA_SEPARATOR_OVERRIDE debe ser None, ',' o ';'."
            )
        return override, "anulación manual"

    spreadsheet = getattr(worksheet, "spreadsheet", None)
    locale_value = str(
        getattr(spreadsheet, "locale", "") or ""
    ).strip()
    normalized_locale = locale_value.replace("-", "_").lower()
    language = normalized_locale.split("_", 1)[0]
    separator = (
        ";"
        if language in GOOGLE_SEMICOLON_FORMULA_LANGUAGES
        else ","
    )
    return separator, locale_value or "no informado"


def build_filter_google_metrics(
    detail_start_row: int,
    last_data_row: int,
    formula_separator: str,
) -> list[list[str]]:
    """Construye las métricas usando el separador válido para la hoja."""
    if formula_separator not in {",", ";"}:
        raise ValueError("El separador de fórmulas debe ser ',' o ';'.")

    sep = formula_separator
    similarity_range = f"$H${detail_start_row}:$H${last_data_row}"
    helper_ranges = {
        "record": f"$J${detail_start_row}:$J${last_data_row}",
        "evaluated": f"$K${detail_start_row}:$K${last_data_row}",
        "high": f"$L${detail_start_row}:$L${last_data_row}",
        "low": f"$M${detail_start_row}:$M${last_data_row}",
        "perfect": f"$N${detail_start_row}:$N${last_data_row}",
    }
    visible_median_formula = (
        f'=IFERROR(MEDIAN(FILTER({similarity_range}{sep}'
        f'SUBTOTAL(103{sep}OFFSET($H${detail_start_row}{sep}'
        f'ROW({similarity_range})-ROW($H${detail_start_row}){sep}0))))'
        f'{sep}"")'
    )

    return [
        ["Total registros", f'=SUBTOTAL(109{sep}{helper_ranges["record"]})'],
        [
            "Registros evaluados",
            f'=SUBTOTAL(109{sep}{helper_ranges["evaluated"]})',
        ],
        ["Registros no evaluados", "=B6-B7"],
        ["% evaluado", f"=IFERROR(B7/B6{sep}0)"],
        [
            "Similitud promedio",
            f'=IFERROR(SUBTOTAL(101{sep}{similarity_range}){sep}"")',
        ],
        ["Similitud mediana", visible_median_formula],
        [
            "Similitud mínima",
            f'=IFERROR(SUBTOTAL(105{sep}{similarity_range}){sep}"")',
        ],
        [
            "Similitud máxima",
            f'=IFERROR(SUBTOTAL(104{sep}{similarity_range}){sep}"")',
        ],
        [
            "Desviación estándar",
            f'=IFERROR(SUBTOTAL(107{sep}{similarity_range}){sep}"")',
        ],
        [
            f"Casos alta similitud >= "
            f"{int(HIGH_SIMILARITY_THRESHOLD * 100)}%",
            f'=SUBTOTAL(109{sep}{helper_ranges["high"]})',
        ],
        [
            f"% alta similitud >= "
            f"{int(HIGH_SIMILARITY_THRESHOLD * 100)}%",
            f"=IFERROR(B15/B7{sep}0)",
        ],
        [
            f"Casos baja similitud < "
            f"{int(LOW_SIMILARITY_THRESHOLD * 100)}%",
            f'=SUBTOTAL(109{sep}{helper_ranges["low"]})',
        ],
        [
            f"% baja similitud < "
            f"{int(LOW_SIMILARITY_THRESHOLD * 100)}%",
            f"=IFERROR(B17/B7{sep}0)",
        ],
        [
            "Casos similitud = 100%",
            f'=SUBTOTAL(109{sep}{helper_ranges["perfect"]})',
        ],
        ["% similitud = 100%", f"=IFERROR(B19/B7{sep}0)"],
    ]


def configure_filter_google_worksheet(
    worksheet,
    headers,
    statistics: dict[str, int | bool],
):
    """Configura el resumen dinámico y los filtros de Filtro general."""
    detail_header_row = 24
    detail_start_row = 25
    total_rows = int(statistics["total_rows"])
    last_data_row = max(detail_start_row, detail_header_row + total_rows)
    filter_end = max(
        GOOGLE_RESERVED_DATA_ROWS + detail_header_row,
        last_data_row,
    )
    ensure_google_sheet_size(
        worksheet,
        minimum_rows=filter_end,
        minimum_cols=len(headers),
    )

    if statistics["initialized"]:
        static_values = [
            ("A1", "Resumen filtrable de similitud semántica"),
            (
                "A2",
                "Filtra el detalle por country, sponsor, campaign o "
                "name_analist. Las métricas usan únicamente filas visibles.",
            ),
            ("A4", "Resumen dinámico de filas visibles"),
            ("A23", "Detalle filtrable"),
        ]
        for cell, value in static_values:
            run_google_operation_with_retry(
                f"escribir diseño de {worksheet.title}",
                lambda cell=cell, value=value: worksheet.update(
                    range_name=cell,
                    values=[[value]],
                    value_input_option="RAW",
                ),
            )

        for merge_range in ["A1:H1", "A2:H2", "A4:B4"]:
            run_google_operation_with_retry(
                f"combinar celdas de {worksheet.title}",
                lambda merge_range=merge_range: worksheet.merge_cells(
                    merge_range
                ),
            )

    formula_separator, spreadsheet_locale = get_google_formula_separator(
        worksheet
    )
    print(
        "Google Sheets: configuración regional "
        f"'{spreadsheet_locale}', separador de fórmulas "
        f"'{formula_separator}'."
    )
    metrics = build_filter_google_metrics(
        detail_start_row=detail_start_row,
        last_data_row=last_data_row,
        formula_separator=formula_separator,
    )
    run_google_operation_with_retry(
        "actualizar resumen dinámico de Filtro general",
        lambda: worksheet.update(
            range_name="A5:B20",
            values=[["Métrica", "Valor"], *metrics],
            value_input_option="USER_ENTERED",
        ),
    )

    dark_blue = google_color("1F4E78")
    white = google_color("FFFFFF")
    light_blue = google_color("D9EAF7")
    yellow = google_color("FFF2CC")
    formatting_operations = [
        (
            "A1:H1",
            {
                "backgroundColor": dark_blue,
                "textFormat": {"foregroundColor": white, "bold": True},
                "verticalAlignment": "MIDDLE",
            },
        ),
        (
            "A2:H2",
            {
                "backgroundColor": yellow,
                "textFormat": {"italic": True},
                "wrapStrategy": "WRAP",
            },
        ),
        (
            "A4:B4",
            {
                "backgroundColor": dark_blue,
                "textFormat": {"foregroundColor": white, "bold": True},
            },
        ),
        (
            "A5:B5",
            {
                "backgroundColor": light_blue,
                "textFormat": {"bold": True},
                "horizontalAlignment": "CENTER",
            },
        ),
        (
            "A23:I23",
            {
                "backgroundColor": dark_blue,
                "textFormat": {"foregroundColor": white, "bold": True},
            },
        ),
        (
            f"A24:{get_column_letter(len(headers))}24",
            {
                "backgroundColor": dark_blue,
                "textFormat": {"foregroundColor": white, "bold": True},
                "horizontalAlignment": "CENTER",
                "verticalAlignment": "MIDDLE",
                "wrapStrategy": "WRAP",
            },
        ),
        (
            "B9:B14",
            {"numberFormat": {"type": "PERCENT", "pattern": "0.00%"}},
        ),
        (
            "B16:B16",
            {"numberFormat": {"type": "PERCENT", "pattern": "0.00%"}},
        ),
        (
            "B18:B18",
            {"numberFormat": {"type": "PERCENT", "pattern": "0.00%"}},
        ),
        (
            "B20:B20",
            {"numberFormat": {"type": "PERCENT", "pattern": "0.00%"}},
        ),
        (
            f"H{detail_start_row}:H{last_data_row}",
            {"numberFormat": {"type": "PERCENT", "pattern": "0.00%"}},
        ),
    ]
    for range_name, format_config in formatting_operations:
        run_google_operation_with_retry(
            f"formatear {range_name} en Filtro general",
            lambda range_name=range_name, format_config=format_config: (
                worksheet.format(range_name, format_config)
            ),
        )

    if statistics["initialized"] or (
        last_data_row
        > GOOGLE_RESERVED_DATA_ROWS + detail_header_row
    ):
        run_google_operation_with_retry(
            "configurar filtro de Filtro general",
            lambda: worksheet.set_basic_filter(
                f"A{detail_header_row}:I{filter_end}"
            ),
        )
    if statistics["initialized"]:
        run_google_operation_with_retry(
            "ocultar columnas auxiliares de Filtro general",
            lambda: worksheet.hide_columns(9, 14),
        )


def upsert_google_metadata(worksheet, metadata: dict) -> bool:
    """Inserta o actualiza una ejecución según execution_id."""
    initialized = ensure_google_header(
        worksheet=worksheet,
        headers=GOOGLE_METADATA_COLUMNS,
        header_row=1,
    )
    execution_id = normalize_google_key(metadata.get("execution_id"))
    if not execution_id:
        raise ValueError("La meta data requiere un execution_id.")

    id_values = run_google_operation_with_retry(
        "leer execution_id de meta data",
        lambda: worksheet.col_values(1),
    )
    target_row = None
    for row_number, existing_id in enumerate(id_values[1:], start=2):
        if normalize_google_key(existing_id) == execution_id:
            target_row = row_number
            break

    row_values = [
        convert_value_for_google_sheets(metadata.get(column, ""))
        for column in GOOGLE_METADATA_COLUMNS
    ]
    last_column = get_column_letter(len(GOOGLE_METADATA_COLUMNS))

    if target_row is None:
        run_google_operation_with_retry(
            "agregar registro a meta data",
            lambda: worksheet.append_row(
                row_values,
                value_input_option="RAW",
                insert_data_option="INSERT_ROWS",
            ),
        )
    else:
        run_google_operation_with_retry(
            "actualizar registro de meta data",
            lambda: worksheet.update(
                range_name=f"A{target_row}:{last_column}{target_row}",
                values=[row_values],
                value_input_option="RAW",
            ),
        )

    ensure_google_sheet_size(worksheet, 1000, len(GOOGLE_METADATA_COLUMNS))
    run_google_operation_with_retry(
        "formatear encabezado de meta data",
        lambda: worksheet.format(
            f"A1:{last_column}1",
            {
                "backgroundColor": google_color("1F4E78"),
                "textFormat": {
                    "foregroundColor": google_color("FFFFFF"),
                    "bold": True,
                },
                "horizontalAlignment": "CENTER",
                "wrapStrategy": "WRAP",
            },
        ),
    )
    if initialized:
        run_google_operation_with_retry(
            "congelar encabezado de meta data",
            lambda: worksheet.freeze(rows=1),
        )
        run_google_operation_with_retry(
            "configurar filtro de meta data",
            lambda: worksheet.set_basic_filter(
                f"A1:{last_column}{worksheet.row_count}"
            ),
        )
    return target_row is None


def create_execution_id(query_start: str, query_end: str) -> str:
    """Genera un identificador determinista para que un reintento sea idempotente."""
    source = f"feedback-vap|{query_start}|{query_end}"
    return hashlib.sha256(source.encode("utf-8")).hexdigest()[:20]


def synchronize_google_sheets(
    df_filtered: pd.DataFrame,
    df_result: pd.DataFrame,
    metadata: dict,
    env_path: Path,
):
    """Sincroniza las tres pestañas y devuelve objetos/estadísticas."""
    config = load_google_sheets_config(env_path)
    spreadsheet = open_google_spreadsheet(config)

    results_worksheet, _ = get_or_create_google_worksheet(
        spreadsheet,
        GOOGLE_RESULTS_WORKSHEET,
        rows=GOOGLE_RESERVED_DATA_ROWS + 1,
        cols=max(len(df_filtered.columns), 13),
    )
    results_statistics = append_dataframe_idempotently(
        worksheet=results_worksheet,
        dataframe=df_filtered,
        header_row=1,
        key_column=UNIQUE_COLUMN,
    )
    format_results_google_worksheet(
        worksheet=results_worksheet,
        headers=list(df_filtered.columns),
        statistics=results_statistics,
    )

    detail_df = build_filterable_detail_dataframe(df_result)
    filter_worksheet, _ = get_or_create_google_worksheet(
        spreadsheet,
        GOOGLE_FILTER_WORKSHEET,
        rows=GOOGLE_RESERVED_DATA_ROWS + 24,
        cols=max(len(detail_df.columns), 14),
    )
    filter_statistics = append_dataframe_idempotently(
        worksheet=filter_worksheet,
        dataframe=detail_df,
        header_row=24,
        key_column=UNIQUE_COLUMN,
    )
    configure_filter_google_worksheet(
        worksheet=filter_worksheet,
        headers=list(detail_df.columns),
        statistics=filter_statistics,
    )

    metadata.update(
        {
            "new_rows_resultados": results_statistics["appended_rows"],
            "duplicates_omitted_resultados": (
                results_statistics["duplicates_omitted"]
            ),
            "new_rows_filtro_general": filter_statistics["appended_rows"],
            "duplicates_omitted_filtro_general": (
                filter_statistics["duplicates_omitted"]
            ),
        }
    )
    metadata_worksheet, _ = get_or_create_google_worksheet(
        spreadsheet,
        GOOGLE_METADATA_WORKSHEET,
        rows=1000,
        cols=len(GOOGLE_METADATA_COLUMNS),
    )
    upsert_google_metadata(metadata_worksheet, metadata)

    return {
        "spreadsheet": spreadsheet,
        "metadata_worksheet": metadata_worksheet,
        "results": results_statistics,
        "filter": filter_statistics,
    }


# ============================================================
# PRIMERA ETAPA: CONSERVAR REGISTROS ÚNICOS
# ============================================================

def is_empty(series: pd.Series) -> pd.Series:
    """Detecta nulos, cadenas vacías y cadenas con solo espacios."""
    text = series.astype("string").str.strip().fillna("")
    return series.isna() | text.eq("")


def keep_best_unique_rows(
    dataframe: pd.DataFrame,
    unique_column: str = UNIQUE_COLUMN,
    ignored_columns: list[str] | None = IGNORED_COLUMNS,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """
    Conserva la fila más completa para cada valor único.

    Reglas:
    1. Descarta los registros cuyo valor de la columna única esté vacío.
    2. Las columnas ignoradas, como name_agent, no afectan la selección.
    3. Prioriza una fila que tenga todos los campos evaluados diligenciados.
    4. Si ninguna está completa, conserva la de mayor cantidad de campos.
    5. En caso de empate, conserva la primera según el orden del Excel.
    """
    if unique_column not in dataframe.columns:
        raise ValueError(
            f"El Excel no contiene la columna única requerida: {unique_column}"
        )

    ignored = set(ignored_columns or [])
    columns_to_evaluate = [
        column for column in dataframe.columns if column not in ignored
    ]

    valid_unique_value = ~is_empty(dataframe[unique_column])
    candidates = dataframe.loc[valid_unique_value].copy()
    candidates["_original_order"] = range(len(candidates))

    filled_fields = pd.Series(0, index=candidates.index, dtype="int64")
    completely_filled = pd.Series(True, index=candidates.index, dtype=bool)

    for column in columns_to_evaluate:
        field_is_filled = ~is_empty(candidates[column])
        filled_fields += field_is_filled.astype("int64")
        completely_filled &= field_is_filled

    candidates["_filled_fields"] = filled_fields
    candidates["_completely_filled"] = completely_filled

    ordered_candidates = candidates.sort_values(
        by=[
            unique_column,
            "_completely_filled",
            "_filled_fields",
            "_original_order",
        ],
        ascending=[True, False, False, True],
        kind="mergesort",
    )

    result = (
        ordered_candidates
        .drop_duplicates(subset=[unique_column], keep="first")
        .sort_values("_original_order", kind="mergesort")
        .drop(
            columns=[
                "_original_order",
                "_filled_fields",
                "_completely_filled",
            ]
        )
        .reset_index(drop=True)
    )

    input_unique_values = dataframe.loc[
        valid_unique_value, unique_column
    ].nunique(dropna=True)
    unique_values_with_complete_row = candidates.loc[
        candidates["_completely_filled"], unique_column
    ].nunique(dropna=True)

    statistics = {
        "input_rows": len(dataframe),
        "input_unique_values": int(input_unique_values),
        "complete_candidate_rows": int(completely_filled.sum()),
        "unique_values_with_complete_row": int(
            unique_values_with_complete_row
        ),
        "unique_values_selected_by_best_available_row": int(
            input_unique_values - unique_values_with_complete_row
        ),
        "output_rows": len(result),
    }

    return result, statistics


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Sincroniza incrementalmente feedback desde MySQL hacia Google "
            "Sheets y, opcionalmente, genera respaldos XLSX locales."
        )
    )
    parser.add_argument(
        "--env",
        type=Path,
        default=ENV_PATH,
        help="Ruta absoluta del archivo .env.",
    )
    parser.add_argument(
        "--checkpoint",
        type=Path,
        default=LAST_SUCCESSFUL_SYNC_PATH,
        help="TXT con el último límite procesado exitosamente.",
    )
    parser.add_argument(
        "--raw-output",
        type=Path,
        default=RAW_QUERY_OUTPUT_PATH,
        help="Ruta del respaldo XLSX con el resultado bruto de la consulta.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=EXCEL_OUTPUT_PATH,
        help="Ruta del Excel final con similitudes y análisis.",
    )
    parser.add_argument(
        "--filtered-output",
        type=Path,
        default=FILTERED_OUTPUT_PATH,
        help="Ruta del respaldo XLSX con los registros únicos.",
    )
    parser.add_argument(
        "--skip-raw-file",
        action="store_true",
        help="No guarda el respaldo XLSX del resultado bruto.",
    )
    parser.add_argument(
        "--skip-filtered-file",
        action="store_true",
        help=(
            "No guarda el Excel intermedio; el análisis final se ejecuta "
            "directamente sobre los registros únicos en memoria."
        ),
    )
    return parser.parse_args()


# ============================================================
# FUNCIONES DE TEXTO Y SIMILITUD
# ============================================================

def normalize_text(value):
    """
    Convierte valores nulos o no texto a string limpio.
    """
    if pd.isna(value):
        return ""
    return str(value).strip()


def get_target_phrase(row):
    """
    Decide contra qué frase comparar según la categoría del feedback.
    """
    feedback = normalize_text(row[COL_FEEDBACK]).lower() 

    if "mac" in feedback:
        return normalize_text(row[COL_MAC_PHRASE]), "mac_phrase"

    elif "precio" in feedback:
        return normalize_text(row[COL_PRICE_PHRASE]), "price_phrase"

    else:
        return "", "sin_categoria_valida"


def calculate_similarity(model, text_a, text_b):
    """
    Calcula similitud coseno entre dos textos usando embeddings.
    Devuelve un valor entre -1 y 1, aunque normalmente estará entre 0 y 1.
    """
    if not text_a or not text_b:
        return None

    embedding_a = model.encode(text_a, convert_to_tensor=True, normalize_embeddings=True)
    embedding_b = model.encode(text_b, convert_to_tensor=True, normalize_embeddings=True)

    similarity = util.cos_sim(embedding_a, embedding_b).item()

    return round(similarity, 4)


# ============================================================
# FUNCIONES DE ANÁLISIS
# ============================================================

def truncate_to_2_decimals(value):
    """
    Trunca a 2 decimales sin redondear.
    Ejemplo: 0.6898 -> 0.68.
    """
    if pd.isna(value):
        return None
    return math.floor(float(value) * 100) / 100


def classify_similarity(value):
    """
    Clasifica la similitud en rangos interpretables para reporte.
    """
    if pd.isna(value):
        return "No evaluado"
    value = float(value)
    if value >= HIGH_SIMILARITY_THRESHOLD:
        return "Alta (>= 80%)"
    if value >= MEDIUM_SIMILARITY_THRESHOLD:
        return "Media (65% - 79%)"
    if value >= LOW_SIMILARITY_THRESHOLD:
        return "Baja (50% - 64%)"
    return "Crítica (< 50%)"


def build_summary_metrics(df_result):
    """
    Construye métricas generales tipo resumen ejecutivo.
    """
    valid_scores = pd.to_numeric(df_result[COL_SIMILARITY], errors="coerce")
    evaluated_mask = valid_scores.notna()

    total_records = len(df_result)
    evaluated_records = int(evaluated_mask.sum())
    not_evaluated_records = total_records - evaluated_records

    if evaluated_records == 0:
        return pd.DataFrame(
            [
                ["Total registros", total_records],
                ["Registros evaluados", 0],
                ["Registros no evaluados", not_evaluated_records],
            ],
            columns=["Métrica", "Valor"],
        )

    return pd.DataFrame(
        [
            ["Total registros", total_records],
            ["Registros evaluados", evaluated_records],
            ["Registros no evaluados", not_evaluated_records],
            ["% evaluado", evaluated_records / total_records if total_records else 0],
            ["Similitud promedio", valid_scores.mean()],
            ["Similitud mediana", valid_scores.median()],
            ["Similitud mínima", valid_scores.min()],
            ["Similitud máxima", valid_scores.max()],
            ["Desviación estándar", valid_scores.std()],
            [f"Casos alta similitud >= {int(HIGH_SIMILARITY_THRESHOLD * 100)}%", int((valid_scores >= HIGH_SIMILARITY_THRESHOLD).sum())],
            [f"% alta similitud >= {int(HIGH_SIMILARITY_THRESHOLD * 100)}%", (valid_scores >= HIGH_SIMILARITY_THRESHOLD).mean()],
            [f"Casos baja similitud < {int(LOW_SIMILARITY_THRESHOLD * 100)}%", int((valid_scores < LOW_SIMILARITY_THRESHOLD).sum())],
            [f"% baja similitud < {int(LOW_SIMILARITY_THRESHOLD * 100)}%", (valid_scores < LOW_SIMILARITY_THRESHOLD).mean()],
            ["Casos similitud = 100%", int((valid_scores >= PERFECT_SIMILARITY_THRESHOLD).sum())],
            ["% similitud = 100%", (valid_scores >= PERFECT_SIMILARITY_THRESHOLD).mean()],
        ],
        columns=["Métrica", "Valor"],
    )


def build_dimension_metrics(df_result, dimension):
    """
    Métricas agregadas por una dimensión categórica.
    """
    df_temp = df_result.copy()
    df_temp[COL_SIMILARITY] = pd.to_numeric(df_temp[COL_SIMILARITY], errors="coerce")
    df_temp[dimension] = df_temp[dimension].fillna("Sin dato").astype(str)

    grouped = (
        df_temp
        .groupby(dimension, dropna=False)
        .agg(
            llamadas=("name", "count") if "name" in df_temp.columns else (dimension, "count"),
            evaluadas=(COL_SIMILARITY, lambda x: int(x.notna().sum())),
            no_evaluadas=(COL_SIMILARITY, lambda x: int(x.isna().sum())),
            similitud_promedio=(COL_SIMILARITY, "mean"),
            similitud_mediana=(COL_SIMILARITY, "median"),
            similitud_minima=(COL_SIMILARITY, "min"),
            similitud_maxima=(COL_SIMILARITY, "max"),
            p25=(COL_SIMILARITY, lambda x: x.quantile(0.25)),
            p75=(COL_SIMILARITY, lambda x: x.quantile(0.75)),
            casos_alta=(COL_SIMILARITY, lambda x: int((x >= HIGH_SIMILARITY_THRESHOLD).sum())),
            casos_baja=(COL_SIMILARITY, lambda x: int((x < LOW_SIMILARITY_THRESHOLD).sum())),
        )
        .reset_index()
    )

    grouped["%_evaluado"] = grouped["evaluadas"] / grouped["llamadas"]
    grouped["%_alta"] = grouped["casos_alta"] / grouped["evaluadas"].replace(0, pd.NA)
    grouped["%_baja"] = grouped["casos_baja"] / grouped["evaluadas"].replace(0, pd.NA)

    grouped = grouped.sort_values(
        by=["llamadas", "similitud_promedio"],
        ascending=[False, False],
    )

    return grouped


def build_histogram_metrics(df_result):
    """
    Histograma usando bucket truncado a 2 decimales:
    0.6898 -> 0.68 -> 68%.
    """
    df_temp = df_result.copy()
    df_temp[COL_SIMILARITY] = pd.to_numeric(df_temp[COL_SIMILARITY], errors="coerce")
    df_temp = df_temp[df_temp[COL_SIMILARITY].notna()].copy()
    df_temp["similarity_bucket_2_decimals"] = df_temp[COL_SIMILARITY].apply(truncate_to_2_decimals)
    df_temp["similarity_bucket_percent"] = (df_temp["similarity_bucket_2_decimals"] * 100).astype(int)

    histogram = (
        df_temp
        .groupby(["similarity_bucket_2_decimals", "similarity_bucket_percent"])
        .size()
        .reset_index(name="cantidad")
        .sort_values("similarity_bucket_2_decimals")
    )

    histogram["%_del_total"] = histogram["cantidad"] / histogram["cantidad"].sum()

    return histogram


def build_range_metrics(df_result):
    """
    Distribución por rangos ejecutivos de similitud.
    """
    df_temp = df_result.copy()
    df_temp["rango_similitud"] = df_temp[COL_SIMILARITY].apply(classify_similarity)

    order = [
        "Alta (>= 80%)",
        "Media (65% - 79%)",
        "Baja (50% - 64%)",
        "Crítica (< 50%)",
        "No evaluado",
    ]

    ranges = (
        df_temp
        .groupby("rango_similitud")
        .size()
        .reindex(order, fill_value=0)
        .reset_index(name="cantidad")
    )

    ranges["%_del_total"] = ranges["cantidad"] / ranges["cantidad"].sum()

    return ranges


def build_target_metrics(df_result):
    """
    Métricas por tipo de comparación: mac_phrase / price_phrase.
    """
    if COL_TARGET_COLUMN not in df_result.columns:
        return pd.DataFrame()

    return build_dimension_metrics(df_result, COL_TARGET_COLUMN)


def build_analyst_findings(df_result):
    """
    Identifica:
    1) el analista asociado al peor caso individual de similitud;
    2) el analista con el peor promedio de similitud.

    Si existe un empate, devuelve una fila por cada analista empatado.
    Los analistas vacíos no participan en este ranking.
    """
    analyst_column = "name_analist"

    if analyst_column not in df_result.columns:
        return pd.DataFrame()

    df_temp = df_result.copy()
    df_temp[COL_SIMILARITY] = pd.to_numeric(
        df_temp[COL_SIMILARITY],
        errors="coerce",
    )
    df_temp[analyst_column] = (
        df_temp[analyst_column]
        .fillna("")
        .astype(str)
        .str.strip()
    )

    valid = df_temp[
        df_temp[COL_SIMILARITY].notna()
        & df_temp[analyst_column].ne("")
    ].copy()

    if valid.empty:
        return pd.DataFrame()

    analyst_stats = (
        valid
        .groupby(analyst_column, dropna=False)[COL_SIMILARITY]
        .agg(evaluadas="count", similitud_promedio="mean")
        .reset_index()
    )

    findings = []

    worst_individual_score = valid[COL_SIMILARITY].min()
    worst_individual_rows = valid[
        valid[COL_SIMILARITY].eq(worst_individual_score)
    ]

    for analyst_name in sorted(worst_individual_rows[analyst_column].unique()):
        total_evaluated = int(
            analyst_stats.loc[
                analyst_stats[analyst_column].eq(analyst_name),
                "evaluadas",
            ].iloc[0]
        )
        cases_at_minimum = int(
            worst_individual_rows[analyst_column].eq(analyst_name).sum()
        )
        findings.append(
            [
                "Peor similitud individual",
                analyst_name,
                worst_individual_score,
                total_evaluated,
                f"{cases_at_minimum} caso(s) con el mínimo global",
            ]
        )

    worst_average = analyst_stats["similitud_promedio"].min()
    worst_average_rows = analyst_stats[
        analyst_stats["similitud_promedio"].eq(worst_average)
    ]

    for _, row in worst_average_rows.sort_values(analyst_column).iterrows():
        findings.append(
            [
                "Peor promedio de similitud",
                row[analyst_column],
                row["similitud_promedio"],
                int(row["evaluadas"]),
                "Promedio calculado únicamente con casos evaluados",
            ]
        )

    return pd.DataFrame(
        findings,
        columns=[
            "Hallazgo",
            analyst_column,
            "Similitud",
            "Casos evaluados del analista",
            "Detalle",
        ],
    )


def build_perfect_similarity_cases(df_result):
    """
    Devuelve el detalle de los registros cuya similitud calculada es 100%.
    """
    valid_scores = pd.to_numeric(df_result[COL_SIMILARITY], errors="coerce")
    perfect_cases = df_result[
        valid_scores.ge(PERFECT_SIMILARITY_THRESHOLD)
    ].copy()

    if perfect_cases.empty:
        return pd.DataFrame(
            [["No se encontraron casos con similitud del 100%"]],
            columns=["Resultado"],
        )

    preferred_columns = [
        "country",
        "sponsor",
        "campaign",
        "name",
        "name_agent",
        "name_analist",
        COL_FEEDBACK,
        COL_TEXT_RETRAINING,
        COL_TARGET_COLUMN,
        "compared_against_text",
        COL_SIMILARITY,
    ]
    available_columns = [
        column
        for column in preferred_columns
        if column in perfect_cases.columns
    ]

    return perfect_cases[available_columns].sort_values(
        by=[COL_SIMILARITY, "name_analist"]
        if "name_analist" in available_columns
        else [COL_SIMILARITY],
        ascending=True,
    )


# ============================================================
# FUNCIONES DE FORMATO EXCEL
# ============================================================

def write_dataframe_to_sheet(ws, df, start_row, start_col, title=None):
    """
    Escribe un DataFrame en una hoja de openpyxl con formato básico.
    Retorna la siguiente fila disponible.
    """
    title_fill = PatternFill("solid", fgColor="1F4E78")
    title_font = Font(color="FFFFFF", bold=True, size=12)
    header_fill = PatternFill("solid", fgColor="D9EAF7")
    header_font = Font(bold=True, color="1F1F1F")
    thin_gray = Side(style="thin", color="D9D9D9")
    border = Border(left=thin_gray, right=thin_gray, top=thin_gray, bottom=thin_gray)

    row_cursor = start_row

    if title:
        ws.cell(row=row_cursor, column=start_col, value=title)
        ws.cell(row=row_cursor, column=start_col).fill = title_fill
        ws.cell(row=row_cursor, column=start_col).font = title_font
        ws.merge_cells(
            start_row=row_cursor,
            start_column=start_col,
            end_row=row_cursor,
            end_column=start_col + max(len(df.columns) - 1, 1),
        )
        row_cursor += 1

    for col_idx, col_name in enumerate(df.columns, start=start_col):
        cell = ws.cell(row=row_cursor, column=col_idx, value=col_name)
        cell.fill = header_fill
        cell.font = header_font
        cell.border = border
        cell.alignment = Alignment(horizontal="center", vertical="center")

    row_cursor += 1

    for _, row in df.iterrows():
        for col_idx, value in enumerate(row, start=start_col):
            if pd.isna(value):
                value = None
            cell = ws.cell(row=row_cursor, column=col_idx, value=value)
            cell.border = border
            cell.alignment = Alignment(vertical="top")
        row_cursor += 1

    return row_cursor + 2


def format_analysis_sheet(ws):
    """
    Ajusta formato general de la hoja de análisis.
    """
    ws.freeze_panes = "A4"
    ws.sheet_view.showGridLines = False

    for row in ws.iter_rows():
        for cell in row:
            if isinstance(cell.value, float):
                if "similitud" in str(ws.cell(row=cell.row, column=1).value).lower() or cell.value <= 1:
                    cell.number_format = "0.00%"
                else:
                    cell.number_format = "0.00"

    # La columna "Valor" del resumen contiene porcentajes y conteos mezclados.
    # Pandas puede escribir los conteos como float (por ejemplo, 1.0), por lo
    # que se fuerzan explícitamente como números las métricas que empiezan por
    # "Casos". Esto corrige, en especial, los dos conteos solicitados:
    # alta similitud y baja similitud.
    for row_idx in range(1, ws.max_row + 1):
        metric_label = str(ws.cell(row=row_idx, column=1).value or "")
        value_cell = ws.cell(row=row_idx, column=2)

        if metric_label.startswith("Casos "):
            value_cell.number_format = "#,##0"
        elif metric_label.startswith("% "):
            value_cell.number_format = "0.00%"

    for col_idx in range(1, ws.max_column + 1):
        column_letter = get_column_letter(col_idx)
        max_length = 0
        for cell in ws[column_letter]:
            if cell.value is not None:
                max_length = max(max_length, len(str(cell.value)))
        adjusted_width = min(max(max_length + 2, 12), 42)
        ws.column_dimensions[column_letter].width = adjusted_width

    for row_idx in range(1, ws.max_row + 1):
        ws.row_dimensions[row_idx].height = 20


def format_data_sheet(ws):
    """
    Formato liviano para hojas de datos.
    """
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions

    header_fill = PatternFill("solid", fgColor="1F4E78")
    header_font = Font(color="FFFFFF", bold=True)

    for cell in ws[1]:
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center")

    for col_idx in range(1, ws.max_column + 1):
        column_letter = get_column_letter(col_idx)
        max_length = 0
        for cell in ws[column_letter][:100]:
            if cell.value is not None:
                max_length = max(max_length, len(str(cell.value)))
        ws.column_dimensions[column_letter].width = min(max(max_length + 2, 10), 45)


def create_filterable_summary_sheet(writer, df_result):
    """
    Crea una hoja con:
    - resumen dinámico calculado mediante SUBTOTAL/AGGREGATE;
    - rango de detalle con el autofiltro estándar de Excel;
    - filtros disponibles para country, sponsor, campaign y name_analist.

    Se usan referencias de rango normales en lugar de una tabla estructurada.
    Esto evita conflictos entre el XML de tabla y el autofiltro en distintas
    versiones de Excel. Al filtrar el detalle, las métricas superiores se
    recalculan con las filas visibles.
    """
    workbook = writer.book

    if OUTPUT_SHEET_FILTERABLE_SUMMARY in workbook.sheetnames:
        del workbook[OUTPUT_SHEET_FILTERABLE_SUMMARY]

    ws = workbook.create_sheet(OUTPUT_SHEET_FILTERABLE_SUMMARY)
    ws.sheet_view.showGridLines = False

    title_fill = PatternFill("solid", fgColor="1F4E78")
    title_font = Font(color="FFFFFF", bold=True, size=16)
    section_fill = PatternFill("solid", fgColor="1F4E78")
    section_font = Font(color="FFFFFF", bold=True, size=12)
    header_fill = PatternFill("solid", fgColor="D9EAF7")
    header_font = Font(bold=True, color="1F1F1F")
    instruction_fill = PatternFill("solid", fgColor="FFF2CC")
    banded_fill = PatternFill("solid", fgColor="EAF3F8")
    thin_gray = Side(style="thin", color="D9D9D9")
    border = Border(
        left=thin_gray,
        right=thin_gray,
        top=thin_gray,
        bottom=thin_gray,
    )

    ws["A1"] = "Resumen filtrable de similitud semántica"
    ws["A1"].font = title_font
    ws["A1"].fill = title_fill
    ws.merge_cells("A1:H1")

    ws["A2"] = (
        "Filtra la tabla de detalle usando country, sponsor, campaign o "
        "name_analist. Las métricas se recalculan con las filas visibles."
    )
    ws["A2"].font = Font(italic=True, color="7F6000")
    ws["A2"].fill = instruction_fill
    ws.merge_cells("A2:H2")

    ws["A4"] = "Resumen dinámico de filas visibles"
    ws["A4"].fill = section_fill
    ws["A4"].font = section_font
    ws.merge_cells("A4:B4")

    ws["A5"] = "Métrica"
    ws["B5"] = "Valor"
    for cell in ws[5][:2]:
        cell.fill = header_fill
        cell.font = header_font
        cell.border = border
        cell.alignment = Alignment(horizontal="center")

    detail_title_row = 23
    filter_header_row = 24
    data_start_row = filter_header_row + 1

    filter_dimensions = [
        column
        for column in ANALYSIS_DIMENSIONS
        if column in df_result.columns
    ]
    detail_columns = filter_dimensions + [
        column
        for column in [
            "name",
            "name_agent",
            COL_TARGET_COLUMN,
            COL_SIMILARITY,
            COL_STATUS,
        ]
        if column in df_result.columns
        and column not in filter_dimensions
    ]

    detail_df = df_result[detail_columns].copy()
    for dimension in filter_dimensions:
        detail_df[dimension] = (
            detail_df[dimension]
            .fillna("Sin dato")
            .astype(str)
        )

    numeric_scores = pd.to_numeric(
        df_result[COL_SIMILARITY],
        errors="coerce",
    )
    detail_df["es_registro"] = 1
    detail_df["es_evaluado"] = numeric_scores.notna().astype(int)
    detail_df["es_alta"] = (
        numeric_scores.ge(HIGH_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)
    detail_df["es_baja"] = (
        numeric_scores.lt(LOW_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)
    detail_df["es_similitud_100"] = (
        numeric_scores.ge(PERFECT_SIMILARITY_THRESHOLD)
        & numeric_scores.notna()
    ).astype(int)

    data_end_row = max(
        data_start_row,
        filter_header_row + len(detail_df),
    )

    def data_range(column_name):
        """
        Devuelve un rango absoluto como $J$25:$J$3822.
        """
        column_idx = detail_df.columns.get_loc(column_name) + 1
        column_letter = get_column_letter(column_idx)
        return (
            f"${column_letter}${data_start_row}:"
            f"${column_letter}${data_end_row}"
        )

    record_range = data_range("es_registro")
    evaluated_range = data_range("es_evaluado")
    high_range = data_range("es_alta")
    low_range = data_range("es_baja")
    perfect_range = data_range("es_similitud_100")
    similarity_range = data_range(COL_SIMILARITY)

    metrics = [
        (
            "Total registros",
            f"=SUBTOTAL(109,{record_range})",
            "#,##0",
        ),
        (
            "Registros evaluados",
            f"=SUBTOTAL(109,{evaluated_range})",
            "#,##0",
        ),
        ("Registros no evaluados", "=B6-B7", "#,##0"),
        ("% evaluado", '=IFERROR(B7/B6,0)', "0.00%"),
        (
            "Similitud promedio",
            f'=IFERROR(SUBTOTAL(101,{similarity_range}),"")',
            "0.00%",
        ),
        (
            "Similitud mediana",
            f'=IFERROR(AGGREGATE(12,5,{similarity_range}),"")',
            "0.00%",
        ),
        (
            "Similitud mínima",
            f'=IFERROR(SUBTOTAL(105,{similarity_range}),"")',
            "0.00%",
        ),
        (
            "Similitud máxima",
            f'=IFERROR(SUBTOTAL(104,{similarity_range}),"")',
            "0.00%",
        ),
        (
            "Desviación estándar",
            f'=IFERROR(SUBTOTAL(107,{similarity_range}),"")',
            "0.00%",
        ),
        (
            f"Casos alta similitud >= {int(HIGH_SIMILARITY_THRESHOLD * 100)}%",
            f"=SUBTOTAL(109,{high_range})",
            "#,##0",
        ),
        (
            f"% alta similitud >= {int(HIGH_SIMILARITY_THRESHOLD * 100)}%",
            "=IFERROR(B15/B7,0)",
            "0.00%",
        ),
        (
            f"Casos baja similitud < {int(LOW_SIMILARITY_THRESHOLD * 100)}%",
            f"=SUBTOTAL(109,{low_range})",
            "#,##0",
        ),
        (
            f"% baja similitud < {int(LOW_SIMILARITY_THRESHOLD * 100)}%",
            "=IFERROR(B17/B7,0)",
            "0.00%",
        ),
        (
            "Casos similitud = 100%",
            f"=SUBTOTAL(109,{perfect_range})",
            "#,##0",
        ),
        (
            "% similitud = 100%",
            "=IFERROR(B19/B7,0)",
            "0.00%",
        ),
    ]

    for row_idx, (label, formula, number_format) in enumerate(
        metrics,
        start=6,
    ):
        label_cell = ws.cell(row=row_idx, column=1, value=label)
        value_cell = ws.cell(row=row_idx, column=2, value=formula)
        label_cell.border = border
        value_cell.border = border
        value_cell.number_format = number_format

    ws.cell(
        row=detail_title_row,
        column=1,
        value="Detalle filtrable",
    )
    ws.cell(row=detail_title_row, column=1).fill = section_fill
    ws.cell(row=detail_title_row, column=1).font = section_font

    for col_idx, column_name in enumerate(detail_df.columns, start=1):
        header_cell = ws.cell(
            row=filter_header_row,
            column=col_idx,
            value=column_name,
        )
        header_cell.fill = title_fill
        header_cell.font = Font(color="FFFFFF", bold=True)
        header_cell.border = border
        header_cell.alignment = Alignment(
            horizontal="center",
            vertical="center",
        )

    for row_idx, row in enumerate(
        detail_df.itertuples(index=False, name=None),
        start=data_start_row,
    ):
        for col_idx, value in enumerate(row, start=1):
            if pd.isna(value):
                value = None
            ws.cell(
                row=row_idx,
                column=col_idx,
                value=value,
            )
            if (
                row_idx % 2 == 0
                and col_idx <= len(detail_columns)
            ):
                ws.cell(
                    row=row_idx,
                    column=col_idx,
                ).fill = banded_fill

    visible_end_col = len(detail_columns)
    visible_end_letter = get_column_letter(visible_end_col)
    filter_ref = (
        f"A{filter_header_row}:"
        f"{visible_end_letter}{data_end_row}"
    )
    ws.auto_filter.ref = filter_ref

    if COL_SIMILARITY in detail_df.columns:
        similarity_col_idx = detail_df.columns.get_loc(COL_SIMILARITY) + 1
        for row_idx in range(data_start_row, data_end_row + 1):
            ws.cell(
                row=row_idx,
                column=similarity_col_idx,
            ).number_format = "0.00%"

    # Oculta las columnas auxiliares que alimentan los SUBTOTAL del resumen.
    for helper_column in [
        "es_registro",
        "es_evaluado",
        "es_alta",
        "es_baja",
        "es_similitud_100",
    ]:
        helper_col_idx = detail_df.columns.get_loc(helper_column) + 1
        ws.column_dimensions[
            get_column_letter(helper_col_idx)
        ].hidden = True

    # No se congelan las primeras 24 filas: hacerlo dejaría casi toda la
    # ventana inmóvil y dificultaría desplazarse hasta el detalle.
    ws.freeze_panes = None
    ws.sheet_view.zoomScale = 90
    ws.sheet_view.zoomScaleNormal = 90
    ws.column_dimensions["A"].width = 35
    ws.column_dimensions["B"].width = 18

    for col_idx in range(3, len(detail_df.columns) + 1):
        column_letter = get_column_letter(col_idx)
        max_length = 0
        for row_idx in range(
            filter_header_row,
            min(data_end_row, filter_header_row + 100) + 1,
        ):
            value = ws.cell(row=row_idx, column=col_idx).value
            if value is not None:
                max_length = max(max_length, len(str(value)))
        ws.column_dimensions[column_letter].width = min(
            max(max_length + 2, 12),
            35,
        )

    ws.row_dimensions[1].height = 24
    ws.row_dimensions[2].height = 30

    # Fuerza recálculo al abrir el archivo en Excel.
    try:
        workbook.calculation.fullCalcOnLoad = True
        workbook.calculation.forceFullCalc = True
        workbook.calculation.calcMode = "auto"
    except AttributeError:
        pass


def add_bar_chart(
    ws,
    title,
    data_min_col,
    data_max_col,
    data_min_row,
    data_max_row,
    category_col,
    anchor,
    x_axis_title="Cantidad",
    y_axis_title="Categoría",
):
    """
    Agrega gráfico de barras a partir de una tabla ya escrita en la hoja.
    """
    chart = BarChart()
    chart.type = "bar"
    chart.style = 10
    chart.title = title
    chart.y_axis.title = y_axis_title
    chart.x_axis.title = x_axis_title
    chart.height = 8
    chart.width = 16
    chart.legend.position = "r"

    data = Reference(
        ws,
        min_col=data_min_col,
        max_col=data_max_col,
        min_row=data_min_row,
        max_row=data_max_row,
    )
    categories = Reference(
        ws,
        min_col=category_col,
        min_row=data_min_row + 1,
        max_row=data_max_row,
    )

    chart.add_data(data, titles_from_data=True)
    chart.set_categories(categories)
    ws.add_chart(chart, anchor)


def add_line_chart(
    ws,
    title,
    data_col,
    data_min_row,
    data_max_row,
    category_col,
    anchor,
    x_axis_title="Score de similitud (%)",
    y_axis_title="Cantidad de registros",
):
    """
    Agrega gráfico de línea a partir de una tabla ya escrita en la hoja.
    Útil para distribuciones con muchas categorías, donde un gráfico de barras
    se vuelve ilegible.
    """
    chart = LineChart()
    chart.style = 13
    chart.title = title
    chart.y_axis.title = y_axis_title
    chart.x_axis.title = x_axis_title
    chart.height = 8
    chart.width = 16
    chart.legend.position = "r"

    data = Reference(
        ws,
        min_col=data_col,
        max_col=data_col,
        min_row=data_min_row,
        max_row=data_max_row,
    )
    categories = Reference(
        ws,
        min_col=category_col,
        min_row=data_min_row + 1,
        max_row=data_max_row,
    )

    chart.add_data(data, titles_from_data=True)
    chart.set_categories(categories)
    ws.add_chart(chart, anchor)


def add_pie_chart(ws, title, labels_col, values_col, min_row, max_row, anchor):
    """
    Agrega gráfico circular a partir de tabla.
    """
    chart = PieChart()
    chart.title = title
    chart.height = 7
    chart.width = 10
    chart.legend.position = "r"

    labels = Reference(ws, min_col=labels_col, min_row=min_row + 1, max_row=max_row)
    data = Reference(ws, min_col=values_col, min_row=min_row, max_row=max_row)

    chart.add_data(data, titles_from_data=True)
    chart.set_categories(labels)
    ws.add_chart(chart, anchor)


def create_analysis_sheet(writer, df_result):
    """
    Crea la hoja 'analisis' con tablas, KPIs y gráficos.
    """
    workbook = writer.book

    if OUTPUT_SHEET_ANALYSIS in workbook.sheetnames:
        del workbook[OUTPUT_SHEET_ANALYSIS]

    ws = workbook.create_sheet(OUTPUT_SHEET_ANALYSIS)

    ws["A1"] = "Análisis de similitud semántica"
    ws["A1"].font = Font(bold=True, size=16, color="FFFFFF")
    ws["A1"].fill = PatternFill("solid", fgColor="1F4E78")
    ws.merge_cells("A1:H1")

    ws["A2"] = (
        "Resumen ejecutivo, distribución de scores y métricas por país, sponsor, campaña y analista."
    )
    ws["A2"].font = Font(italic=True, color="666666")
    ws.merge_cells("A2:H2")

    current_row = 4

    summary_df = build_summary_metrics(df_result)
    summary_start = current_row
    current_row = write_dataframe_to_sheet(
        ws,
        summary_df,
        current_row,
        1,
        title="Resumen ejecutivo",
    )
    summary_end = current_row - 3

    range_df = build_range_metrics(df_result)
    range_start = current_row
    current_row = write_dataframe_to_sheet(
        ws,
        range_df,
        current_row,
        1,
        title="Distribución por rango de similitud",
    )
    range_end = current_row - 3

    histogram_df = build_histogram_metrics(df_result)
    histogram_start = current_row
    current_row = write_dataframe_to_sheet(
        ws,
        histogram_df,
        current_row,
        1,
        title="Histograma de similitud truncada a 2 decimales",
    )
    histogram_end = current_row - 3

    add_pie_chart(
        ws=ws,
        title="Distribución por rango",
        labels_col=1,
        values_col=2,
        min_row=range_start + 1,
        max_row=range_end,
        anchor="J4",
    )

    add_line_chart(
        ws=ws,
        title="Distribución de similitud",
        data_col=3,
        data_min_row=histogram_start + 1,
        data_max_row=histogram_end,
        category_col=2,
        anchor="J19",
        x_axis_title="Score de similitud truncado (%)",
        y_axis_title="Cantidad de registros",
    )

    if COL_TARGET_COLUMN in df_result.columns:
        target_df = build_target_metrics(df_result)
        if not target_df.empty:
            current_row = write_dataframe_to_sheet(
                ws,
                target_df,
                current_row,
                1,
                title="Métricas por tipo de comparación",
            )

    for dimension in ANALYSIS_DIMENSIONS:
        if dimension not in df_result.columns:
            continue

        dimension_df = build_dimension_metrics(df_result, dimension)
        table_start = current_row

        current_row = write_dataframe_to_sheet(
            ws,
            dimension_df,
            current_row,
            1,
            title=f"Métricas por {dimension}",
        )

        table_header_row = table_start + 1
        table_end_row = current_row - 3

        if table_end_row > table_header_row:
            chart_anchor = f"J{table_start}"
            add_bar_chart(
                ws=ws,
                title=f"Llamadas por {dimension}",
                data_min_col=2,
                data_max_col=2,
                data_min_row=table_header_row,
                data_max_row=min(table_end_row, table_header_row + 10),
                category_col=1,
                anchor=chart_anchor,
                x_axis_title="Cantidad de llamadas",
                y_axis_title=dimension,
            )

    analyst_findings_df = build_analyst_findings(df_result)
    if not analyst_findings_df.empty:
        current_row = write_dataframe_to_sheet(
            ws,
            analyst_findings_df,
            current_row,
            1,
            title=(
                "Hallazgos por name_analist: peor caso individual "
                "y peor promedio"
            ),
        )

    perfect_similarity_df = build_perfect_similarity_cases(df_result)
    current_row = write_dataframe_to_sheet(
        ws,
        perfect_similarity_df,
        current_row,
        1,
        title="Casos sospechosos: similitud del 100%",
    )

    format_analysis_sheet(ws)
    create_filterable_summary_sheet(writer, df_result)

    for sheet_name in [OUTPUT_SHEET_ORIGINAL, OUTPUT_SHEET_WITH_SIMILARITY]:
        if sheet_name in workbook.sheetnames:
            format_data_sheet(workbook[sheet_name])


# ============================================================
# PROCESO PRINCIPAL
# ============================================================

def run_incremental_pipeline(arguments: argparse.Namespace) -> None:
    """Ejecuta una ventana incremental y confirma el checkpoint al final."""
    process_started_monotonic = time.perf_counter()
    process_started_at = datetime.now().astimezone().isoformat(
        timespec="seconds"
    )
    local_outputs_saved = []
    output_path = arguments.output
    query_start_datetime = read_last_successful_sync(
        arguments.checkpoint
    )
    query_start = format_query_datetime(query_start_datetime)

    print("ETAPA 1/5 - Extrayendo registros desde MySQL...")

    # Se valida toda la configuración antes de ejecutar el trabajo costoso.
    database_config = load_database_config(arguments.env)
    load_google_sheets_config(arguments.env)

    connection = connect_to_database(database_config)
    try:
        query_end_datetime = get_current_database_time(connection)
        validate_sync_window(
            query_start_datetime,
            query_end_datetime,
        )
        query_end = format_query_datetime(query_end_datetime)
        print(f"Rango consultado: [{query_start}, {query_end})")

        df_raw = fetch_report_dataframe(
            connection=connection,
            start_date=query_start,
            end_date=query_end,
        )
    finally:
        connection.close()
        print("Conexión a MySQL cerrada.")

    print(f"Filas obtenidas por la consulta: {len(df_raw)}")

    if SAVE_LOCAL_RESULTS and not arguments.skip_raw_file:
        save_dataframe_to_excel(
            dataframe=df_raw,
            output_path=arguments.raw_output,
            sheet_name=RAW_QUERY_OUTPUT_SHEET,
        )
        local_outputs_saved.append(str(arguments.raw_output))
        print(f"Respaldo de la consulta generado: {arguments.raw_output}")

    if df_raw.empty:
        print("La consulta no devolvió registros nuevos.")
        df_filtered = df_raw.copy()
        df_result = df_filtered.copy()
        df_result[COL_SIMILARITY] = pd.Series(dtype="float64")
        df_result[COL_TARGET_COLUMN] = pd.Series(dtype="string")
        df_result["compared_against_text"] = pd.Series(dtype="string")
        df_result[COL_STATUS] = pd.Series(dtype="string")
        df_result["embedding_model"] = pd.Series(dtype="string")
        df_result["semantic_similarity_2_decimals"] = pd.Series(
            dtype="float64"
        )
        df_result["semantic_similarity_percent_bucket"] = pd.Series(
            dtype="float64"
        )
        df_result["semantic_similarity_range"] = pd.Series(dtype="string")
    else:
        print("ETAPA 2/5 - Conservando registros únicos...")
        df_filtered, statistics = keep_best_unique_rows(df_raw)

        print(f"Filas originales: {statistics['input_rows']}")
        print(
            "Valores únicos originales: "
            f"{statistics['input_unique_values']}"
        )
        print(
            "Filas completamente llenas, sin evaluar name_agent: "
            f"{statistics['complete_candidate_rows']}"
        )
        print(
            "Valores únicos con al menos una fila completa: "
            f"{statistics['unique_values_with_complete_row']}"
        )
        print(
            "Valores conservados usando la fila más completa disponible: "
            f"{statistics['unique_values_selected_by_best_available_row']}"
        )
        print(f"Filas conservadas: {statistics['output_rows']}")

        if SAVE_LOCAL_RESULTS and not arguments.skip_filtered_file:
            save_dataframe_to_excel(
                dataframe=df_filtered,
                output_path=arguments.filtered_output,
                sheet_name=FILTERED_OUTPUT_SHEET,
            )
            local_outputs_saved.append(str(arguments.filtered_output))
            print(
                "Respaldo de registros únicos generado: "
                f"{arguments.filtered_output}"
            )

        if df_filtered.empty:
            raise RuntimeError(
                "La consulta devolvió filas, pero ninguna contiene un name "
                "válido. El punto de control no se actualizará para evitar "
                "omitir registros sin revisión."
            )

        print("ETAPA 3/5 - Calculando similitud semántica...")
        required_columns = [
            RETRAINING_ID_COLUMN,
            COL_TEXT_RETRAINING,
            COL_FEEDBACK,
            COL_MAC_PHRASE,
            COL_PRICE_PHRASE,
        ]
        missing_columns = [
            column
            for column in required_columns
            if column not in df_filtered.columns
        ]
        if missing_columns:
            raise ValueError(
                "Faltan columnas obligatorias en el resultado de la "
                "consulta: " + ", ".join(missing_columns)
            )

        print(f"Cargando modelo de embeddings: {MODEL_NAME}")
        model = SentenceTransformer(MODEL_NAME)
        df_result = df_filtered.copy()

        similarities = []
        target_columns = []
        target_phrases = []
        evaluation_statuses = []

        print("Calculando similitudes...")
        for _, row in df_result.iterrows():
            text_for_retraining = normalize_text(row[COL_TEXT_RETRAINING])
            target_phrase, target_column = get_target_phrase(row)
            similarity = calculate_similarity(
                model=model,
                text_a=text_for_retraining,
                text_b=target_phrase,
            )

            similarities.append(similarity)
            target_columns.append(target_column)
            target_phrases.append(target_phrase)

            if target_column == "sin_categoria_valida":
                evaluation_statuses.append(
                    "No evaluado: categoría no reconocida"
                )
            elif not text_for_retraining:
                evaluation_statuses.append(
                    "No evaluado: text_for_retraining vacío"
                )
            elif not target_phrase:
                evaluation_statuses.append(
                    f"No evaluado: {target_column} vacío"
                )
            else:
                evaluation_statuses.append("Evaluado")

        df_result[COL_SIMILARITY] = similarities
        df_result[COL_TARGET_COLUMN] = target_columns
        df_result["compared_against_text"] = target_phrases
        df_result[COL_STATUS] = evaluation_statuses
        df_result["embedding_model"] = MODEL_NAME
        df_result["semantic_similarity_2_decimals"] = (
            df_result[COL_SIMILARITY].apply(truncate_to_2_decimals)
        )
        df_result["semantic_similarity_percent_bucket"] = (
            df_result["semantic_similarity_2_decimals"] * 100
        )
        df_result["semantic_similarity_range"] = (
            df_result[COL_SIMILARITY].apply(classify_similarity)
        )

        print("Guardando semantic_similarity en MySQL...")

        connection = connect_to_database(database_config)
        connection.autocommit = False

        try:
            updated_rows = update_semantic_similarity_in_database(
                connection=connection,
                dataframe=df_result,
            )

            connection.commit()

        except Exception:
            connection.rollback()
            raise

        finally:
            connection.close()
            print("Conexión a MySQL cerrada.")

        print(
            "Valores de semantic_similarity enviados a MySQL: "
            f"{updated_rows}"
        )

        if SAVE_LOCAL_RESULTS:
            print("Guardando Excel local con hoja de análisis...")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
                df_filtered.to_excel(
                    writer,
                    sheet_name=OUTPUT_SHEET_ORIGINAL,
                    index=False,
                )
                df_result.to_excel(
                    writer,
                    sheet_name=OUTPUT_SHEET_WITH_SIMILARITY,
                    index=False,
                )
                create_analysis_sheet(writer, df_result)
            local_outputs_saved.append(str(output_path))
            print(f"Archivo final generado en: {output_path}")

    if not SAVE_LOCAL_RESULTS:
        print(
            "Archivos XLSX locales desactivados: "
            "SAVE_LOCAL_RESULTS=False."
        )

    print("ETAPA 4/5 - Sincronizando Google Sheets...")
    evaluated_rows = int(
        pd.to_numeric(
            df_result[COL_SIMILARITY],
            errors="coerce",
        ).notna().sum()
    )
    execution_id = create_execution_id(query_start, query_end)
    metadata = {
        "execution_id": execution_id,
        "status": "DATOS_SINCRONIZADOS",
        "process_started_at": process_started_at,
        "process_finished_at": datetime.now().astimezone().isoformat(
            timespec="seconds"
        ),
        "duration_seconds": round(
            time.perf_counter() - process_started_monotonic,
            3,
        ),
        "query_start_inclusive": query_start,
        "query_end_exclusive": query_end,
        "raw_rows": len(df_raw),
        "unique_rows": len(df_filtered),
        "evaluated_rows": evaluated_rows,
        "not_evaluated_rows": len(df_result) - evaluated_rows,
        "new_rows_resultados": 0,
        "duplicates_omitted_resultados": 0,
        "new_rows_filtro_general": 0,
        "duplicates_omitted_filtro_general": 0,
        "checkpoint_updated_to": "",
        "local_files_saved": (
            " | ".join(local_outputs_saved)
            if local_outputs_saved
            else "No"
        ),
        "embedding_model": MODEL_NAME if len(df_result) else "No requerido",
        "machine": platform.node() or platform.system(),
        "detail": (
            "Sin registros nuevos"
            if df_raw.empty
            else "Sincronización incremental completada"
        ),
    }

    df_filtered_for_google = df_filtered.drop(
        columns=[RETRAINING_ID_COLUMN],
        errors="ignore",
    )

    df_result_for_google = df_result.drop(
        columns=[RETRAINING_ID_COLUMN],
        errors="ignore",
    )
    
    google_result = synchronize_google_sheets(
        df_filtered=df_filtered_for_google,
        df_result=df_result_for_google,
        metadata=metadata,
        env_path=arguments.env,
    )
    print(
        "Resultados: "
        f"{google_result['results']['appended_rows']} nuevas, "
        f"{google_result['results']['duplicates_omitted']} duplicadas "
        "omitidas."
    )
    print(
        "Filtro general: "
        f"{google_result['filter']['appended_rows']} nuevas, "
        f"{google_result['filter']['duplicates_omitted']} duplicadas "
        "omitidas."
    )

    print("ETAPA 5/5 - Confirmando el punto de control...")
    write_last_successful_sync(
        arguments.checkpoint,
        query_end_datetime,
    )
    print(f"Punto de control actualizado a: {query_end}")

    metadata.update(
        {
            "status": "EXITOSA",
            "process_finished_at": datetime.now().astimezone().isoformat(
                timespec="seconds"
            ),
            "duration_seconds": round(
                time.perf_counter() - process_started_monotonic,
                3,
            ),
            "checkpoint_updated_to": query_end,
        }
    )
    try:
        upsert_google_metadata(
            google_result["metadata_worksheet"],
            metadata,
        )
    except Exception as error:
        print(
            "ADVERTENCIA: los datos y el punto de control quedaron "
            "confirmados, pero no se pudo cambiar el estado final de "
            f"meta data a EXITOSA: {error}"
        )

    print("Proceso completo terminado correctamente.")


def main():
    arguments = parse_arguments()
    with acquire_process_lock(PROCESS_LOCK_PATH):
        run_incremental_pipeline(arguments)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print(
            "La ejecución falló. El punto de control no se avanzó; la "
            "siguiente ejecución retomará el mismo rango."
        )
        raise
