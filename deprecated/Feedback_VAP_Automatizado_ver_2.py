"""
Pipeline completo de feedback:

1. Lee el último punto de control exitoso.
2. Consulta MySQL desde ese instante hasta la hora actual.
3. Conserva el registro más completo por cada name.
4. Calcula la similitud y genera los reportes XLSX.
5. Añade los registros únicos nuevos a Google Sheets.
6. Actualiza el punto de control solo cuando todo termina correctamente.

Dependencias:
    pip install mysql-connector-python python-dotenv pandas openpyxl \
        sentence-transformers gspread google-auth
"""

import argparse
import fcntl
import math
import os
import random
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import gspread
import mysql.connector
import pandas as pd
from dotenv import load_dotenv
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

# Google Sheets. El ID se lee desde GOOGLE_SPREADSHEET_ID en el .env.
# GOOGLE_WORKSHEET_NAME es opcional; si falta, se usa el nombre inferior.
GOOGLE_SERVICE_ACCOUNT_PATH = (
    PROJECT_DIR / "credentials" / "google_service_account.json"
)
DEFAULT_GOOGLE_WORKSHEET_NAME = "consulta_feedback_unicos"
GOOGLE_DEDUPLICATION_COLUMN = "name"
GOOGLE_APPEND_BATCH_SIZE = 100
GOOGLE_API_MAX_RETRIES = 5
GOOGLE_API_BASE_DELAY_SECONDS = 2
GOOGLE_API_MAX_DELAY_SECONDS = 32

# Los dos primeros archivos son respaldos de trazabilidad. La segunda etapa
# trabaja directamente con el DataFrame en memoria, sin releerlos.
SAVE_RAW_QUERY_RESULT = True
SAVE_FILTERED_INTERMEDIATE = True

# Configuración de conexión y reintentos.
DB_CONNECT_MAX_RETRIES = 5
DB_CONNECT_BASE_DELAY_SECONDS = 2
DB_CONNECT_MAX_DELAY_SECONDS = 30
DB_CONNECT_TIMEOUT_SECONDS = 20

# Configuración de la primera etapa: conservar registros únicos.
UNIQUE_COLUMN = "name"
IGNORED_COLUMNS = ["name_agent"]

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
    """Evita que dos ejecuciones del proceso se superpongan en EC2/Linux."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    with lock_path.open("a+", encoding="utf-8") as lock_file:
        try:
            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )
        except BlockingIOError as error:
            raise RuntimeError(
                "Ya existe otra ejecución de Feedback VAP Automatizado "
                "en esta máquina."
            ) from error

        lock_file.seek(0)
        lock_file.truncate()
        lock_file.write(f"pid={os.getpid()}\n")
        lock_file.flush()

        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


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


def load_google_sheets_config(env_path: Path) -> dict[str, str]:
    """Carga el ID del documento y el nombre de la pestaña desde el .env."""
    if not env_path.is_file():
        raise FileNotFoundError(
            f"No se encontró el archivo de variables de entorno: {env_path}"
        )

    load_dotenv(dotenv_path=env_path, override=False)

    spreadsheet_reference = (
        os.getenv("GOOGLE_SPREADSHEET_ID", "").strip()
    )
    worksheet_name = (
        os.getenv(
            "GOOGLE_WORKSHEET_NAME",
            DEFAULT_GOOGLE_WORKSHEET_NAME,
        ).strip()
    )

    if not spreadsheet_reference:
        raise RuntimeError(
            "Falta GOOGLE_SPREADSHEET_ID en el archivo .env."
        )
    if not worksheet_name:
        raise RuntimeError(
            "GOOGLE_WORKSHEET_NAME no puede estar vacío."
        )

    # Permite pegar únicamente el ID o la URL completa del Google Sheet.
    if "/d/" in spreadsheet_reference:
        try:
            spreadsheet_id = (
                spreadsheet_reference.split("/d/", 1)[1]
                .split("/", 1)[0]
            )
        except IndexError as error:
            raise ValueError(
                "GOOGLE_SPREADSHEET_ID no contiene una URL válida."
            ) from error
    else:
        spreadsheet_id = spreadsheet_reference

    if not spreadsheet_id:
        raise ValueError("GOOGLE_SPREADSHEET_ID está vacío.")

    return {
        "spreadsheet_id": spreadsheet_id,
        "worksheet_name": worksheet_name,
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

def run_google_operation_with_retry(operation, description: str):
    """Reintenta errores transitorios de la API con espera exponencial."""
    for attempt in range(1, GOOGLE_API_MAX_RETRIES + 1):
        try:
            return operation()
        except APIError:
            if attempt == GOOGLE_API_MAX_RETRIES:
                raise

            wait_seconds = min(
                GOOGLE_API_BASE_DELAY_SECONDS * 2 ** (attempt - 1),
                GOOGLE_API_MAX_DELAY_SECONDS,
            )
            wait_seconds *= 1 + 0.3 * random.random()
            print(
                f"Google Sheets falló durante {description}. "
                f"Reintento en {wait_seconds:.1f} segundos..."
            )
            time.sleep(wait_seconds)

    raise RuntimeError(
        f"No fue posible completar la operación de Google: {description}"
    )


def convert_value_for_google_sheets(value):
    """Convierte valores de Pandas/MySQL a tipos aceptados por la API."""
    if pd.isna(value):
        return ""

    if isinstance(value, (datetime, pd.Timestamp)):
        return value.strftime(CHECKPOINT_DATETIME_FORMAT)

    if isinstance(value, (str, int, float, bool)):
        return value

    item_method = getattr(value, "item", None)
    if callable(item_method):
        scalar_value = item_method()
        if isinstance(scalar_value, (str, int, float, bool)):
            return scalar_value

    return str(value)


def append_google_batch_idempotently(
    worksheet,
    batch: list[list],
    name_column_index: int,
) -> None:
    """
    Reintenta un append verificando names después de respuestas ambiguas.

    Así, si Google aplicó el lote pero la respuesta se perdió, no se vuelve a
    insertar el mismo lote completo.
    """
    pending_rows = list(batch)
    zero_based_name_index = name_column_index - 1

    for attempt in range(1, GOOGLE_API_MAX_RETRIES + 1):
        try:
            worksheet.append_rows(
                pending_rows,
                value_input_option="RAW",
                insert_data_option="INSERT_ROWS",
                table_range="A1",
            )
            return
        except APIError:
            existing_name_values = run_google_operation_with_retry(
                operation=lambda: worksheet.col_values(name_column_index),
                description="verificar un lote después de un error",
            )
            existing_names = {
                str(value).strip()
                for value in existing_name_values[1:]
                if str(value).strip()
            }
            pending_rows = [
                row
                for row in pending_rows
                if str(row[zero_based_name_index]).strip()
                not in existing_names
            ]

            if not pending_rows:
                return
            if attempt == GOOGLE_API_MAX_RETRIES:
                raise

            wait_seconds = min(
                GOOGLE_API_BASE_DELAY_SECONDS * 2 ** (attempt - 1),
                GOOGLE_API_MAX_DELAY_SECONDS,
            )
            wait_seconds *= 1 + 0.3 * random.random()
            print(
                "No se pudo confirmar el lote de Google Sheets. "
                f"Reintento en {wait_seconds:.1f} segundos..."
            )
            time.sleep(wait_seconds)


def open_or_create_google_worksheet(
    credentials_path: Path,
    spreadsheet_id: str,
    worksheet_name: str,
    required_rows: int,
    required_columns: int,
):
    """Abre el documento y crea la pestaña si todavía no existe."""
    if not credentials_path.is_file():
        raise FileNotFoundError(
            "No se encontró el JSON de la cuenta de servicio de Google: "
            f"{credentials_path}"
        )

    google_client = gspread.service_account(
        filename=str(credentials_path)
    )

    try:
        spreadsheet = run_google_operation_with_retry(
            operation=lambda: google_client.open_by_key(spreadsheet_id),
            description="abrir el documento",
        )
    except SpreadsheetNotFound as error:
        raise RuntimeError(
            "No fue posible abrir el Google Sheet. Verifica el ID y que el "
            "documento esté compartido como editor con el client_email de "
            "la cuenta de servicio."
        ) from error

    try:
        return spreadsheet.worksheet(worksheet_name)
    except WorksheetNotFound:
        print(
            f"La pestaña {worksheet_name!r} no existe; se creará ahora."
        )
        return run_google_operation_with_retry(
            operation=lambda: spreadsheet.add_worksheet(
                title=worksheet_name,
                rows=max(1000, required_rows + 1),
                cols=max(20, required_columns),
            ),
            description="crear la pestaña",
        )


def append_unique_rows_to_google_sheets(
    dataframe: pd.DataFrame,
    credentials_path: Path,
    spreadsheet_id: str,
    worksheet_name: str,
) -> int:
    """
    Añade únicamente names que aún no existan en la pestaña.

    La deduplicación hace que una reejecución sea segura si Google alcanzó a
    recibir datos, pero el proceso falló antes de actualizar el checkpoint.
    """
    if GOOGLE_DEDUPLICATION_COLUMN not in dataframe.columns:
        raise ValueError(
            "No existe la columna requerida para evitar duplicados en "
            f"Google Sheets: {GOOGLE_DEDUPLICATION_COLUMN}"
        )

    headers = [str(column) for column in dataframe.columns]
    worksheet = open_or_create_google_worksheet(
        credentials_path=credentials_path,
        spreadsheet_id=spreadsheet_id,
        worksheet_name=worksheet_name,
        required_rows=len(dataframe),
        required_columns=len(headers),
    )

    existing_headers = run_google_operation_with_retry(
        operation=lambda: worksheet.row_values(1),
        description="leer los encabezados",
    )
    if not existing_headers:
        run_google_operation_with_retry(
            operation=lambda: worksheet.update(
                values=[headers],
                range_name="A1",
                value_input_option="RAW",
            ),
            description="crear los encabezados",
        )
        existing_headers = headers
    elif existing_headers != headers:
        raise ValueError(
            "Los encabezados del Google Sheet no coinciden exactamente con "
            "consulta_feedback_unicos.xlsx. No se publicaron filas para "
            "evitar que las columnas queden desplazadas.\n"
            f"Esperados: {headers}\n"
            f"Encontrados: {existing_headers}"
        )

    name_column_index = (
        headers.index(GOOGLE_DEDUPLICATION_COLUMN) + 1
    )
    existing_name_values = run_google_operation_with_retry(
        operation=lambda: worksheet.col_values(name_column_index),
        description="leer los names existentes",
    )
    existing_names = {
        str(value).strip()
        for value in existing_name_values[1:]
        if str(value).strip()
    }

    normalized_names = (
        dataframe[GOOGLE_DEDUPLICATION_COLUMN]
        .astype("string")
        .str.strip()
    )
    rows_to_append = dataframe.loc[
        ~normalized_names.isin(existing_names)
    ].copy()

    if rows_to_append.empty:
        print(
            "Google Sheets ya contenía todos los names de esta ejecución."
        )
        return 0

    google_rows = [
        [convert_value_for_google_sheets(value) for value in row]
        for row in rows_to_append.itertuples(index=False, name=None)
    ]

    for batch_start in range(
        0,
        len(google_rows),
        GOOGLE_APPEND_BATCH_SIZE,
    ):
        batch = google_rows[
            batch_start:batch_start + GOOGLE_APPEND_BATCH_SIZE
        ]
        append_google_batch_idempotently(
            worksheet=worksheet,
            batch=batch,
            name_column_index=name_column_index,
        )

    return len(google_rows)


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
            "Sincroniza incrementalmente feedback desde MySQL, genera los "
            "reportes y añade los registros nuevos a Google Sheets."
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
        "--google-credentials",
        type=Path,
        default=GOOGLE_SERVICE_ACCOUNT_PATH,
        help="JSON de credenciales de la cuenta de servicio de Google.",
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
    output_path = arguments.output
    query_start_datetime = read_last_successful_sync(
        arguments.checkpoint
    )
    query_start = format_query_datetime(query_start_datetime)

    print("ETAPA 1/5 - Extrayendo registros desde MySQL...")

    # Se valida toda la configuración antes de ejecutar el trabajo costoso.
    database_config = load_database_config(arguments.env)
    google_config = load_google_sheets_config(arguments.env)
    if not arguments.google_credentials.is_file():
        raise FileNotFoundError(
            "No se encontró el JSON de la cuenta de servicio de Google: "
            f"{arguments.google_credentials}"
        )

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

    if SAVE_RAW_QUERY_RESULT and not arguments.skip_raw_file:
        save_dataframe_to_excel(
            dataframe=df_raw,
            output_path=arguments.raw_output,
            sheet_name=RAW_QUERY_OUTPUT_SHEET,
        )
        print(f"Respaldo de la consulta generado: {arguments.raw_output}")

    if df_raw.empty:
        print("La consulta no devolvió registros nuevos.")
        write_last_successful_sync(
            arguments.checkpoint,
            query_end_datetime,
        )
        print(f"Punto de control actualizado a: {query_end}")
        print("Proceso completo terminado sin registros nuevos.")
        return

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

    if SAVE_FILTERED_INTERMEDIATE and not arguments.skip_filtered_file:
        save_dataframe_to_excel(
            dataframe=df_filtered,
            output_path=arguments.filtered_output,
            sheet_name=FILTERED_OUTPUT_SHEET,
        )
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
            "Faltan columnas obligatorias en el resultado de la consulta: "
            + ", ".join(missing_columns)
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

    print("Guardando nuevo Excel con hoja de análisis...")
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
    print(f"Archivo final generado en: {output_path}")

    print("ETAPA 4/5 - Sincronizando registros con Google Sheets...")
    appended_rows = append_unique_rows_to_google_sheets(
        dataframe=df_filtered,
        credentials_path=arguments.google_credentials,
        spreadsheet_id=google_config["spreadsheet_id"],
        worksheet_name=google_config["worksheet_name"],
    )
    print(f"Filas nuevas añadidas a Google Sheets: {appended_rows}")

    print("ETAPA 5/5 - Confirmando el punto de control...")
    write_last_successful_sync(
        arguments.checkpoint,
        query_end_datetime,
    )
    print(f"Punto de control actualizado a: {query_end}")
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
