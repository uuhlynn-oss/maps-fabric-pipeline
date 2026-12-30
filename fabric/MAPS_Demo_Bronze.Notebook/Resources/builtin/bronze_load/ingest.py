import datetime
import io
import json
import re
import uuid
import zipfile
from decimal import Decimal

from pyspark.sql import functions as F

from .settings import (
    BRONZE_SCHEMA,
    BRONZE_TABLE_PREFIX,
    JSON_MAX_CELLS,
    JSON_MAX_FILE_BYTES,
    JSON_MAX_RECORDS,
    LANDING_BASE_PATH,
    SUPPORTED_EXTENSIONS,
    TXT_DELIMITER,
    XLSX_MAX_CELLS,
    XLSX_MAX_FILE_BYTES,
    XLSX_MAX_ROWS,
    XLSX_MAX_UNCOMPRESSED_BYTES,
)


LINEAGE_PREFIX = "__maps_meta_"

# 행 추적 ID(`__maps_meta_record_id`): UUIDv5(RECORD_ID_NAMESPACE, f"{file_id}:{record_ordinal}") 문자열.
# 네임스페이스는 고정값이며 바꾸면 모든 ID가 달라진다
# (= uuid5(NAMESPACE_URL, "urn:maps:bronze:record-id:v1")를 상수로 박아 둔 값).
RECORD_ID_NAMESPACE = "d0611699-a903-5a6e-a56d-1fc2c7687602"
RECORD_ID_COLUMN = f"{LINEAGE_PREFIX}record_id"
# 순번 확정 직후부터 lineage 컬럼이 붙을 때까지만 쓰는 임시 이름. `__maps_meta_` 접두사가 아니어서
# 원본 컬럼 보존용 이름 변경(_add_lineage_columns)에 걸리지 않는다.
_TMP_RECORD_ID_COLUMN = "__maps_tmp_record_id"


def record_id_for(file_id, record_ordinal):
    """file_id와 1부터 시작하는 논리 레코드 순번으로 결정적 행 ID를 만듭니다."""
    return str(uuid.uuid5(uuid.UUID(RECORD_ID_NAMESPACE), f"{file_id}:{record_ordinal}"))


def _validate_parameters(customer_name, customer_id, ingest_date, batch_id):
    values = {
        "customer_name": customer_name,
        "customer_id": customer_id,
        "ingest_date": ingest_date,
        "batch_id": batch_id,
    }
    missing = [key for key, value in values.items()
               if not isinstance(value, str) or not value.strip()]
    if missing:
        raise ValueError("필수 매개변수가 비어 있습니다: " + ", ".join(missing))

    if "/" in customer_name or "\\" in customer_name or customer_name in {".", ".."}:
        raise ValueError("customer_name은 경로 구분자를 포함할 수 없습니다.")
    if not re.fullmatch(r"[0-9a-fA-F-]{36}", customer_id):
        raise ValueError("customer_id는 UUID 형식이어야 합니다.")
    try:
        datetime.datetime.strptime(ingest_date, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("ingest_date는 YYYY-MM-DD 형식이어야 합니다.") from exc
    try:
        uuid.UUID(batch_id)
    except (ValueError, AttributeError) as exc:
        raise ValueError("batch_id는 UUID 형식이어야 합니다.") from exc


def _batch_path(customer_name, customer_id, ingest_date, batch_id):
    return (
        f"{LANDING_BASE_PATH}/ingest_date={ingest_date}"
        f"/batch_id={batch_id}/customer_id={customer_id}"
        f"/customer_name={customer_name}"
    )


def _supported_extension(file_name):
    """지원 확장자(소문자)를 돌려주고, 지원하지 않으면 None을 돌려줍니다."""
    lowered = file_name.lower()
    for extension in SUPPORTED_EXTENSIONS:
        if lowered.endswith(extension):
            return extension
    return None


def _list_landing_files(notebookutils, batch_path):
    """배치 폴더의 파일을 (이름, 경로, 크기) 목록으로 돌려줍니다. 크기를 알 수 없으면 None입니다."""
    try:
        entries = notebookutils.fs.ls(batch_path)
    except Exception as exc:
        raise FileNotFoundError(f"배치 경로를 찾을 수 없습니다: {batch_path}") from exc

    if not entries:
        raise FileNotFoundError(f"배치 폴더가 비어 있습니다: {batch_path}")

    files = []
    for entry in entries:
        name = entry.name.rstrip("/")
        if getattr(entry, "isDir", False) or entry.path.endswith("/"):
            raise ValueError(f"배치 폴더의 하위 폴더는 지원하지 않습니다: {name}")
        if _supported_extension(name) is None:
            raise ValueError(
                f"지원하지 않는 파일입니다: {name} (지원 형식: {', '.join(SUPPORTED_EXTENSIONS)})"
            )
        files.append((name, entry.path, getattr(entry, "size", None)))

    if not files:
        raise FileNotFoundError(f"배치 폴더에 적재할 파일이 없습니다: {batch_path}")
    return sorted(files, key=lambda item: item[0])


def _parse_file_ids(files, landing_file_names):
    """웹 백엔드가 전달한 파일 목록(JSON)을 검증해 {원본 파일명: file_id}로 돌려줍니다.

    file_id는 웹 백엔드가 발급한 값이며 여기서 생성·변환·재발급하지 않습니다. 누락·형식 오류·
    Landing 파일과의 불일치는 임의의 ID로 대체하지 않고 ValueError로 배치를 중단합니다.
    """
    if isinstance(files, str):
        if not files.strip():
            raise ValueError("필수 매개변수가 비어 있습니다: files")
        try:
            files = json.loads(files)
        except json.JSONDecodeError as exc:
            raise ValueError("files는 JSON 형식이어야 합니다.") from exc
    if not isinstance(files, list) or not files:
        raise ValueError("files는 비어 있지 않은 목록이어야 합니다.")

    file_ids = {}
    seen_ids = set()
    for item in files:
        if not isinstance(item, dict):
            raise ValueError("files의 각 항목은 file_id와 file_name을 가진 객체여야 합니다.")
        file_id = item.get("file_id")
        file_name = item.get("file_name")
        if not isinstance(file_name, str) or not file_name.strip():
            raise ValueError("files 항목에 file_name이 없습니다.")
        if not isinstance(file_id, str) or not file_id.strip():
            raise ValueError(f"file_id가 없습니다: {file_name}")
        try:
            canonical = str(uuid.UUID(file_id))
        except ValueError as exc:
            raise ValueError(f"file_id는 UUID 형식이어야 합니다: {file_name}") from exc
        # 값을 바꾸지 않고 그대로 쓰기 위해 소문자 하이픈 표기만 허용한다.
        if file_id != canonical:
            raise ValueError(
                f"file_id는 소문자 하이픈 UUID 표기여야 합니다: {file_name}"
            )
        if file_name in file_ids:
            raise ValueError(f"files에 file_name이 중복되었습니다: {file_name}")
        if file_id in seen_ids:
            raise ValueError(f"files에 file_id가 중복되었습니다: {file_id}")
        file_ids[file_name] = file_id
        seen_ids.add(file_id)

    landing = set(landing_file_names)
    missing = sorted(landing - set(file_ids))
    if missing:
        raise ValueError("file_id가 전달되지 않은 파일이 있습니다: " + ", ".join(missing))
    extra = sorted(set(file_ids) - landing)
    if extra:
        raise ValueError("Landing에 없는 파일의 file_id가 전달되었습니다: " + ", ".join(extra))
    return file_ids


def _read_delimited(spark, file_path, sep, label):
    """헤더가 있는 구분자 텍스트(CSV·TXT)를 모두 문자열 컬럼으로 읽습니다."""
    df = (
        spark.read
        .option("header", "true")
        .option("sep", sep)
        # 따옴표로 감싼 값 안의 ""를 따옴표 한 개로 읽는다(RFC 4180, Excel 저장 방식).
        # Spark 기본 escape는 백슬래시라 지정하지 않으면 ""가 해석되지 않는다. 백슬래시는 일반 문자다.
        .option("escape", '"')
        .option("encoding", "UTF-8")
        .option("mode", "FAILFAST")
        .option("inferSchema", "false")
        # 따옴표 안 줄바꿈을 한 레코드로 읽는다. multiLine에서는 파일이 분할되지 않아 파일 하나가
        # 파티션 하나가 되므로, 아래 _assign_record_ids의 순번이 파일 안 레코드 순서와 같다.
        .option("multiLine", "true")
        .csv(file_path)
    )
    # FAILFAST는 Spark가 실제로 파싱하는 열에서만 오류를 낸다. count()는 열 가지치기로 행
    # 파싱을 건너뛰어 깨진 행이 있어도 성공하므로, 모든 열을 평가하는 noop 쓰기로 파일 전체를
    # 파싱한다. 이렇게 해야 어떤 테이블도 바꾸기 전에 파싱 불가 파일을 배치 단위로 거부한다.
    # 파싱 불가 행은 Bronze에 저장하거나 건너뛰지 않으며, DQ까지 전달되지 않는다.
    try:
        df.write.format("noop").mode("overwrite").save()
    except Exception as exc:
        raise ValueError(
            f"{label}를 파싱할 수 없어 Bronze 적재를 중단합니다(FAILFAST): {file_path}"
        ) from exc
    row_count = df.count()
    if row_count == 0:
        raise ValueError(f"데이터 행이 없는 빈 {label}입니다: {file_path}")
    return df, row_count


def _load_csv(spark, file_path):
    return _read_delimited(spark, file_path, ",", "CSV")


def _load_txt(spark, file_path):
    """TXT는 첫 행 헤더, 탭 구분, UTF-8로 고정해 CSV 리더를 재사용합니다."""
    return _read_delimited(spark, file_path, TXT_DELIMITER, "TXT")


def _assign_record_ids(df, file_id):
    """CSV 논리 레코드마다 1부터 시작하는 순번을 확정하고 행 ID를 임시 컬럼에 붙입니다.

    순번은 파서가 돌려준 레코드(헤더 제외, 따옴표 안 줄바꿈은 한 레코드) 순서대로
    `RDD.zipWithIndex()`로 매깁니다. 이 함수는 파티션 번호 순서, 파티션 안 순서로 번호를 주며,
    multiLine 파싱에서는 파일 하나가 파티션 하나이므로 원본 파일의 레코드 순서와 같습니다.
    monotonically_increasing_id()나 행 값에 의존하지 않으므로 내용이 같은 행도 순번이 다르면
    ID가 다르고, 같은 파일을 다시 처리하면 같은 ID가 나옵니다.

    worker에서 실행되는 함수는 이 모듈을 import하지 않아도 되도록 값만 캡처합니다.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    if _TMP_RECORD_ID_COLUMN in df.columns:
        raise ValueError(f"원본 CSV가 예약된 임시 컬럼 이름을 사용합니다: {_TMP_RECORD_ID_COLUMN}")
    namespace = RECORD_ID_NAMESPACE
    prefix = f"{file_id}:"

    def attach(pair):
        import uuid as _uuid

        row, index = pair
        record_id = str(_uuid.uuid5(_uuid.UUID(namespace), f"{prefix}{index + 1}"))
        return tuple(row) + (record_id,)

    schema = StructType(list(df.schema.fields) + [StructField(_TMP_RECORD_ID_COLUMN, StringType(), False)])
    return df.sparkSession.createDataFrame(df.rdd.zipWithIndex().map(attach), schema)


def _check_size(file_name, size, limit, label):
    if size is not None and size > limit:
        raise ValueError(
            f"{label} 파일이 크기 한도를 넘습니다: {file_name} "
            f"({size:,} bytes > {limit:,} bytes)"
        )


def _read_file_bytes(spark, file_name, file_path, size, limit, label):
    """파일 전체를 드라이버로 읽습니다. 읽기 전에 크기를 검사합니다.

    Landing Shortcut 경로도 CSV와 같이 Spark가 읽으므로 로컬 마운트 경로에 의존하지 않는다.
    """
    _check_size(file_name, size, limit, label)  # 목록이 알려 준 크기(읽기 전 검사)
    df = spark.read.format("binaryFile").load(file_path)
    lengths = [row[0] for row in df.select("length").collect()]
    if len(lengths) != 1:
        raise ValueError(f"{label} 파일을 하나로 읽을 수 없습니다: {file_name}")
    _check_size(file_name, lengths[0], limit, label)  # 실제 크기로 한 번 더 검사
    return bytes(df.select("content").head()[0])


def _frame_from_records(spark, columns, rows, file_id, label):
    """드라이버에서 파싱한 행에 파싱 시 확정한 순번의 record_id를 붙여 DataFrame으로 만듭니다.

    순번은 헤더를 제외한 적재 레코드 기준 1부터 시작하며(빈 행은 건너뛰고 순번을 쓰지 않는다),
    ID 규칙은 CSV와 같은 UUIDv5(RECORD_ID_NAMESPACE, f"{file_id}:{순번}")이다. 임시 컬럼
    (_TMP_RECORD_ID_COLUMN)은 CSV와 같이 _add_lineage_columns가 최종 이름으로 바꾼다.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    if not rows:
        raise ValueError(f"데이터 행이 없는 빈 {label}입니다")
    if _TMP_RECORD_ID_COLUMN in columns:
        raise ValueError(f"원본 {label}가 예약된 임시 컬럼 이름을 사용합니다: {_TMP_RECORD_ID_COLUMN}")
    namespace = uuid.UUID(RECORD_ID_NAMESPACE)
    prefix = f"{file_id}:"
    data = []
    for ordinal, row in enumerate(rows, start=1):
        record_id = str(uuid.uuid5(namespace, f"{prefix}{ordinal}"))
        data.append(tuple(row) + (record_id,))
    schema = StructType(
        [StructField(name, StringType(), True) for name in columns]
        + [StructField(_TMP_RECORD_ID_COLUMN, StringType(), False)]
    )
    return spark.createDataFrame(data, schema), len(rows)


def _is_blank_text(value):
    return value is None or (isinstance(value, str) and not value.strip())


def _format_xlsx_number(value, where):
    if isinstance(value, int):
        return str(value)
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"XLSX 숫자 셀 값이 올바르지 않습니다: {where}")
    if value.is_integer():
        return str(int(value))
    return format(Decimal(repr(value)), "f")


def _format_xlsx_temporal(value):
    """날짜·시간 셀 문자열 표현: 타입 추론이 인식하는 ISO 형식으로 쓴다.

    날짜 서식 + 시간 00:00:00 → YYYY-MM-DD, 그 외 일시 → YYYY-MM-DD HH:MM:SS[.ffffff],
    시간만 → HH:MM:SS[.ffffff], 경과 시간([h]:mm:ss) → H:MM:SS(24시간 초과 가능).
    """
    if isinstance(value, datetime.datetime):
        if value.time() == datetime.time(0, 0):
            return value.date().isoformat()
        return value.isoformat(sep=" ", timespec="seconds" if not value.microsecond else "microseconds")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.time):
        return value.isoformat(timespec="seconds" if not value.microsecond else "microseconds")
    total = int(value.total_seconds())
    sign = "-" if total < 0 else ""
    hours, remainder = divmod(abs(total), 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{sign}{hours}:{minutes:02d}:{seconds:02d}"


def _xlsx_cell_text(cell, row_number, column_number):
    """셀 하나를 문자열(또는 빈 셀이면 None)로 바꿉니다. 수식·오류 셀은 반려합니다."""
    where = getattr(cell, "coordinate", None) or f"{row_number}행 {column_number}열"
    value = getattr(cell, "value", None)
    data_type = getattr(cell, "data_type", None)
    if data_type == "f":
        raise ValueError(f"XLSX 수식 셀은 지원하지 않습니다: {where}")
    if data_type == "e":
        raise ValueError(f"XLSX 오류 셀은 지원하지 않습니다: {where} ({value})")
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time, datetime.timedelta)):
        return _format_xlsx_temporal(value)
    if isinstance(value, (int, float)):
        return _format_xlsx_number(value, where)
    if isinstance(value, str):
        return value
    raise ValueError(f"XLSX 셀 값 형식을 지원하지 않습니다: {where} ({type(value).__name__})")


def _xlsx_header(cells):
    last = -1
    for index, cell in enumerate(cells):
        if not _is_blank_text(getattr(cell, "value", None)):
            last = index
    if last < 0:
        raise ValueError("XLSX 첫 행이 비어 있습니다. 첫 행은 헤더여야 합니다.")
    names = []
    seen = set()
    for index, cell in enumerate(cells[: last + 1], start=1):
        if getattr(cell, "data_type", None) in ("f", "e"):
            raise ValueError(f"XLSX 헤더에 수식·오류 셀이 있습니다: {index}번째 열")
        value = getattr(cell, "value", None)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"XLSX 헤더가 비어 있거나 텍스트가 아닙니다: {index}번째 열")
        key = value.casefold()
        if key in seen:
            raise ValueError(f"XLSX 헤더가 중복되었습니다: {value}")
        seen.add(key)
        names.append(value)
    return names


def _read_xlsx_sheet(sheet):
    row_iter = iter(sheet.iter_rows())
    try:
        header_cells = next(row_iter)
    except StopIteration:
        raise ValueError("XLSX 시트가 비어 있습니다.") from None
    columns = _xlsx_header(list(header_cells))
    width = len(columns)

    rows = []
    for row_number, row in enumerate(row_iter, start=2):
        row = list(row)
        values = [
            _xlsx_cell_text(cell, row_number, column_number)
            for column_number, cell in enumerate(row[:width], start=1)
        ]
        values.extend([None] * (width - len(values)))
        extra = [
            cell for cell in row[width:] if getattr(cell, "value", None) is not None
        ]
        if extra:
            raise ValueError(
                f"XLSX 헤더가 없는 열에 값이 있습니다: {row_number}행 {width + 1}열 이후"
            )
        if all(value is None for value in values):
            continue  # 완전히 빈 행은 건너뛰고 record_id 순번도 쓰지 않는다
        if len(rows) + 1 > XLSX_MAX_ROWS or (len(rows) + 1) * width > XLSX_MAX_CELLS:
            raise ValueError(
                f"XLSX 행·셀 수가 한도를 넘습니다(행 {XLSX_MAX_ROWS:,}, 셀 {XLSX_MAX_CELLS:,})"
            )
        rows.append(tuple(values))
    return columns, rows


def _parse_xlsx(content):
    """XLSX 바이트를 (컬럼 목록, 문자열|None 튜플 행 목록)으로 파싱합니다. Spark가 필요 없습니다."""
    try:
        import openpyxl
    except ImportError as exc:
        raise RuntimeError(
            "XLSX를 읽으려면 openpyxl이 필요합니다. Fabric Environment에 라이브러리를 추가하세요."
        ) from exc

    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            uncompressed = sum(info.file_size for info in archive.infolist())
    except zipfile.BadZipFile as exc:
        raise ValueError("XLSX 파일이 아니거나 손상되었습니다(암호화된 파일 포함).") from exc
    if uncompressed > XLSX_MAX_UNCOMPRESSED_BYTES:
        raise ValueError(
            f"XLSX 압축 해제 크기가 한도를 넘습니다: {uncompressed:,} > {XLSX_MAX_UNCOMPRESSED_BYTES:,}"
        )

    # data_only=False: 수식 자체를 읽어 수식 셀과 빈 셀을 구분한다(수식은 반려).
    try:
        workbook = openpyxl.load_workbook(io.BytesIO(content), read_only=True, data_only=False)
    except Exception as exc:
        raise ValueError(f"XLSX를 읽을 수 없습니다: {exc}") from exc
    try:
        sheet_names = list(workbook.sheetnames)
        if len(sheet_names) != 1:
            raise ValueError(
                f"XLSX는 시트가 정확히 1개여야 합니다(현재 {len(sheet_names)}개): "
                + ", ".join(sheet_names)
            )
        if sheet_names[0] not in [sheet.title for sheet in workbook.worksheets]:
            raise ValueError(f"XLSX의 시트가 데이터 시트가 아닙니다(차트 시트 등): {sheet_names[0]}")
        return _read_xlsx_sheet(workbook[sheet_names[0]])
    finally:
        workbook.close()


def _load_xlsx(spark, file_name, file_path, size, file_id):
    content = _read_file_bytes(spark, file_name, file_path, size, XLSX_MAX_FILE_BYTES, "XLSX")
    columns, rows = _parse_xlsx(content)
    return _frame_from_records(spark, columns, rows, file_id, "XLSX")


_JSON_SURROGATE = re.compile("[\ud800-\udfff]")


class _JsonObject(list):
    """JSON 객체의 (키, 값) 쌍을 원문 순서대로 담는다. 중첩 객체와 배열을 구분하기 위한 타입이다."""


def _json_object_pairs(pairs):
    seen = set()
    for key, _value in pairs:
        if key in seen:
            raise ValueError(f"JSON 객체에 중복 키가 있습니다: {key!r}")
        seen.add(key)
    return _JsonObject(pairs)


def _json_number_token(token):
    return token  # 숫자 토큰의 원문 표현을 그대로 문자열로 보존한다(1.0, 1e3, 00 아님 등).


def _json_reject_constant(name):
    raise ValueError(f"JSON에서 지원하지 않는 값입니다: {name}")


def _json_text(value, where):
    if isinstance(value, (_JsonObject, list)):
        raise ValueError(f"JSON 중첩 객체·배열은 지원하지 않습니다: {where}")
    if value is None:
        return None
    if value is True:
        return "true"
    if value is False:
        return "false"
    if _JSON_SURROGATE.search(value):
        raise ValueError(f"JSON 값에 올바르지 않은 유니코드가 있습니다: {where}")
    return value


def _parse_json(content):
    """UTF-8 평면 객체 배열을 (컬럼 목록, 행 목록)으로 파싱합니다. Spark가 필요 없습니다."""
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ValueError("JSON은 UTF-8이어야 합니다.") from exc
    try:
        data = json.loads(
            text,
            object_pairs_hook=_json_object_pairs,
            parse_int=_json_number_token,
            parse_float=_json_number_token,
            parse_constant=_json_reject_constant,
        )
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON 형식 오류: {exc}") from exc
    except RecursionError as exc:
        raise ValueError("JSON 중첩 객체·배열은 지원하지 않습니다.") from exc

    if not isinstance(data, list) or isinstance(data, _JsonObject):
        raise ValueError("JSON은 최상위가 객체 배열이어야 합니다.")
    if not data:
        raise ValueError("데이터 행이 없는 빈 JSON입니다(빈 배열).")
    if len(data) > JSON_MAX_RECORDS:
        raise ValueError(f"JSON 레코드 수가 한도를 넘습니다: {len(data):,} > {JSON_MAX_RECORDS:,}")

    # 컬럼은 키가 처음 등장한 순서로 구성한다(합집합). 대소문자만 다른 키는 중복으로 본다.
    columns = []
    column_set = set()
    folded = {}
    records = []
    for index, item in enumerate(data, start=1):
        if not isinstance(item, _JsonObject):
            raise ValueError(f"JSON 배열의 {index}번째 항목이 객체가 아닙니다.")
        record = {}
        for key, value in item:
            if not key.strip():
                raise ValueError(f"JSON 키가 비어 있습니다: {index}번째 레코드")
            seen = folded.setdefault(key.casefold(), key)
            if seen != key:
                raise ValueError(f"JSON 키가 대소문자만 달라 중복됩니다: {seen!r}, {key!r}")
            if key not in column_set:
                column_set.add(key)
                columns.append(key)
            record[key] = _json_text(value, f"{index}번째 레코드의 {key!r}")
        records.append(record)
    if not columns:
        raise ValueError("JSON 레코드에 키가 없습니다.")
    if len(columns) * len(records) > JSON_MAX_CELLS:
        raise ValueError(f"JSON 셀 수가 한도를 넘습니다: {len(columns) * len(records):,} > {JSON_MAX_CELLS:,}")
    return columns, [tuple(record.get(name) for name in columns) for record in records]


def _load_json(spark, file_name, file_path, size, file_id):
    content = _read_file_bytes(spark, file_name, file_path, size, JSON_MAX_FILE_BYTES, "JSON")
    columns, rows = _parse_json(content)
    return _frame_from_records(spark, columns, rows, file_id, "JSON")


def _load_file(spark, file_name, file_path, size, file_id):
    """확장자로 리더를 고르고, record_id 임시 컬럼이 붙은 업무 컬럼 DataFrame과 행 수를 돌려줍니다."""
    extension = _supported_extension(file_name)
    if extension == ".xlsx":
        return _load_xlsx(spark, file_name, file_path, size, file_id)
    if extension == ".json":
        return _load_json(spark, file_name, file_path, size, file_id)
    if extension == ".csv":
        df, row_count = _load_csv(spark, file_path)
    elif extension == ".txt":
        df, row_count = _load_txt(spark, file_path)
    else:
        raise ValueError(f"지원하지 않는 파일입니다: {file_name}")
    # CSV·TXT는 파서가 돌려준 레코드 순서대로 순번을 확정한다.
    return _assign_record_ids(df, file_id), row_count


def _add_lineage_columns(df, metadata):
    """원본 컬럼을 보존하면서 시스템 lineage 컬럼을 추가합니다."""
    reserved_names = {
        f"{LINEAGE_PREFIX}{name}"
        for name in metadata
    }
    reserved_names.add(RECORD_ID_COLUMN)
    existing_names = set(df.columns)

    # 시스템 namespace를 원본 CSV가 사용하면 원본 값을 __raw_ 이름으로 보존합니다.
    for column_name in list(df.columns):
        if column_name.startswith(LINEAGE_PREFIX):
            base_name = f"__raw_{column_name}"
            raw_name = base_name
            suffix = 2
            while raw_name in existing_names or raw_name in reserved_names:
                raw_name = f"{base_name}__{suffix}"
                suffix += 1
            df = df.withColumnRenamed(column_name, raw_name)
            existing_names.remove(column_name)
            existing_names.add(raw_name)

    for name, value in metadata.items():
        df = df.withColumn(
            f"{LINEAGE_PREFIX}{name}",
            F.lit(value),
        )
    if _TMP_RECORD_ID_COLUMN in df.columns:
        df = df.withColumnRenamed(_TMP_RECORD_ID_COLUMN, RECORD_ID_COLUMN)
    return df


def _sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def _sql_identifier(value):
    return "`" + value.replace("`", "``") + "`"


def _bronze_table_identifier(table_name):
    """스키마와 테이블 이름을 각각 인용해 `schema`.`table` 식별자를 만듭니다."""
    return f"{_sql_identifier(BRONZE_SCHEMA)}.{_sql_identifier(table_name)}"


def ingest_batch_files(
    spark,
    notebookutils,
    customer_name,
    customer_id,
    ingest_date,
    batch_id,
    pipeline_run_id,
    files,
):
    """선택한 Landing 배치의 파일(CSV·TXT·XLSX·JSON)을 파일별 Bronze Delta 테이블로 적재합니다."""
    _validate_parameters(customer_name, customer_id, ingest_date, batch_id)
    batch_path = _batch_path(customer_name, customer_id, ingest_date, batch_id)
    landing_files = _list_landing_files(notebookutils, batch_path)
    file_ids = _parse_file_ids(files, [name for name, _path, _size in landing_files])

    # 모든 파일을 먼저 읽고 검증해 잘못된 파일이 있으면 테이블 변경 전에 중단합니다.
    # 반려된 파일은 첫 오류에서 멈추지 않고 모아서 한 번에 보고합니다.
    prepared = []
    rejected = []
    for original_file_name, file_path, file_size in landing_files:
        file_id = file_ids[original_file_name]
        try:
            df, row_count = _load_file(spark, original_file_name, file_path, file_size, file_id)
        except ValueError as exc:
            rejected.append(f"{original_file_name}: {exc}")
            continue
        target_table = f"{BRONZE_TABLE_PREFIX}file_{file_id.replace('-', '')}"
        df = _add_lineage_columns(
            df,
            {
                "file_id": file_id,
                "source_file_name": original_file_name,
                "customer_name": customer_name,
                "customer_id": customer_id,
                "ingest_date": ingest_date,
                "batch_id": batch_id,
            },
        )
        prepared.append((target_table, original_file_name, file_path, df, row_count))

    if rejected:
        raise ValueError(
            f"반려된 파일이 있어 Bronze 적재를 중단합니다({len(rejected)}개, 테이블 변경 없음): "
            + " | ".join(rejected)
        )

    # Bronze 테이블은 항상 dbo 스키마에 저장한다(dbo는 Lakehouse 기본 스키마라 생성하지 않는다).
    current_tables = {item[0] for item in prepared}
    for target_table, original_file_name, file_path, df, row_count in prepared:
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(_bronze_table_identifier(target_table))
        )
        print(
            f"[Bronze 적재 완료] {file_path} -> {BRONZE_SCHEMA}.{target_table} "
            f"(file={original_file_name}, rows={row_count:,}, batch_id={batch_id})"
        )

    # 이 배치에서 Landing 파일이 사라진 경우, 이전 실행의 해당 파일 행을 지웁니다.
    for table in spark.catalog.listTables(BRONZE_SCHEMA):
        if (not table.name.startswith(f"{BRONZE_TABLE_PREFIX}file_")
                or table.name in current_tables):
            continue

        columns = spark.table(_bronze_table_identifier(table.name)).columns
        batch_column = f"{LINEAGE_PREFIX}batch_id"
        file_id_column = f"{LINEAGE_PREFIX}file_id"
        if batch_column not in columns or file_id_column not in columns:
            continue

        spark.sql(
            f"DELETE FROM {_bronze_table_identifier(table.name)} "
            f"WHERE {_sql_identifier(batch_column)} = {_sql_literal(batch_id)}"
        )

    print(
        "[Bronze 배치 완료] "
        f"customer_name={customer_name}, customer_id={customer_id}, "
        f"ingest_date={ingest_date}, batch_id={batch_id}, "
        f"pipeline_run_id={pipeline_run_id}, files={len(prepared)}"
    )
    return [
        {
            "file_id": file_ids[original_file_name],
            "table": f"{BRONZE_SCHEMA}.{target}",
            "file_name": original_file_name,
            "path": path,
            "rows": rows,
        }
        for target, original_file_name, path, _df, rows in prepared
    ]


# 이전 이름과의 호환(노트북·테스트가 이 이름을 import할 수 있다).
ingest_batch_csvs = ingest_batch_files
