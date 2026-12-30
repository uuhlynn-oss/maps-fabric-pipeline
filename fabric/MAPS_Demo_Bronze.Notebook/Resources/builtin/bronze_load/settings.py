# Project
PROJECT_NAME = "maps"

# Fabric Lakehouse
LAKEHOUSE_NAME = "LH_MAPS_Bronze"

# 원본 파일이 있는 Lakehouse 경로
LANDING_BASE_PATH = "Files/landing"

# Bronze 테이블 저장 스키마: LH_MAPS_Bronze.dbo (기본 스키마에 의존하지 않고 명시한다)
BRONZE_SCHEMA = "dbo"

# 브론즈 테이블명 규칙: bronze_file_{file_id}
BRONZE_TABLE_PREFIX = "bronze_"

# 이후 데이터 품질·프로파일링 결과 저장 경로
DQ_OUTPUT_BASE_PATH = "Files/dq"
PROFILING_OUTPUT_BASE_PATH = "Files/profiling"

# 지원 확장자(소문자 비교). 확장자가 읽기 방식을 정한다. ZIP 등 그 외 형식은 후속 범위다.
SUPPORTED_EXTENSIONS = (".csv", ".txt", ".xlsx", ".json")

# TXT: 첫 행 헤더, 탭 구분, UTF-8 고정. 구분자 자동 감지와 files 옵션은 후속 범위다.
TXT_DELIMITER = "\t"

# XLSX·JSON은 드라이버 메모리에서 파싱하므로 파일 크기·행·셀 한도를 둔다(잠정값).
# 근거: 저장소에는 실제 업로드 샘플이 없고 기존 크기 설정은 타입 추론 샘플 상한(10,000행)뿐이다.
# 따라서 드라이버에서 안전하게 처리할 수 있는 상한을 보수적으로 잡았다. 셀 5,000,000개는 파이썬 객체와
# createDataFrame 직렬화를 합쳐 드라이버 메모리 1~2GB 안팎으로 어림한 값이다. 실제 Fabric 풀과 운영 파일로
# 확인한 뒤 조정한다. 한도를 넘으면 파일을 반려하고(배치 실패) 아무 Bronze 테이블도 바꾸지 않는다.
_MIB = 1024 * 1024
XLSX_MAX_FILE_BYTES = 50 * _MIB
XLSX_MAX_UNCOMPRESSED_BYTES = 500 * _MIB  # zip 압축 해제 총량(압축 폭탄 방지)
XLSX_MAX_ROWS = 500_000  # 데이터 행(헤더 제외, 빈 행 제외)
XLSX_MAX_CELLS = 5_000_000  # 헤더 폭 × 데이터 행
JSON_MAX_FILE_BYTES = 50 * _MIB
JSON_MAX_RECORDS = 500_000
JSON_MAX_CELLS = 5_000_000  # 컬럼 수 × 레코드 수
