"""이전 업로드 기록의 미처리 상태를 확인하기 위한 WAL 형식."""

import struct

HEADER = struct.Struct("<IIQB")  # 길이, CRC32, 순번, 레코드 종류
KIND_SEGMENT_REF = 1
SEGMENT_SUFFIX = ".seg"
COMMIT_FILE = "COMMIT"
