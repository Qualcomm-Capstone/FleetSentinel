"""gRPC 재생기와 이전 업로드 검사기가 공유하는 WAL 형식."""

import struct

HEADER = struct.Struct("<IIQB")  # 길이, CRC32, 순번, 레코드 종류
KIND_SEGMENT_REF = 1
SEGMENT_SUFFIX = ".seg"
COMMIT_FILE = "COMMIT"
