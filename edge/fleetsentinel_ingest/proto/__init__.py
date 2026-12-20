"""contracts/proto/ingest.proto 에서 생성된 스텁.

재생성:
    python -m grpc_tools.protoc -I ../contracts/proto \
      --python_out=fleetsentinel_ingest/proto --grpc_python_out=../simulation/grpc_replay \
      --pyi_out=fleetsentinel_ingest/proto ../contracts/proto/ingest.proto

생성 후 ingest_pb2_grpc.py 의 `import ingest_pb2` 를 `from fleetsentinel_ingest.proto import ingest_pb2` 로 고쳐야 한다.
"""
