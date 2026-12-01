# Local validation only: binary built from the pinned upstream source by
# scripts/build-validation-minio.sh (official prebuilt images are unavailable).
FROM scratch
LABEL org.opencontainers.image.source="https://github.com/minio/minio" \
      org.opencontainers.image.revision="d0cada583fce88f60cb276ddfb06f5cb16820069"
COPY minio /minio
COPY LICENSE /LICENSE
EXPOSE 9000
ENTRYPOINT ["/minio"]
