FROM nginx:1.30.6-alpine
RUN apk add --no-cache iproute2
ENTRYPOINT ["tc"]
