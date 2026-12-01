FROM nginx:1.30.6-alpine
RUN apk add --no-cache iproute2 iptables python3
COPY live_udp_proxy.py /proxy.py
ENTRYPOINT ["python3", "/proxy.py"]
