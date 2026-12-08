# syntax=docker/dockerfile:1
# The lab's ops helper (compose only): the docker CLI and compose plugin, plus
# python for ops.py, tc and iptables for network faults. Never part of the published lab image.
FROM docker:27-cli@sha256:851f91d241214e7c6db86513b270d58776379aacc5eb9c4a87e5b47115e3065c
RUN apk add --no-cache python3 iproute2-tc iptables
COPY ops.py /ops.py
ENTRYPOINT ["python3", "/ops.py"]
