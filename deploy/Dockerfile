FROM scratch
ARG TARGETARCH
COPY dist/${TARGETARCH}/nabedra-monitor /nabedra-monitor
ENV NABEDRA_MONITOR_STATE=/var/lib/nabedra-monitor
USER 65532:65532
# WORKDIR after USER creates the state directory owned by UID 65532. A new named volume
# mounted there starts as a copy of it, so the monitor can write its state with no setup.
WORKDIR /var/lib/nabedra-monitor
ENTRYPOINT ["/nabedra-monitor"]
CMD ["run", "--config", "/config/monitor.json"]
