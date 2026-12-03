FROM scratch
ARG TARGETARCH
COPY dist/${TARGETARCH}/nabedra-monitor /nabedra-monitor
ENV NABEDRA_MONITOR_STATE=/var/lib/nabedra-monitor
USER 65532:65532
ENTRYPOINT ["/nabedra-monitor"]
CMD ["run", "--config", "/config/config.json"]
