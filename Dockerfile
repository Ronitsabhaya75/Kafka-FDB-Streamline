FROM --platform=linux/amd64 ubuntu:24.04

# Development/CI fixture (not a production image). FoundationDB 8.0.1+ includes
# #14351 (backported in #14373); see docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum.
ARG FDB_VERSION=8.0.1
ARG FDB_RELEASE_URL=https://github.com/apple/foundationdb/releases/download/${FDB_VERSION}
ARG FDBSERVER_SHA256=5ca7388ad5c068bc7477c522fb8e29d22f29f3adc9292c60191d15d368103125
ARG FDBCLI_SHA256=50b9386005c17b1b16b84121af11e5c4c55e520be1e6c0681a294e59dd36ac64
ARG LIBFDB_C_SHA256=3934e236a33297c8d3a6b7cf3768c96c79df32c7303b459b48fd9183fe85f8fd

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl ca-certificates \
    python3 python3-pip python3-venv \
    libssl3t64 liblz4-1 zlib1g \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /var/lib/foundationdb/data \
    /var/log/foundationdb \
    /etc/foundationdb

# Download prebuilt FoundationDB 8.0.1 x86_64 binaries and client library
RUN curl -fsSL -o /usr/local/bin/fdbserver "${FDB_RELEASE_URL}/fdbserver.x86_64" && \
    curl -fsSL -o /usr/local/bin/fdbcli "${FDB_RELEASE_URL}/fdbcli.x86_64" && \
    curl -fsSL -o /usr/local/lib/libfdb_c.so "${FDB_RELEASE_URL}/libfdb_c.x86_64.so" && \
    printf '%s  %s\n' \
      "$FDBSERVER_SHA256" /usr/local/bin/fdbserver \
      "$FDBCLI_SHA256" /usr/local/bin/fdbcli \
      "$LIBFDB_C_SHA256" /usr/local/lib/libfdb_c.so \
      | sha256sum -c - && \
    chmod +x /usr/local/bin/fdbserver /usr/local/bin/fdbcli && \
    ldconfig


RUN pip3 install --break-system-packages --no-cache-dir foundationdb==${FDB_VERSION}

ENV FDB_CLUSTER_FILE=/etc/foundationdb/fdb.cluster
ENV LD_LIBRARY_PATH=/usr/local/lib

COPY <<'EOF' /usr/local/bin/start-fdb.sh
#!/bin/bash
set -e

if [ ! -f "$FDB_CLUSTER_FILE" ] || [ ! -s "$FDB_CLUSTER_FILE" ]; then
    echo "${FDB_CLUSTER_STRING:-docker:docker@127.0.0.1:4500}" > "$FDB_CLUSTER_FILE"
fi

echo "Starting fdbserver in auto-restart loop..."
(
  while true; do
    fdbserver \
      -p auto:4500 \
      -C /etc/foundationdb/fdb.cluster \
      -d /var/lib/foundationdb/data \
      -L /var/log/foundationdb \
      --knob_enable_native_cdc=1 || true
    echo "fdbserver exited. Restarting in 1s..."
    sleep 1
  done
) &

sleep 2

fdbcli --exec "configure new single memory ; status" 2>/dev/null || true

echo ""
echo "============================================"
echo "  FDB 8.0 + CDC ready!"
echo "  Python:  import fdb; fdb.api_version(800)"
echo "  CLI:     fdbcli"
echo "============================================"
echo ""

exec "$@"
EOF
RUN chmod +x /usr/local/bin/start-fdb.sh && \
    echo 'export PS1="\[\e[1;36m\]🐳 [fdb-dev]\[\e[m\] \[\e[1;34m\]\w\[\e[m\] \[\e[1;32m\]#\[\e[m\] "' >> /etc/bash.bashrc && \
    echo 'export PS1="\[\e[1;36m\]🐳 [fdb-dev]\[\e[m\] \[\e[1;34m\]\w\[\e[m\] \[\e[1;32m\]#\[\e[m\] "' >> /root/.bashrc

WORKDIR /workspace

EXPOSE 4500

ENTRYPOINT ["/usr/local/bin/start-fdb.sh"]
CMD ["sleep", "infinity"]
