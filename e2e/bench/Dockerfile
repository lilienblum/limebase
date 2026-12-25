# The publisher supplies only prebuilt files. Never run code from the PR here.
FROM rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c AS storage
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd
COPY --from=storage /lib/ld-musl-x86_64.so.1 /lib/
COPY --from=storage /bin/busybox /usr/bin/
COPY --from=storage /usr/bin/rustfs /usr/bin/
COPY --from=storage /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --chmod=755 bun /usr/bin/
WORKDIR /app
COPY --chmod=755 limebase target/release/
COPY --chmod=755 replica_reads target/release/examples/
COPY primary.js e2e/bench/
# A minimal guest can start with loopback down. All traffic stays inside the VM.
ENTRYPOINT ["/bin/sh", "-ec", "busybox ip addr show dev lo | grep -q 'inet 127.0.0.1/' || busybox ip link set lo up; exec bun e2e/bench/primary.js --bencher > trials.csv"]
