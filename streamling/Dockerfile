# ---- fetch: download the prebuilt linux/x86_64 binary from GitHub releases ----
FROM alpine:3.21 AS fetch

ARG STREAMLING_VERSION=0.3.0

RUN apk add --no-cache curl tar \
    && curl -fsSL -o /tmp/streamling.tar.gz \
        "https://github.com/goldsky-io/streamling/releases/download/v${STREAMLING_VERSION}/streamling-linux-x86_64.tar.gz" \
    && tar -xzf /tmp/streamling.tar.gz -C /usr/local/bin streamling \
    && chmod +x /usr/local/bin/streamling

# ---- runtime ----
FROM gcr.io/distroless/cc:latest

COPY --from=fetch /usr/local/bin/streamling /usr/local/bin/streamling

WORKDIR /opt/streamling

# distroless nonroot user
USER 65532:65532

ENTRYPOINT ["/usr/local/bin/streamling"]
