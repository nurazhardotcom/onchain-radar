# chain-radar: one SBCL file, an openssl child, port 8080.
FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends sbcl openssl ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY chain-radar.lisp chain-radar-test.lisp hud.html ./

# a non-root user that can read the code and write nothing
RUN useradd --system --no-create-home --shell /usr/sbin/nologin radar
USER radar

ENV RADAR_PORT=8080 \
    RADAR_VERBOSE=0

EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD curl -fsS "http://127.0.0.1:${RADAR_PORT}/healthz" || exit 1

# --non-interactive: no debugger to hang on; the loop is the process lifetime
ENTRYPOINT ["sbcl", "--non-interactive", "--load", "chain-radar.lisp", \
            "--eval", "(radar:start-all (parse-integer (or (sb-ext:posix-getenv \"RADAR_PORT\") \"8080\")))", \
            "--eval", "(loop (sleep 3600))"]
