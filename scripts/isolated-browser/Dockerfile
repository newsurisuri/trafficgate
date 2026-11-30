FROM node:24-bookworm
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends openjdk-17-jdk-headless chromium ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 12001 tgtest
RUN printf '%s\n' '#!/bin/sh' 'exec /usr/bin/chromium --no-sandbox --disable-dev-shm-usage "$@"' > /usr/local/bin/tg5-chromium && chmod 0755 /usr/local/bin/tg5-chromium
COPY --chown=tgtest:tgtest project /work
USER 12001:12001
ENV HOME=/home/tgtest TMPDIR=/tmp GRADLE_USER_HOME=/home/tgtest/.gradle CLOUDFLARE_CF_FETCH_ENABLED=false WRANGLER_SEND_METRICS=false
WORKDIR /work/integrations/freetour-local
RUN npm run install:ci && npm run build
WORKDIR /work
RUN ./gradlew --no-daemon testClasses bootJar && ./gradlew --no-daemon test --tests '*BrowserIsolationGuardTest'
CMD ["sleep", "infinity"]
