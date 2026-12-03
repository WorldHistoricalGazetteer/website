# WHG Workbench real-time collaboration server (Hocuspocus). Built on the host via the compose
# `build:` directive (same pattern as the commented `embeddings` service) — no registry push needed.
# Node 24 LTS (supported to April 2028). Dependencies come from package-lock.json only, so a
# rebuild gets exactly what was tested; to update them, change the lockfile and commit it.
FROM node:24-alpine

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund

COPY server.js ./

ENV NODE_ENV=production
# Container listens on HOCUSPOCUS_PORT (from .env); nginx proxies wss://<host>/collab/ to it.
CMD ["node", "server.js"]
