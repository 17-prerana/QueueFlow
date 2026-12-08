FROM node:22-bookworm-slim AS build

WORKDIR /app

COPY package*.json tsconfig*.json ./
RUN npm ci

COPY server.ts ./
RUN npm run build

FROM node:22-bookworm-slim AS runtime

ENV NODE_ENV=production
WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY --from=build /app/dist ./dist
COPY migrations ./migrations
COPY docker-entrypoint.sh ./docker-entrypoint.sh
RUN chmod +x ./docker-entrypoint.sh && chown -R node:node /app

USER node
ENTRYPOINT ["/app/docker-entrypoint.sh"]
