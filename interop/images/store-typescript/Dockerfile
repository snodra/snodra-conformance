# syntax=docker/dockerfile:1
# The TypeScript store-interop probe (examples/store-interop) and the level-2 subset's one-shot
# RabbitMQ topology init. The source arrives as the named build context `tssrc`
# (compose.level2.yaml): the branch, tag or commit of https://github.com/snodra/snodra-messaging-ts,
# or a local checkout (TS_SRC). Base images are pinned by digest so the image is the same everywhere.
FROM node:24-bookworm-slim@sha256:f3690d9da7fcdea20facb2f14f08cbd0f6e442164d8b4bae44f11e850597b48f AS build
WORKDIR /src
# Only what the workspace build reads: the manifests, the six packages and the example. The probe
# imports the add-ons by their workspace names, so their `dist` must exist before its `tsc` runs.
COPY --from=tssrc package.json package-lock.json ./
COPY --from=tssrc scripts ./scripts
COPY --from=tssrc packages ./packages
COPY --from=tssrc examples/store-interop ./examples/store-interop
RUN --mount=type=cache,target=/root/.npm \
    npm ci --no-audit --no-fund
RUN npx tsc -p packages/snodra-messaging \
    && npx tsc -p packages/snodra-messaging-observability \
    && npx tsc -p packages/snodra-messaging-kafka \
    && npx tsc -p packages/snodra-messaging-sql \
    && node scripts/copy-sql-schema.mjs \
    && npx tsc -p packages/snodra-messaging-mongo \
    && npx tsc -p packages/snodra-messaging-rabbitmq \
    && npx tsc -p examples/store-interop

FROM node:24-bookworm-slim@sha256:f3690d9da7fcdea20facb2f14f08cbd0f6e442164d8b4bae44f11e850597b48f AS runtime
ENV NODE_ENV=production
WORKDIR /src
COPY --from=build /src/node_modules ./node_modules
COPY --from=build /src/packages ./packages
COPY --from=build /src/examples/store-interop/dist ./examples/store-interop/dist
COPY --from=build /src/examples/store-interop/schemas ./examples/store-interop/schemas
COPY --from=build /src/examples/store-interop/package.json ./examples/store-interop/package.json
WORKDIR /src/examples/store-interop
ENTRYPOINT ["node", "dist/main.js"]
