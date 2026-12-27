# Official image plus the server files changed on this branch. Update OFFICIAL and the builder tag together with the base version.
ARG OFFICIAL=ghcr.io/immich-app/immich-server:v4.0.1@sha256:f77527b0defb6cb2a031913d654664096258383d80888cae77c15661b9593907
FROM ${OFFICIAL} AS official

FROM ghcr.io/immich-app/base-server-dev:202612190043@sha256:e71d7c0dd51e25069d7b295b698bd5a91156df4d917250debb42790c6c459d5b AS deps
ENV COREPACK_ENABLE_DOWNLOAD_PROMPT=0 CI=1 COREPACK_HOME=/tmp PNPM_HOME=/buildcache/pnpm-store PATH="/buildcache/pnpm-store:$PATH"
RUN npm install --global corepack@latest && corepack enable pnpm && pnpm config set store-dir "$PNPM_HOME"
WORKDIR /usr/src/app
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml .pnpmfile.cjs ./
COPY ./packages/sdk ./packages/sdk/
COPY ./packages/plugin-sdk ./packages/plugin-sdk/
COPY ./native/crates/native_core_node/package.json ./native/crates/native_core_node/package.json
COPY ./server/package.json ./server/package.json
RUN --mount=type=cache,id=pnpm,target=/buildcache/pnpm-store \
  pnpm --filter @immich/sdk --filter @immich/plugin-sdk --filter immich install --frozen-lockfile && \
  pnpm --filter @immich/sdk build && pnpm --filter @immich/plugin-sdk build
COPY --from=official /usr/src/app/server/node_modules/@immich/native-core/dist ./native/crates/native_core_node/dist

FROM deps AS build
COPY ./server ./server/
RUN pnpm --filter immich build

FROM build AS test
COPY fork/changed-files.txt ./fork/
WORKDIR /usr/src/app/server
RUN pnpm exec tsc --noEmit
RUN pnpm exec prettier --check $(sed 's#^#src/#; s#\.js\r*$#.ts#' ../fork/changed-files.txt) && pnpm exec eslint $(sed 's#^#src/#; s#\.js\r*$#.ts#' ../fork/changed-files.txt) --max-warnings 0
RUN pnpm exec vitest --config test/vitest.config.mjs --run src/services/library.service.spec.ts src/services/asset.service.spec.ts src/services/trash.service.spec.ts src/services/duplicate.service.spec.ts src/services/storage-template.service.spec.ts src/services/asset-media.service.spec.ts src/services/asset-upload.service.spec.ts src/services/metadata.service.spec.ts src/repositories/config.repository.spec.ts

# Fails the build when anything other than the files changed on this branch differs from the official server.
FROM official AS verify
COPY --from=build /usr/src/app/server/dist /tmp/dist
COPY fork/changed-files.txt /tmp/changed-files.txt
RUN cd /usr/src/app/server/dist && \
  find . -name '*.js' | sort | while read -r f; do cmp -s "$f" "/tmp/dist/$f" || echo "${f#./}"; done > /tmp/actual.txt; \
  echo "differs from official:"; cat /tmp/actual.txt; sort /tmp/changed-files.txt | tr -d '\r' | diff - /tmp/actual.txt && \
  mkdir /out && while read -r f; do mkdir -p "/out/$(dirname "$f")" && cp "/tmp/dist/$f" "/out/$f"; done < /tmp/actual.txt

FROM ${OFFICIAL}
COPY --from=verify /out/ /usr/src/app/server/dist/
