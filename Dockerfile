# One image with every command; docker-compose.yml picks which one runs.
# Go cross-compiles, so the build stage always runs on the builder's own CPU.
FROM --platform=$BUILDPLATFORM golang:1.24-bookworm AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY . .
RUN mkdir /out && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -o /out/ ./cmd/wikiload ./cmd/indexer ./cmd/searchd ./cmd/searchagg

FROM debian:bookworm-slim
COPY --from=build /out/ /usr/local/bin/
COPY wiki/testdata/fixture.xml /fixture/fixture.xml
COPY LICENSE /usr/share/doc/searchagg/LICENSE
WORKDIR /work
