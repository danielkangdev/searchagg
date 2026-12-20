# One image with every command; docker-compose.yml picks which one runs.
FROM golang:1.24-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/wikiload ./cmd/indexer ./cmd/searchd ./cmd/searchagg

FROM debian:bookworm-slim
COPY --from=build /out/ /usr/local/bin/
COPY wiki/testdata/fixture.xml /fixture/fixture.xml
WORKDIR /work
