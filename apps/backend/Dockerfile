FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
# TAGS=failpoint builds the crash-test binary that the demo uses. Leave it empty for real deployments.
ARG TAGS=""
# -p limits memory use on small machines.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -p 4 -trimpath -tags "$TAGS" -ldflags "-s -w" -o /out/ ./cmd/durable ./cmd/loadtest

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS loadtest
COPY --from=build /out/loadtest /loadtest
ENTRYPOINT ["/loadtest"]

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/durable /durable
ENTRYPOINT ["/durable"]
