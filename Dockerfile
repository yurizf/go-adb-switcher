# Switcher daemon image.
#
# Built from the repo root:
#   docker build -t adbswitcher:dev .
#
# Or via docker-compose.yaml at the repo root.

FROM golang:1.22-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags='-s -w' \
        -o /out/adbswitcher ./cmd/adbswitcher \
 && CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags='-s -w' \
        -o /out/adbctl ./cmd/adbctl

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/adbswitcher /adbswitcher
COPY --from=build /out/adbctl     /adbctl

USER nonroot:nonroot
EXPOSE 8080 8081
ENTRYPOINT ["/adbswitcher"]
CMD ["--config", "/etc/adbswitcher/config.yaml"]
