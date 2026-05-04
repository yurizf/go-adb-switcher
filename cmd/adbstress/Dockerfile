# Stress client image.
#
# Built from the repo root (so the build context covers go.mod / cmd / internal):
#   docker build -f cmd/adbstress/Dockerfile -t adbstress:dev .

FROM golang:1.22-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux \
    go build -trimpath -ldflags='-s -w' \
        -o /out/adbstress ./cmd/adbstress

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/adbstress /adbstress

USER nonroot:nonroot
EXPOSE 9000
ENTRYPOINT ["/adbstress"]
CMD ["--config", "/etc/adbstress/config.yaml"]
