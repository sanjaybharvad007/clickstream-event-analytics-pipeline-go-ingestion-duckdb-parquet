# NOT BUILT in the environment this project was developed in (no Docker daemon there). See README, "What was not run".
FROM golang:1.22 AS build
WORKDIR /src
COPY go.mod ./
COPY ingest ./ingest
COPY simulate ./simulate
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -o /out/ingestd ./cmd/ingestd && CGO_ENABLED=0 go build -o /out/loadgen ./cmd/loadgen

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/ingestd /out/loadgen /usr/local/bin/
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ingestd", "-addr", "0.0.0.0:8080", "-dir", "/data/raw"]
