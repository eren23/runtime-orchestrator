# Builtin BuildKit Dockerfile frontend; no mutable external #syntax image.
# Exact BuildKit acquisition pin is in pins.json. No builds performed locally.
FROM docker.io/library/node@sha256:52d70d606181ef3b3c2137a190196a8c452e0358e6d0971573d0e59135ada9fc AS console
WORKDIR /src/console
COPY console/package.json console/package-lock.json ./
COPY .acquired/npm /acquired/npm
RUN --network=none npm ci --offline --ignore-scripts --cache /acquired/npm
COPY console/ ./
RUN --network=none npm run build
FROM docker.io/library/golang@sha256:09fb8a652cf7a990b714c46a9f0f5fd2d5bc2222d995166b91907c1c05b7d0e8 AS go
WORKDIR /src
COPY go.mod go.sum ./
COPY .acquired/goproxy /acquired/goproxy
RUN --network=none GOPROXY=file:///acquired/goproxy GOSUMDB=off go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN --network=none CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false -o /out/orchestrator ./cmd/orchestrator
RUN --network=none CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false -o /out/runner ./cmd/runner
FROM gcr.io/distroless/static-debian13@sha256:433bb346cd0b6b8346462f879adaa4ac0fbb463a72901b46736ede4aeca3dadc AS control
COPY --from=go /out/orchestrator /orchestrator
USER 65532:65532
ENTRYPOINT ["/orchestrator"]
FROM docker.io/library/python@sha256:7dff173021016c8829ae58d5ce112ffc388073ebe67f351aeb6ba2909e35f847 AS smoke-runner
COPY --from=go /out/runner /runner
COPY deploy/smoke_program.py /app/smoke_program.py
USER 0:0
ENTRYPOINT ["/runner"]
# Trusted root launcher only; child config UID/GID65532, argv
# ["/usr/local/bin/python3","-I","-B","/app/smoke_program.py"].
