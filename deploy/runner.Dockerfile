# Source/build preparation only. No image build or pull performed.
# Build .work/runner-linux with Go 1.26.1, CGO_ENABLED=0 GOOS=linux GOARCH=amd64:
# go build -trimpath -buildvcs=false -o .work/runner-linux ./cmd/runner
# scratch has no mutable registry image or package-manager inputs.
FROM scratch
COPY .work/runner-linux /runner
ENTRYPOINT ["/runner"]
# An approved language application image must copy /runner from a separately
# digest-pinned published artifact, supply its approved argv and /work, and mount
# /control privately. This base alone intentionally contains no user program.
