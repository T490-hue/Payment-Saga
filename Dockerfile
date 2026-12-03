# One Dockerfile for all four services:  docker build --build-arg SERVICE=wallet .
FROM golang:1.22-alpine AS build
ARG SERVICE
WORKDIR /src
COPY . .
# Resolves go.sum on first build. Commit go.sum after running `go mod tidy` locally
# so builds are reproducible.
RUN go mod tidy && CGO_ENABLED=0 go build -o /out/app ./cmd/${SERVICE}

FROM alpine:3.20
RUN adduser -D -u 10001 app
COPY --from=build /out/app /app
USER app
ENTRYPOINT ["/app"]
