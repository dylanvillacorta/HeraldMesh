FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY test/fakes/*.go ./
RUN go mod init heraldmesh-fakes && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/fakes .

FROM scratch
COPY --from=build /out/fakes /fakes
EXPOSE 443 465 587 8090
ENTRYPOINT ["/fakes"]
