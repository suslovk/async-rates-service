FROM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /out/async-rates ./cmd/async-rates

FROM alpine:3.20
RUN apk add --no-cache ca-certificates \
    && addgroup -S app \
    && adduser -S -G app app
WORKDIR /app
COPY --from=build /out/async-rates /app/async-rates

USER app
EXPOSE 12500
ENTRYPOINT ["/app/async-rates"]
CMD ["serve"]
