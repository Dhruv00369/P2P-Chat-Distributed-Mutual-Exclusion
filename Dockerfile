FROM debian:bookworm-slim AS build
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Makefile socket_programming.c ./
RUN make

FROM debian:bookworm-slim
WORKDIR /app
COPY --from=build /src/socket_programming ./
RUN chown 65534:65534 /app
USER 65534:65534
CMD ["/app/socket_programming"]
