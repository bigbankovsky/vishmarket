FROM ubuntu:24.04 AS builder
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make pkg-config ca-certificates libcpp-httplib-dev nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY common ./common
COPY api-gateway ./api-gateway
RUN cmake -S api-gateway -B api-gateway/build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build api-gateway/build -j

FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libcpp-httplib0.14 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/api-gateway/build/api_gateway /usr/local/bin/api_gateway
EXPOSE 8080
CMD ["api_gateway"]
