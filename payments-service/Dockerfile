FROM ubuntu:24.04 AS builder
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make pkg-config ca-certificates \
    libcpp-httplib-dev nlohmann-json3-dev libpqxx-dev librabbitmq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY common ./common
COPY payments-service ./payments-service
RUN cmake -S payments-service -B payments-service/build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build payments-service/build -j

FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libcpp-httplib0.14 libpqxx-7.8t64 librabbitmq4 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/payments-service/build/payments_service /usr/local/bin/payments_service
EXPOSE 8082
CMD ["payments_service"]
