#include "common.hpp"
#include <httplib.h>
#include <iostream>
#include <string>

namespace {

httplib::Headers forward_headers(const httplib::Request& req) {
    httplib::Headers headers;
    if (req.has_header("X-User-Id")) {
        headers.emplace("X-User-Id", req.get_header_value("X-User-Id"));
    }
    if (req.has_header("Idempotency-Key")) {
        headers.emplace("Idempotency-Key", req.get_header_value("Idempotency-Key"));
    }
    return headers;
}

void proxy_response(const httplib::Result& res, httplib::Response& out) {
    if (!res) {
        out.status = 502;
        out.set_content(R"({"error":"upstream unavailable"})", "application/json");
        return;
    }
    out.status = res->status;
    out.set_content(res->body, "application/json");
}

} // namespace

int main() {
    const int port = std::stoi(vyshmarket::get_env("PORT", "8080"));
    const std::string orders_url = vyshmarket::get_env("ORDERS_SERVICE_URL", "http://orders-service:8081");
    const std::string payments_url = vyshmarket::get_env("PAYMENTS_SERVICE_URL", "http://payments-service:8082");

    httplib::Server svr;

    svr.Get("/health", [](const httplib::Request&, httplib::Response& res) {
        res.set_content(R"({"status":"ok","service":"api-gateway"})", "application/json");
    });

    // Payments routes
    svr.Post("/api/accounts", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(payments_url);
        proxy_response(cli.Post("/accounts", forward_headers(req), req.body, "application/json"), res);
    });

    svr.Post("/api/accounts/deposit", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(payments_url);
        proxy_response(cli.Post("/accounts/deposit", forward_headers(req), req.body, "application/json"), res);
    });

    svr.Get("/api/accounts/balance", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(payments_url);
        proxy_response(cli.Get("/accounts/balance", forward_headers(req)), res);
    });

    // Orders routes
    svr.Post("/api/orders", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(orders_url);
        proxy_response(cli.Post("/orders", forward_headers(req), req.body, "application/json"), res);
    });

    svr.Get("/api/orders", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(orders_url);
        proxy_response(cli.Get("/orders", forward_headers(req)), res);
    });

    svr.Get(R"(/api/orders/([a-zA-Z0-9\-]+))", [&](const httplib::Request& req, httplib::Response& res) {
        httplib::Client cli(orders_url);
        const std::string path = "/orders/" + req.matches[1].str();
        proxy_response(cli.Get(path, forward_headers(req)), res);
    });

    std::cout << "API Gateway listening on :" << port << std::endl;
    svr.listen("0.0.0.0", port);
    return 0;
}
