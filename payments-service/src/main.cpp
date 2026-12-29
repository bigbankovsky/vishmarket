#include "common.hpp"
#include <httplib.h>
#include <nlohmann/json.hpp>
#include <pqxx/pqxx>
#include <amqp.h>
#include <amqp_tcp_socket.h>
#include <atomic>
#include <chrono>
#include <iostream>
#include <thread>

using json = nlohmann::json;

namespace {

constexpr const char* EXCHANGE_ORDERS = "vyshmarket.orders";
constexpr const char* EXCHANGE_PAYMENTS = "vyshmarket.payments";
constexpr const char* QUEUE_ORDER_PAYMENTS = "payments.order.requests";

void publish_rabbitmq(const std::string& host, int port,
                      const std::string& user, const std::string& pass,
                      const std::string& routing_key, const std::string& body) {
    amqp_connection_state_t conn = amqp_new_connection();
    amqp_socket_t* socket = amqp_tcp_socket_new(conn);
    if (!socket || amqp_socket_open(socket, host.c_str(), port) != AMQP_STATUS_OK) {
        amqp_destroy_connection(conn);
        throw std::runtime_error("RabbitMQ socket open failed");
    }

    amqp_login(conn, "/", 0, 131072, 0, AMQP_SASL_METHOD_PLAIN, user.c_str(), pass.c_str());
    amqp_channel_open(conn, 1);
    amqp_exchange_declare(conn, 1, amqp_cstring_bytes(EXCHANGE_PAYMENTS),
                          amqp_cstring_bytes("topic"), 0, 1, 0, 0, amqp_empty_table);

    amqp_basic_properties_t props{};
    props._flags = AMQP_BASIC_CONTENT_TYPE_FLAG | AMQP_BASIC_DELIVERY_MODE_FLAG;
    props.content_type = amqp_cstring_bytes("application/json");
    props.delivery_mode = 2;

    int status = amqp_basic_publish(conn, 1,
                                    amqp_cstring_bytes(EXCHANGE_PAYMENTS),
                                    amqp_cstring_bytes(routing_key.c_str()),
                                    0, 0, &props, amqp_cstring_bytes(body.c_str()));

    amqp_channel_close(conn, 1, AMQP_REPLY_SUCCESS);
    amqp_connection_close(conn, AMQP_REPLY_SUCCESS);
    amqp_destroy_connection(conn);

    if (status < 0) {
        throw std::runtime_error("RabbitMQ publish failed");
    }
}

void outbox_worker(std::atomic<bool>& running, const std::string& db_conn,
                   const std::string& rmq_host, int rmq_port,
                   const std::string& rmq_user, const std::string& rmq_pass) {
    while (running) {
        try {
            pqxx::connection conn(db_conn);
            pqxx::work txn(conn);
            auto rows = txn.exec(
                "SELECT event_id::text, routing_key, payload::text "
                "FROM outbox_events "
                "WHERE published = FALSE "
                "ORDER BY created_at ASC "
                "LIMIT 50 "
                "FOR UPDATE SKIP LOCKED");

            for (const auto& row : rows) {
                const std::string event_id = row[0].c_str();
                const std::string routing_key = row[1].c_str();
                const std::string payload = row[2].c_str();

                publish_rabbitmq(rmq_host, rmq_port, rmq_user, rmq_pass, routing_key, payload);

                txn.exec_params(
                    "UPDATE outbox_events SET published = TRUE, published_at = NOW() WHERE event_id = $1::uuid",
                    event_id);
            }
            txn.commit();
        } catch (const std::exception& e) {
            std::cerr << "[payments outbox] " << e.what() << std::endl;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
    }
}

void inbox_consumer_worker(std::atomic<bool>& running, const std::string& db_conn,
                           const std::string& rmq_host, int rmq_port,
                           const std::string& rmq_user, const std::string& rmq_pass) {
    while (running) {
        amqp_connection_state_t conn = nullptr;
        try {
            conn = amqp_new_connection();
            amqp_socket_t* socket = amqp_tcp_socket_new(conn);
            if (!socket || amqp_socket_open(socket, rmq_host.c_str(), rmq_port) != AMQP_STATUS_OK) {
                throw std::runtime_error("Consumer connect failed");
            }
            amqp_login(conn, "/", 0, 131072, 0, AMQP_SASL_METHOD_PLAIN,
                       rmq_user.c_str(), rmq_pass.c_str());
            amqp_channel_open(conn, 1);

            amqp_exchange_declare(conn, 1, amqp_cstring_bytes(EXCHANGE_ORDERS),
                                  amqp_cstring_bytes("topic"), 0, 1, 0, 0, amqp_empty_table);
            amqp_queue_declare(conn, 1, amqp_cstring_bytes(QUEUE_ORDER_PAYMENTS),
                               0, 1, 0, 0, amqp_empty_table);
            amqp_queue_bind(conn, 1, amqp_cstring_bytes(QUEUE_ORDER_PAYMENTS),
                            amqp_cstring_bytes(EXCHANGE_ORDERS),
                            amqp_cstring_bytes("order.created"), amqp_empty_table);

            amqp_basic_consume(conn, 1, amqp_cstring_bytes(QUEUE_ORDER_PAYMENTS),
                               amqp_empty_bytes, 0, 0, 0, amqp_empty_table);

            while (running) {
                amqp_envelope_t envelope;
                amqp_maybe_release_buffers(conn);
                timeval timeout{1, 0};
                amqp_rpc_reply_t res = amqp_consume_message(conn, &envelope, &timeout, 0);
                if (res.reply_type == AMQP_RESPONSE_NORMAL) {
                    std::string body(static_cast<const char*>(envelope.message.body.bytes),
                                     envelope.message.body.len);
                    auto msg = json::parse(body);
                    const std::string event_id = msg.at("event_id").get<std::string>();
                    const std::string order_id = msg.at("order_id").get<std::string>();
                    const std::string user_id = msg.at("user_id").get<std::string>();
                    const int64_t amount = msg.at("amount").get<int64_t>();

                    pqxx::connection db(db_conn);
                    pqxx::work txn(db);

                    auto inbox_ins = txn.exec_params(
                        "INSERT INTO inbox_messages (message_id, order_id, processed) "
                        "VALUES ($1::uuid, $2::uuid, FALSE) "
                        "ON CONFLICT (message_id) DO NOTHING RETURNING message_id",
                        event_id, order_id);

                    if (!inbox_ins.empty()) {
                        auto ledger_ins = txn.exec_params(
                            "INSERT INTO order_debit_ledger (order_id, user_id, amount, status) "
                            "VALUES ($1::uuid, $2, $3, 'FAILED') "
                            "ON CONFLICT (order_id) DO NOTHING RETURNING order_id",
                            order_id, user_id, amount);

                        std::string result_status = "CANCELLED";
                        std::string reason = "insufficient_funds_or_missing_account";

                        if (!ledger_ins.empty()) {
                            auto acc_upd = txn.exec_params(
                                "UPDATE accounts "
                                "SET balance = balance - $1, version = version + 1, updated_at = NOW() "
                                "WHERE user_id = $2 AND balance >= $1 "
                                "RETURNING balance",
                                amount, user_id);

                            if (!acc_upd.empty()) {
                                txn.exec_params(
                                    "UPDATE order_debit_ledger SET status = 'DEBITED' WHERE order_id = $1::uuid",
                                    order_id);
                                result_status = "FINISHED";
                                reason = "debited";
                            }
                        }

                        const std::string out_event_id = vyshmarket::generate_uuid_v4();
                        const std::string routing_key =
                            (result_status == "FINISHED") ? "payment.succeeded" : "payment.failed";

                        json out_payload = {
                            {"event_id", out_event_id},
                            {"order_id", order_id},
                            {"user_id", user_id},
                            {"status", result_status},
                            {"reason", reason}
                        };

                        txn.exec_params(
                            "INSERT INTO outbox_events (event_id, aggregate_id, event_type, routing_key, payload) "
                            "VALUES ($1::uuid, $2::uuid, 'PaymentResultEvent', $3, $4::jsonb)",
                            out_event_id, order_id, routing_key, out_payload.dump());

                        txn.exec_params(
                            "UPDATE inbox_messages SET processed = TRUE, result_status = $1, processed_at = NOW() "
                            "WHERE message_id = $2::uuid",
                            result_status, event_id);
                    }

                    txn.commit();
                    amqp_basic_ack(conn, 1, envelope.delivery_tag, 0);
                    amqp_destroy_envelope(&envelope);
                }
            }
            amqp_destroy_connection(conn);
        } catch (const std::exception& e) {
            if (conn) amqp_destroy_connection(conn);
            std::cerr << "[payments inbox] " << e.what() << std::endl;
            std::this_thread::sleep_for(std::chrono::seconds(2));
        }
    }
}

} // namespace

int main() {
    const int port = std::stoi(vyshmarket::get_env("PORT", "8082"));
    const std::string db_conn = vyshmarket::get_env(
        "DB_CONN", "host=localhost port=5432 dbname=payments_db user=payments_user password=payments_password");
    const std::string rmq_host = vyshmarket::get_env("RMQ_HOST", "localhost");
    const int rmq_port = std::stoi(vyshmarket::get_env("RMQ_PORT", "5672"));
    const std::string rmq_user = vyshmarket::get_env("RMQ_USER", "guest");
    const std::string rmq_pass = vyshmarket::get_env("RMQ_PASS", "guest");

    std::atomic<bool> running{true};
    std::thread outbox_t(outbox_worker, std::ref(running), db_conn, rmq_host, rmq_port, rmq_user, rmq_pass);
    std::thread consumer_t(inbox_consumer_worker, std::ref(running), db_conn, rmq_host, rmq_port, rmq_user, rmq_pass);

    httplib::Server svr;

    svr.Post("/accounts", [&](const httplib::Request& req, httplib::Response& res) {
        if (!req.has_header("X-User-Id")) {
            res.status = 400;
            res.set_content(R"({"error":"missing X-User-Id header"})", "application/json");
            return;
        }
        const std::string user_id = req.get_header_value("X-User-Id");
        pqxx::connection conn(db_conn);
        pqxx::work txn(conn);
        auto ins = txn.exec_params(
            "INSERT INTO accounts (user_id, balance, version) VALUES ($1, 0, 0) "
            "ON CONFLICT (user_id) DO NOTHING RETURNING user_id, balance",
            user_id);
        txn.commit();

        if (ins.empty()) {
            res.status = 409;
            res.set_content(R"({"error":"account already exists"})", "application/json");
            return;
        }
        res.status = 201;
        res.set_content(json{{"user_id", user_id}, {"balance", 0}}.dump(), "application/json");
    });

    svr.Post("/accounts/deposit", [&](const httplib::Request& req, httplib::Response& res) {
        try {
            if (!req.has_header("X-User-Id")) {
                res.status = 400;
                res.set_content(R"({"error":"missing X-User-Id header"})", "application/json");
                return;
            }
            const std::string user_id = req.get_header_value("X-User-Id");
            auto body = json::parse(req.body);
            const int64_t amount = body.at("amount").get<int64_t>();
            if (amount <= 0) {
                res.status = 400;
                res.set_content(R"({"error":"amount must be positive"})", "application/json");
                return;
            }

            pqxx::connection conn(db_conn);
            pqxx::work txn(conn);
            auto upd = txn.exec_params(
                "UPDATE accounts SET balance = balance + $1, version = version + 1, updated_at = NOW() "
                "WHERE user_id = $2 RETURNING balance",
                amount, user_id);
            txn.commit();

            if (upd.empty()) {
                res.status = 404;
                res.set_content(R"({"error":"account not found"})", "application/json");
                return;
            }
            res.set_content(json{{"user_id", user_id}, {"balance", upd[0][0].as<int64_t>()}}.dump(),
                            "application/json");
        } catch (const std::exception& e) {
            res.status = 400;
            res.set_content(json{{"error", e.what()}}.dump(), "application/json");
        }
    });

    svr.Get("/accounts/balance", [&](const httplib::Request& req, httplib::Response& res) {
        if (!req.has_header("X-User-Id")) {
            res.status = 400;
            res.set_content(R"({"error":"missing X-User-Id header"})", "application/json");
            return;
        }
        const std::string user_id = req.get_header_value("X-User-Id");
        pqxx::connection conn(db_conn);
        pqxx::nontransaction txn(conn);
        auto rows = txn.exec_params("SELECT balance FROM accounts WHERE user_id = $1", user_id);
        if (rows.empty()) {
            res.status = 404;
            res.set_content(R"({"error":"account not found"})", "application/json");
            return;
        }
        res.set_content(json{{"user_id", user_id}, {"balance", rows[0][0].as<int64_t>()}}.dump(),
                        "application/json");
    });

    std::cout << "Payments Service listening on :" << port << std::endl;
    svr.listen("0.0.0.0", port);

    running = false;
    outbox_t.join();
    consumer_t.join();
    return 0;
}
