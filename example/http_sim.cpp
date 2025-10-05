#include "observe/observe.hpp"
#include <atomic>
#include <chrono>
#include <thread>
#include <sstream>
#include <map>


struct HttpRequest : observe::EventTag<"http_request"> {
    std::string method = "GET";
    std::string path = "/";
    std::string version = "HTTP/1.1";
    std::map<std::string, std::string> headers;
    std::string body;

    std::string to_string() const {
        std::ostringstream oss;
        oss << method << " " << path << " " << version << "\r\n";
        for (const auto& [key, value] : headers) {
            oss << key << ": " << value << "\r\n";
        }
        oss << "\r\n" << body;
        return oss.str();
    }
};

struct HttpResponse : observe::EventTag<"http_response"> {
    std::string version = "HTTP/1.1";
    int status_code = 200;
    std::string reason_phrase = "OK";
    std::map<std::string, std::string> headers;
    std::string body;

    std::string to_string() const {
        std::ostringstream oss;
        oss << version << " " << status_code << " " << reason_phrase << "\r\n";
        for (const auto& [key, value] : headers) {
            oss << key << ": " << value << "\r\n";
        }
        oss << "\r\n" << body;
        return oss.str();
    }
};

struct HttpClose : observe::EventTag<"http_close"> {};

using HttpEventBase = observe::EventBase<HttpRequest, HttpResponse, HttpClose>;
using Publisher = observe::Publisher<HttpEventBase>;
using Dispatcher = observe::Dispatcher<HttpEventBase>;
using AsyncSub = observe::SubscriberAsyncBase<HttpEventBase>;

enum class HttpState { Idle, RequestSent, ResponseReceived, Closed };

struct HttpClient : AsyncSub {
    Publisher* pub;
    std::atomic<HttpState> state{HttpState::Idle};
    std::string client_id;

    explicit HttpClient(std::string name, Publisher* p)
        : AsyncSub(std::move(name), observe::LaunchType::now),
          pub(p),
          client_id(this->name()) {}
};

struct HttpServer : AsyncSub {
    Publisher* pub;
    std::atomic<HttpState> state{HttpState::Idle};
    std::string server_name = "SimpleHttpServer/1.0";

    explicit HttpServer(std::string name, Publisher* p)
        : AsyncSub(std::move(name), observe::LaunchType::now), pub(p) {}
};

int main() {
    using namespace observe;

    auto disp = MakeSharedDispatcher<HttpEventBase>("http-bus");

    auto clientPub = MakeSharedPublisher<HttpEventBase>("client");
    auto serverPub = MakeSharedPublisher<HttpEventBase>("server");

    HttpClient clientSub{"client-sub", clientPub.get()};
    HttpServer serverSub{"server-sub", serverPub.get()};

    Connect<HttpRequest>(
        *clientPub, serverSub, *disp,
        [](AsyncSub* self_base, const std::string& from,
           const HttpRequest& request) {
            auto* self = static_cast<HttpServer*>(self_base);
            std::cout << "\n[server] Received HTTP request from " << from
                      << ":\n";
            std::cout << request.to_string() << "\n";

            HttpResponse response;
            response.headers["Server"] = self->server_name;
            response.headers["Content-Type"] = "text/html; charset=UTF-8";
            response.headers["Connection"] = "close";

            if (request.path == "/") {
                response.body = R"(<!DOCTYPE html>
<html>
<head><title>Welcome</title></head>
<body><h1>Hello, World!</h1><p>Welcome to the simple HTTP server.</p></body>
</html>)";
            } else if (request.path == "/api/status") {
                response.headers["Content-Type"] = "application/json";
                response.body =
                    R"({"status": "ok", "server": "SimpleHttpServer/1.0"})";
            } else {
                response.status_code = 404;
                response.reason_phrase = "Not Found";
                response.body = R"(<!DOCTYPE html>
<html>
<head><title>404 Not Found</title></head>
<body><h1>404 - Page Not Found</h1></body>
</html>)";
            }

            response.headers["Content-Length"] =
                std::to_string(response.body.length());

            std::cout << "[server] Sending HTTP response:\n";
            std::cout << response.to_string() << "\n";

            self->pub->publish(HttpEventBase{response});
        });

    Connect<HttpResponse>(
        *serverPub, clientSub, *disp,
        [](AsyncSub* self_base, const std::string& from,
           const HttpResponse& response) {
            auto* self = static_cast<HttpClient*>(self_base);
            std::cout << "\n[client] Received HTTP response from " << from
                      << ":\n";
            std::cout << response.to_string() << "\n";

            self->state = HttpState::ResponseReceived;

            if (response.headers.find("Connection") != response.headers.end() &&
                response.headers.at("Connection") == "close") {
                std::cout << "[client] Server requested connection close\n";
                self->pub->publish(HttpEventBase{HttpClose{}});
                self->state = HttpState::Closed;
            }
        });

    Connect<HttpClose>(
        *clientPub, serverSub, *disp,
        [](AsyncSub* self_base, const std::string& from, const HttpClose&) {
            auto* self = static_cast<HttpServer*>(self_base);
            std::cout << "\n[server] Connection closed by " << from << "\n";
            self->state = HttpState::Closed;
        });

    std::cout << "\n=== HTTP 1.1 simulation start ===\n";

    HttpRequest request1;
    request1.method = "GET";
    request1.path = "/";
    request1.headers["Host"] = "localhost:8080";
    request1.headers["User-Agent"] = "SimpleHttpClient/1.0";
    request1.headers["Accept"] = "text/html,application/json,*/*";
    request1.headers["Connection"] = "close";

    std::cout << "[client] Sending HTTP request:\n";
    std::cout << request1.to_string() << "\n";

    clientSub.state = HttpState::RequestSent;
    clientPub->publish(HttpEventBase{request1});

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    clientSub.state = HttpState::Idle;

    HttpRequest request2;
    request2.method = "GET";
    request2.path = "/api/status";
    request2.headers["Host"] = "localhost:8080";
    request2.headers["User-Agent"] = "SimpleHttpClient/1.0";
    request2.headers["Accept"] = "application/json";
    request2.headers["Connection"] = "close";

    std::cout << "\n[client] Sending second HTTP request:\n";
    std::cout << request2.to_string() << "\n";

    clientSub.state = HttpState::RequestSent;
    clientPub->publish(HttpEventBase{request2});

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    clientSub.state = HttpState::Idle;

    HttpRequest request3;
    request3.method = "GET";
    request3.path = "/nonexistent";
    request3.headers["Host"] = "localhost:8080";
    request3.headers["User-Agent"] = "SimpleHttpClient/1.0";
    request3.headers["Accept"] = "text/html";
    request3.headers["Connection"] = "close";

    std::cout << "\n[client] Sending third HTTP request (should get 404):\n";
    std::cout << request3.to_string() << "\n";

    clientSub.state = HttpState::RequestSent;
    clientPub->publish(HttpEventBase{request3});

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    disp->stop();
}