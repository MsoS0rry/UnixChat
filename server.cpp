#include "socket_io.h"
#include "thread_pool.h"
#include "file_transfer.h"

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <iostream>
#include <limits>
#include <list>
#include <map>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>

constexpr std::uint64_t listener_id = 0;
constexpr std::uint64_t worker_notification_id = std::numeric_limits<std::uint64_t>::max();
constexpr std::size_t max_pending_output = 64 * 1024;
using Clock = std::chrono::steady_clock;

static bool set_nonblocking(int fd)
{
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags != -1 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

static bool would_block()
{
    return errno == EAGAIN || errno == EWOULDBLOCK;
}

struct Client {
    Client(int fd, std::uint64_t id) : fd(fd), name("user" + std::to_string(id)) {}

    int fd;
    std::string name;
    std::string input;
    std::string output;
    std::size_t bytes_sent = 0;
    bool read_open = true;
    bool processing = false;
    Clock::time_point last_seen = Clock::now();
};

class ChatServer {
public:
    ChatServer(int listener, int poller) : listener_(listener), poller_(poller) {}

    ~ChatServer()
    {
        for (const auto& entry : clients_) {
            close(entry.second.fd);
        }
        close(listener_);
        close(poller_);
    }

    ChatServer(const ChatServer&) = delete;
    ChatServer& operator=(const ChatServer&) = delete;

    int run()
    {
        if (!pool_.start()) {
            return 1;
        }
        epoll_event listener_event{};
        listener_event.events = EPOLLIN;
        listener_event.data.u64 = listener_id;
        if (epoll_ctl(poller_, EPOLL_CTL_ADD, listener_, &listener_event) == -1) {
            std::perror("epoll_ctl listener");
            return 1;
        }
        epoll_event worker_event{};
        worker_event.events = EPOLLIN;
        worker_event.data.u64 = worker_notification_id;
        if (epoll_ctl(poller_, EPOLL_CTL_ADD, pool_.notification_fd(), &worker_event) == -1) {
            std::perror("epoll_ctl worker notification");
            return 1;
        }

        std::cout << "Listening on 127.0.0.1:" << chat_port << " (epoll LT, "
                  << ThreadPool::worker_count << " workers)" << std::endl;
        constexpr int max_events = 32;
        epoll_event events[max_events];
        auto next_timeout_check = Clock::now() + std::chrono::seconds(1);
        while (true) {
            const int count = epoll_wait(poller_, events, max_events, 1000);
            if (count == -1) {
                if (errno == EINTR) {
                    continue;
                }
                std::perror("epoll_wait");
                return 1;
            }

            for (int i = 0; i < count; ++i) {
                const std::uint64_t id = events[i].data.u64;
                if (id == listener_id) {
                    if (!accept_client()) {
                        return 1;
                    }
                    continue;
                }
                if (id == worker_notification_id) {
                    if (!handle_completed()) {
                        return 1;
                    }
                    continue;
                }
                // A queued event can outlive a closed socket and its fd number.
                auto client = clients_.find(id);
                if (client != clients_.end() && !handle_client(id, client->second, events[i].events)) {
                    close_client(client);
                }
            }
            const auto now = Clock::now();
            if (now >= next_timeout_check) {
                expire_clients(now);
                next_timeout_check = now + std::chrono::seconds(1);
            }
        }
    }

private:
    using Clients = std::map<std::uint64_t, Client>;

    bool watch_client(std::uint64_t id, const Client& client, int operation = EPOLL_CTL_MOD)
    {
        epoll_event event{};
        if (client.read_open && !client.processing) {
            event.events = EPOLLIN | EPOLLRDHUP;
        }
        if (!client.output.empty()) {
            event.events |= EPOLLOUT;
        }
        event.data.u64 = id;
        if (epoll_ctl(poller_, operation, client.fd, &event) == -1) {
            std::perror("epoll_ctl client");
            return false;
        }
        return true;
    }

    void close_client(Clients::iterator client)
    {
        close(client->second.fd);
        clients_.erase(client);
    }

    void expire_clients(Clock::time_point now)
    {
        const auto timeout = std::chrono::seconds(heartbeat_timeout_seconds);
        for (auto it = clients_.begin(); it != clients_.end();) {
            auto client = it++;
            if (now - client->second.last_seen >= timeout) {
                std::cout << "Heartbeat timeout: " << client->second.name << std::endl;
                close_client(client);
            }
        }
    }

    bool accept_client()
    {
        const int fd = accept(listener_, nullptr, nullptr);
        if (fd == -1) {
            if (would_block() || errno == EINTR || errno == ECONNABORTED) {
                return true;
            }
            std::perror("accept");
            return false;
        }
        if (!set_nonblocking(fd)) {
            std::perror("fcntl client");
            close(fd);
            return true;
        }

        const std::uint64_t id = next_user_++;
        auto entry = clients_.emplace(id, Client(fd, id)).first;
        Client& client = entry->second;
        client.output = "Connected as " + client.name + "\n";
        if (!watch_client(id, client, EPOLL_CTL_ADD)) {
            close_client(entry);
        }
        return true;
    }

    bool queue_message(std::uint64_t id, Client& client, const std::string& message)
    {
        const std::size_t remaining = client.output.size() - client.bytes_sent;
        if (remaining + message.size() > max_pending_output) {
            return false;
        }
        if (client.bytes_sent != 0) {
            client.output.erase(0, client.bytes_sent);
            client.bytes_sent = 0;
        }
        client.output += message;
        return remaining != 0 || watch_client(id, client);
    }

    void broadcast(std::uint64_t sender, const std::string& message)
    {
        for (auto it = clients_.begin(); it != clients_.end();) {
            auto recipient = it++;
            if (recipient->first != sender && recipient->second.read_open &&
                !queue_message(recipient->first, recipient->second, message)) {
                close_client(recipient);
            }
        }
    }

    bool finish_input(std::uint64_t id, Client& client)
    {
        client.read_open = false;
        return !client.output.empty() && watch_client(id, client);
    }

    bool read_client(std::uint64_t id, Client& client)
    {
        char buffer[1024];
        const ssize_t count = read_socket(client.fd, buffer, sizeof(buffer));
        if (count == -1) {
            return would_block();
        }
        if (count == 0) {
            return finish_input(id, client);
        }

        client.last_seen = Clock::now();
        // Keep at most one input job per client so its messages stay in order.
        client.input.append(buffer, static_cast<std::size_t>(count));
        client.processing = true;
        if (!pool_.try_submit(id, client.name, client.input)) {
            waiting_for_worker_.push_back(id);
        }
        return watch_client(id, client);
    }

    bool handle_completed()
    {
        std::list<ChatJob> jobs;
        if (!pool_.collect(jobs)) {
            return false;
        }
        for (auto& job : jobs) {
            auto entry = clients_.find(job.sender);
            if (entry == clients_.end()) {
                continue;
            }
            if (job.failed) {
                close_client(entry);
                continue;
            }
            for (const auto& message : job.messages) {
                broadcast(job.sender, message);
            }

            Client& client = entry->second;
            client.processing = false;
            if (job.too_long) {
                if (!queue_message(job.sender, client, "Message exceeds 1024 bytes.\n") ||
                    !finish_input(job.sender, client)) {
                    close_client(entry);
                }
            } else {
                client.input = std::move(job.input);
                if (!watch_client(job.sender, client)) {
                    close_client(entry);
                }
            }
        }

        while (!waiting_for_worker_.empty()) {
            const std::uint64_t id = waiting_for_worker_.front();
            auto client = clients_.find(id);
            if (client != clients_.end() &&
                !pool_.try_submit(id, client->second.name, client->second.input)) {
                break;
            }
            waiting_for_worker_.pop_front();
        }
        return true;
    }

    bool write_client(std::uint64_t id, Client& client)
    {
        ssize_t count;
        do {
            count = send(client.fd, client.output.data() + client.bytes_sent,
                         client.output.size() - client.bytes_sent, MSG_NOSIGNAL);
        } while (count == -1 && errno == EINTR);

        if (count == -1) {
            return would_block();
        }
        if (count == 0) {
            return false;
        }
        client.bytes_sent += static_cast<std::size_t>(count);
        if (client.bytes_sent < client.output.size()) {
            return true;
        }
        client.output.clear();
        client.bytes_sent = 0;
        return client.read_open && watch_client(id, client);
    }

    bool handle_client(std::uint64_t id, Client& client, std::uint32_t events)
    {
        if (events & EPOLLERR) {
            return false;
        }
        if (client.read_open && !client.processing && (events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP))) {
            if (!read_client(id, client)) {
                return false;
            }
        }
        if ((!client.read_open || client.processing) && (events & EPOLLHUP)) {
            return false;
        }
        if ((events & EPOLLOUT) && !client.output.empty()) {
            return write_client(id, client);
        }
        return true;
    }

    int listener_;
    int poller_;
    std::uint64_t next_user_ = 1;
    Clients clients_;
    std::deque<std::uint64_t> waiting_for_worker_;
    ThreadPool pool_;
};

int main(int argc, char* argv[])
{
    if (argc == 3 && std::strcmp(argv[1], "--send-file") == 0) {
        return serve_file(argv[2]) ? 0 : 1;
    }
    if (argc != 1) {
        std::cerr << "Usage: server [--send-file FILE]\n";
        return 1;
    }
    const int listener = listen_local(chat_port);
    if (listener == -1) {
        return 1;
    }
    if (!set_nonblocking(listener)) {
        std::perror("fcntl listener");
        close(listener);
        return 1;
    }
    const int poller = epoll_create1(EPOLL_CLOEXEC);
    if (poller == -1) {
        std::perror("epoll_create1");
        close(listener);
        return 1;
    }

    ChatServer server(listener, poller);
    return server.run();
}
