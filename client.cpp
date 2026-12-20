#include "socket_io.h"
#include "file_transfer.h"

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <poll.h>
#include <pthread.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

using Clock = std::chrono::steady_clock;

struct Receiver {
    int fd;
    bool ok;
};

static void* receive_messages(void* arg)
{
    Receiver& receiver = *static_cast<Receiver*>(arg);
    char buffer[1024];
    ssize_t count;
    while ((count = read_socket(receiver.fd, buffer, sizeof(buffer))) > 0) {
        std::cout.write(buffer, count);
        std::cout.flush();
    }
    if (count == -1) {
        std::perror("read socket");
        receiver.ok = false;
    }
    return nullptr;
}

static bool send_messages(int fd)
{
    // Wake up on a disconnect even if the user is not typing.
    pollfd events[] = {{STDIN_FILENO, POLLIN, 0}, {fd, POLLRDHUP, 0}};
    std::string pending;
    char buffer[1024];
    auto next_heartbeat = Clock::now() + std::chrono::seconds(heartbeat_interval_seconds);

    while (true) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            next_heartbeat - Clock::now()).count();
        const int timeout = remaining > 0 ? static_cast<int>(remaining) + 1 : 0;
        if (poll(events, 2, timeout) == -1) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("poll");
            return false;
        }
        if (events[1].revents != 0) {
            return true;
        }
        if (Clock::now() >= next_heartbeat) {
            if (!send_all(fd, heartbeat_message, sizeof(heartbeat_message) - 1)) {
                std::perror("send heartbeat");
                return false;
            }
            next_heartbeat = Clock::now() + std::chrono::seconds(heartbeat_interval_seconds);
        }
        if (events[0].revents == 0) {
            continue;
        }

        const ssize_t count = read(STDIN_FILENO, buffer, sizeof(buffer));
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("read input");
            return false;
        }
        if (count == 0) {
            if (pending.empty()) {
                return true;
            }
            pending += '\n';
        } else {
            pending.append(buffer, static_cast<std::size_t>(count));
        }

        std::size_t end;
        while ((end = pending.find('\n')) != std::string::npos) {
            if (end == 5 && pending.compare(0, end, "/quit") == 0) {
                return true;
            }
            if (end > max_message_size) {
                std::cerr << "Message is limited to 1024 bytes.\n";
                return false;
            }
            if (!send_all(fd, pending.data(), end + 1)) {
                std::perror("send");
                return false;
            }
            pending.erase(0, end + 1);
        }
        if (pending.size() > max_message_size) {
            std::cerr << "Message is limited to 1024 bytes.\n";
            return false;
        }
        if (count == 0) {
            return true;
        }
    }
}

int main(int argc, char* argv[])
{
    if (argc == 3 && std::strcmp(argv[1], "--download") == 0) {
        return download_file(argv[2]) ? 0 : 1;
    }
    if (argc != 1) {
        std::cerr << "Usage: client [--download OUTPUT]\n";
        return 1;
    }
    const int fd = connect_local(chat_port);
    if (fd == -1) {
        return 1;
    }
    std::cout << "Connected. Type a message or /quit to exit." << std::endl;
    Receiver receiver{fd, true};
    pthread_t thread;
    int error = pthread_create(&thread, nullptr, receive_messages, &receiver);
    if (error != 0) {
        std::cerr << "pthread_create: " << std::strerror(error) << '\n';
        close(fd);
        return 1;
    }

    bool ok = send_messages(fd);
    if (shutdown(fd, ok ? SHUT_WR : SHUT_RDWR) == -1 && errno != ENOTCONN) {
        std::perror("shutdown");
        ok = false;
    }

    error = pthread_join(thread, nullptr);
    close(fd);
    if (error != 0) {
        std::cerr << "pthread_join: " << std::strerror(error) << '\n';
        return 1;
    }
    std::cout << "Disconnected.\n";
    return ok && receiver.ok ? 0 : 1;
}
