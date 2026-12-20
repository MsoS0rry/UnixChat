#ifndef UNIXCHAT_SOCKET_IO_H
#define UNIXCHAT_SOCKET_IO_H

#include <cstddef>
#include <sys/types.h>

constexpr unsigned short chat_port = 9000;
constexpr std::size_t max_message_size = 1024;
constexpr int heartbeat_interval_seconds = 5;
constexpr int heartbeat_timeout_seconds = 15;
constexpr char heartbeat_message[] = "/heartbeat\n";

int listen_local(unsigned short port);
int connect_local(unsigned short port);
ssize_t read_socket(int fd, char* buffer, std::size_t size);
bool send_all(int fd, const char* data, std::size_t size);

#endif
