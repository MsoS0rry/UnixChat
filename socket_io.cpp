#include "socket_io.h"

#include <cerrno>
#include <cstdio>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

static sockaddr_in local_address(unsigned short port)
{
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    return address;
}

int listen_local(unsigned short port)
{
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) {
        std::perror("socket");
        return -1;
    }
    const int reuse = 1;
    const sockaddr_in address = local_address(port);
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) == -1 ||
        bind(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == -1 ||
        listen(fd, 16) == -1) {
        std::perror("listen socket");
        close(fd);
        return -1;
    }
    return fd;
}

int connect_local(unsigned short port)
{
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) {
        std::perror("socket");
        return -1;
    }
    const sockaddr_in address = local_address(port);
    if (connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == -1) {
        std::perror("connect");
        close(fd);
        return -1;
    }
    return fd;
}

ssize_t read_socket(int fd, char* buffer, std::size_t size)
{
    ssize_t count;
    do {
        count = read(fd, buffer, size);
    } while (count == -1 && errno == EINTR);
    return count;
}

bool send_all(int fd, const char* data, std::size_t size)
{
    // TCP can accept only part of a write. Keep the offset in bytes.
    while (size > 0) {
        const ssize_t count = send(fd, data, size, MSG_NOSIGNAL);
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (count == 0) {
            errno = EIO;
            return false;
        }
        data += count;
        size -= static_cast<std::size_t>(count);
    }
    return true;
}
