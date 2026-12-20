#include "file_transfer.h"
#include "socket_io.h"

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <iostream>
#include <limits>
#include <string>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

constexpr unsigned short file_port = 9001;

static bool send_contents(int socket, int file, off_t size)
{
    const std::string header = std::to_string(size) + '\n';
    if (!send_all(socket, header.data(), header.size())) {
        std::perror("send file size");
        return false;
    }

    off_t sent = 0;
    while (sent < size) {
        const auto chunk = std::min<off_t>(size - sent, 1024 * 1024);
        const ssize_t count = sendfile(socket, file, &sent, static_cast<std::size_t>(chunk));
        if (count == -1) {
            if (errno == EINTR) {
                continue;
            }
            std::perror("sendfile");
            return false;
        }
        if (count == 0) {
            std::cerr << "Source file ended before the advertised size.\n";
            return false;
        }
    }
    std::cout << "Sent " << sent << " bytes with sendfile.\n";
    return true;
}

bool serve_file(const char* path)
{
    const int file = open(path, O_RDONLY | O_NONBLOCK);
    if (file == -1) {
        std::perror("open source file");
        return false;
    }

    struct stat info{};
    if (fstat(file, &info) == -1) {
        std::perror("fstat source file");
        close(file);
        return false;
    }
    if (!S_ISREG(info.st_mode)) {
        std::cerr << "Choose a regular file.\n";
        close(file);
        return false;
    }

    const int listener = listen_local(file_port);
    if (listener == -1) {
        close(file);
        return false;
    }
    std::cout << "Waiting for one download on 127.0.0.1:" << file_port << std::endl;
    int peer;
    do {
        peer = accept(listener, nullptr, nullptr);
    } while (peer == -1 && errno == EINTR);
    if (peer == -1) {
        std::perror("accept download");
        close(listener);
        close(file);
        return false;
    }
    close(listener);
    std::signal(SIGPIPE, SIG_IGN);
    const bool ok = send_contents(peer, file, info.st_size);
    close(peer);
    close(file);
    return ok;
}

static bool read_size(int socket, std::uint64_t& size)
{
    char digit;
    for (int digits = 0; digits <= 20 && read_socket(socket, &digit, 1) == 1; ++digits) {
        if (digit == '\n') {
            return digits != 0;
        }
        if (digit < '0' || digit > '9') {
            return false;
        }
        const auto value = static_cast<unsigned>(digit - '0');
        if (size > (std::numeric_limits<std::uint64_t>::max() - value) / 10) {
            return false;
        }
        size = size * 10 + value;
    }
    return false;
}

static bool receive_contents(int socket, int file, std::uint64_t left)
{
    char buffer[8192];
    while (left != 0) {
        const ssize_t count = read_socket(socket, buffer, std::min<std::uint64_t>(left, sizeof(buffer)));
        if (count == -1) {
            std::perror("read file data");
            return false;
        }
        if (count == 0) {
            std::cerr << "Download ended early.\n";
            return false;
        }
        for (ssize_t written = 0; written < count;) {
            const ssize_t n = write(file, buffer + written, count - written);
            if (n == -1 && errno == EINTR) {
                continue;
            }
            if (n <= 0) {
                if (n == 0) {
                    errno = EIO;
                }
                std::perror("write download");
                return false;
            }
            written += n;
        }
        left -= static_cast<std::uint64_t>(count);
    }
    return true;
}

bool download_file(const char* path)
{
    const int file = open(path, O_WRONLY | O_CREAT | O_EXCL, 0666);
    if (file == -1) {
        std::perror("create download file");
        return false;
    }
    const int socket = connect_local(file_port);
    std::uint64_t size = 0;
    bool ok = false;
    if (socket != -1) {
        if (read_size(socket, size)) {
            ok = receive_contents(socket, file, size);
        } else {
            std::cerr << "Could not read the file size.\n";
        }
        close(socket);
    }
    if (close(file) == -1) {
        std::perror("close download file");
        ok = false;
    }
    if (!ok) {
        if (unlink(path) == -1) {
            std::perror("remove incomplete download");
        }
        return false;
    }
    std::cout << "Downloaded " << size << " bytes.\n";
    return true;
}
