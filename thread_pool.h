#ifndef UNIXCHAT_THREAD_POOL_H
#define UNIXCHAT_THREAD_POOL_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <list>
#include <pthread.h>
#include <string>
#include <vector>

struct ChatJob {
    ChatJob(std::uint64_t sender, const std::string& name, std::string&& input);

    std::uint64_t sender;
    std::string name;
    std::string input;
    std::vector<std::string> messages;
    bool too_long = false;
    bool failed = false;
};

class ThreadPool {
public:
    static constexpr std::size_t worker_count = 4;

    ThreadPool() = default;
    ~ThreadPool();
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    bool start();
    int notification_fd() const { return notification_[0]; }
    bool try_submit(std::uint64_t sender, const std::string& name, std::string& input);
    bool collect(std::list<ChatJob>& jobs);

private:
    static constexpr std::size_t max_jobs = 64;

    static void* worker_entry(void* arg);
    void work();

    pthread_mutex_t mutex_ = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t ready_ = PTHREAD_COND_INITIALIZER;
    std::list<ChatJob> pending_;
    std::list<ChatJob> completed_;
    std::size_t job_count_ = 0;
    bool stopping_ = false;
    std::array<pthread_t, worker_count> workers_{};
    std::size_t started_ = 0;
    int notification_[2] = {-1, -1};
};

#endif
