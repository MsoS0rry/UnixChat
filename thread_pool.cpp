#include "thread_pool.h"
#include "socket_io.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <unistd.h>
#include <utility>

class MutexGuard {
public:
    explicit MutexGuard(pthread_mutex_t& mutex) : mutex_(mutex)
    {
        pthread_mutex_lock(&mutex_);
    }

    ~MutexGuard() { pthread_mutex_unlock(&mutex_); }

    MutexGuard(const MutexGuard&) = delete;
    MutexGuard& operator=(const MutexGuard&) = delete;

private:
    pthread_mutex_t& mutex_;
};

ChatJob::ChatJob(std::uint64_t sender, const std::string& name, std::string&& input)
    : sender(sender), name(name), input(std::move(input)) {}

static void prepare_messages(ChatJob& job)
{
    std::size_t start = 0;
    std::size_t end;
    while ((end = job.input.find('\n', start)) != std::string::npos) {
        if (end - start > max_message_size) {
            break;
        }
        const std::size_t length = end - start + 1;
        if (job.input.compare(start, length, heartbeat_message) != 0) {
            job.messages.push_back(job.name + ": " + job.input.substr(start, length));
        }
        start = end + 1;
    }
    job.input.erase(0, start);
    job.too_long = job.input.size() > max_message_size;
}

bool ThreadPool::start()
{
    if (pipe2(notification_, O_NONBLOCK | O_CLOEXEC) == -1) {
        std::perror("pipe2");
        return false;
    }
    for (; started_ < workers_.size(); ++started_) {
        const int error = pthread_create(&workers_[started_], nullptr, worker_entry, this);
        if (error != 0) {
            std::fprintf(stderr, "pthread_create: %s\n", std::strerror(error));
            return false;
        }
    }
    return true;
}

ThreadPool::~ThreadPool()
{
    {
        MutexGuard lock(mutex_);
        stopping_ = true;
        pthread_cond_broadcast(&ready_);
    }
    for (std::size_t i = 0; i < started_; ++i) {
        pthread_join(workers_[i], nullptr);
    }
    if (notification_[0] != -1) {
        close(notification_[0]);
        close(notification_[1]);
    }
    pthread_cond_destroy(&ready_);
    pthread_mutex_destroy(&mutex_);
}

bool ThreadPool::try_submit(std::uint64_t sender, const std::string& name, std::string& input)
{
    MutexGuard lock(mutex_);
    if (job_count_ >= max_jobs) {
        return false;
    }
    pending_.emplace_back(sender, name, std::move(input));
    ++job_count_;
    pthread_cond_signal(&ready_);
    return true;
}

bool ThreadPool::collect(std::list<ChatJob>& jobs)
{
    char notices[max_jobs];
    ssize_t count;
    do {
        count = read(notification_[0], notices, sizeof(notices));
    } while (count == -1 && errno == EINTR);
    if (count == -1 && errno != EAGAIN && errno != EWOULDBLOCK) {
        std::perror("read worker notification");
        return false;
    }
    if (count == 0) {
        return false;
    }

    MutexGuard lock(mutex_);
    job_count_ -= completed_.size();
    jobs.splice(jobs.end(), completed_);
    return true;
}

void* ThreadPool::worker_entry(void* arg)
{
    static_cast<ThreadPool*>(arg)->work();
    return nullptr;
}

void ThreadPool::work()
{
    std::list<ChatJob> job;
    while (true) {
        {
            MutexGuard lock(mutex_);
            while (pending_.empty() && !stopping_) {
                pthread_cond_wait(&ready_, &mutex_);
            }
            if (stopping_) {
                return;
            }
            job.splice(job.end(), pending_, pending_.begin());
        }

        try {
            prepare_messages(job.front());
        } catch (const std::bad_alloc&) {
            job.front().failed = true;
        }
        {
            MutexGuard lock(mutex_);
            completed_.splice(completed_.end(), job);
        }

        // The pipe only wakes epoll. The job itself stays in completed_.
        const char notice = 1;
        ssize_t count;
        do {
            count = write(notification_[1], &notice, sizeof(notice));
        } while (count == -1 && errno == EINTR);
        if (count == -1 && errno != EAGAIN && errno != EWOULDBLOCK) {
            std::perror("write worker notification");
        }
    }
}
