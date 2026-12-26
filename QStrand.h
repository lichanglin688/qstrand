#pragma once

#include <QThreadPool>
#include <QList>
#include <QWaitCondition>
#include <QMutex>

#include <functional>

// 串行投递器：同一 strand 内任务串行、绝不并发；不同 strand 之间并行。
// 底层由 QThreadPool 执行，核心逻辑对齐 asio::strand。
class QStrand
{
public:
    using Task = std::function<void()>;

    explicit QStrand(QThreadPool *pool = nullptr);
    ~QStrand();

    // 不可拷贝、不可移动（QMutex 等不可复制）
    Q_DISABLE_COPY_MOVE(QStrand)

    // 投递任务（线程安全，可任意线程调用）
    void post(Task task);

    // 关闭：之后拒绝新任务；已在跑/排队的任务仍会执行完
    void shutdown();

    // 阻塞等待所有已投递任务执行完（仅在 strand 外部调用）
    void wait();

    // 是否已请求关闭
    bool isShutdown() const;

    // 待处理任务数（含排队 + 就绪 + 正在执行）
    int pendingTaskCount() const;

    // 是否空闲（无任务在执行或排队）
    bool isIdle() const;

private:
    class Invoker;

    QThreadPool *pool;
    mutable QMutex mutex;
    QWaitCondition drainedCond;
    QList<Task> waitingTasks;   // 排队中的任务
    QList<Task> readyTasks;     // 就绪待跑的任务
    bool locked;
    bool shutdownRequested;
};
