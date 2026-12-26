#include "QStrand.h"

#include <QRunnable>

// QStrand 的私有执行单元：一个 Invoker 跑完整批 ready，退出时接力。
class QStrand::Invoker : public QRunnable
{
public:
    explicit Invoker(QStrand *s) : strand(s) {}

    void run() override
    {
        // 跑完整批就绪任务；单线程独占 readyTasks，索引遍历安全
        for (int i = 0; i < strand->readyTasks.size(); ++i) {
            try {
                strand->readyTasks[i]();
            } catch (...) {
            }
        }
        strand->readyTasks.clear();

        // 搬入下一批等待任务，有则接力，无则唤醒 wait()
        // 采用「重新投递」而非当前线程继续：strand 只保证任务不并发，
        // 不保证同线程；当前线程跑完一批即释放回线程池，避免独占线程导致
        // 其他 strand/任务饥饿（asio::strand 的 invoker 同样以 blocking.never 再投递）。
        bool more = false;
        {
            QMutexLocker locker(&strand->mutex);
            strand->readyTasks.swap(strand->waitingTasks);
            more = strand->locked = !strand->readyTasks.isEmpty();
        }
        if (more)
            strand->pool->start(new Invoker(strand));
        else
            strand->drainedCond.wakeAll();
    }

private:
    QStrand *strand;
};

QStrand::QStrand(QThreadPool *pool)
    : pool(pool ? pool : QThreadPool::globalInstance()),
      locked(false),
      shutdownRequested(false)
{}

QStrand::~QStrand()
{
    // 析构安全：先请求关闭并丢弃未执行任务，再等待在途 Invoker 结束，
    // 确保返回后没有任何 Invoker 再访问本对象。
    {
        QMutexLocker locker(&mutex);
        shutdownRequested = true;
        waitingTasks.clear();
        readyTasks.clear();
    }
    // 等待可能仍在执行的最后一个 Invoker 退出
    {
        QMutexLocker locker(&mutex);
        while (locked)
            drainedCond.wait(&mutex);
    }
}

void QStrand::post(Task task)
{
    bool first = false;
    {
        QMutexLocker locker(&mutex);
        if (shutdownRequested)
            return;                         // 已关闭，拒绝
        if (locked) {
            waitingTasks.append(std::move(task));   // 已被持有，只排队
        } else {
            locked = true;                          // 抢到锁
            readyTasks.append(std::move(task));
            first = true;                           // 空闲→运行，需触发调度
        }
    }
    if (first)
        pool->start(new Invoker(this));     // 只有「第一个」才调度一次
}

void QStrand::shutdown()
{
    QMutexLocker locker(&mutex);
    shutdownRequested = true;
}

void QStrand::wait()
{
    QMutexLocker locker(&mutex);
    while (locked || !readyTasks.isEmpty() || !waitingTasks.isEmpty())
        drainedCond.wait(&mutex);
}

bool QStrand::isShutdown() const
{
    QMutexLocker locker(&mutex);
    return shutdownRequested;
}

int QStrand::pendingTaskCount() const
{
    QMutexLocker locker(&mutex);
    return readyTasks.size() + waitingTasks.size() + (locked ? 1 : 0);
}

bool QStrand::isIdle() const
{
    QMutexLocker locker(&mutex);
    return !locked && readyTasks.isEmpty() && waitingTasks.isEmpty();
}
