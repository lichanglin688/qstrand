#include "QStrand.h"

#include <QDebug>
#include <QList>
#include <QMutex>
#include <QRunnable>
#include <QThreadPool>

#include <exception>

class QStrandPrivate
{
public:
    using Task = QStrand::Task;

    explicit QStrandPrivate(QThreadPool *p)
        : pool(p ? p : QThreadPool::globalInstance()) {}

    QThreadPool *pool;
    QMutex mutex;
    QList<Task> waitingTasks;   // 排队中的任务
    QList<Task> readyTasks;     // 就绪待跑的任务
    bool locked = false;
};

namespace {

// QStrand 的私有执行单元：一个 Invoker 跑完整批 ready，退出时接力。
class Invoker : public QRunnable
{
public:
    explicit Invoker(QStrandPrivate *d) : d(d) {}

    void run() override
    {
        // 跑完整批就绪任务；单线程独占 readyTasks，索引遍历安全
        for (int i = 0; i < d->readyTasks.size(); ++i) {
            try {
                d->readyTasks[i]();
            } catch (const std::exception &e) {
                qWarning() << "QStrand: task threw exception:" << e.what();
            } catch (...) {
                qWarning() << "QStrand: task threw unknown exception";
            }
        }
        d->readyTasks.clear();

        // 搬入下一批等待任务，有则接力；无则结束
        // 采用「重新投递」而非当前线程继续：strand 只保证任务不并发，
        // 不保证同线程；当前线程跑完一批即释放回线程池，避免独占线程导致
        // 其他 strand/任务饥饿（asio::strand 的 invoker 同样以 blocking.never 再投递）。
        bool more = false;
        {
            QMutexLocker locker(&d->mutex);
            d->readyTasks.swap(d->waitingTasks);
            more = d->locked = !d->readyTasks.isEmpty();
        }
        if (more)
            d->pool->start(new Invoker(d));
    }

private:
    QStrandPrivate *d;
};

} // namespace

QStrand::QStrand(QThreadPool *pool)
    : d_ptr(new QStrandPrivate(pool))
{}

QStrand::~QStrand() = default;

void QStrand::post(Task task)
{
    Q_D(QStrand);
    if (!d)                             // 已移走的对象
        return;
    bool first = false;
    {
        QMutexLocker locker(&d->mutex);
        if (d->locked) {
            d->waitingTasks.append(std::move(task));   // 已被持有，只排队
        } else {
            d->locked = true;                          // 抢到调度权
            d->readyTasks.append(std::move(task));
            first = true;                              // 空闲→运行，需触发调度
        }
    }
    if (first)
        d->pool->start(new Invoker(d));     // 只有「第一个」才调度一次
}
