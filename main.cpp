// QStrand 测试：
// 1. 串行性：同一 strand 内多个任务绝不并发（用计数器 + 校验验证）。
// 2. 顺序性：同一 strand 内任务按投递顺序执行。
// 3. 并行性：多个 strand 之间任务可以并发执行。
// 4. 异常隔离与多线程并发投递。

#include <QCoreApplication>
#include <QDebug>
#include <QThread>
#include <QThreadPool>
#include <QAtomicInt>
#include <QVector>

#include <stdexcept>
#include <vector>

#include "QStrand.h"

// 校验"同一时刻最多一个任务在跑"的串行计数器
static QAtomicInt g_inCritical;    // 当前正在跑的任务数
static QAtomicInt g_maxConcurrent; // 观测到的最大并发数

static void enterCritical()
{
    const int n = g_inCritical.fetchAndAddOrdered(1) + 1;
    int prev = g_maxConcurrent.loadRelaxed();
    while (n > prev && !g_maxConcurrent.testAndSetOrdered(prev, n))
        prev = g_maxConcurrent.loadRelaxed();
}

static void leaveCritical()
{
    g_inCritical.fetchAndAddOrdered(-1);
}

int main(int argc, char *argv[])
{
    QCoreApplication app(argc, argv);
    QThreadPool pool;
    pool.setMaxThreadCount(8);

    qDebug() << "=== QStrand 测试 ===";

    // ---------- 测试 1：单 strand 串行 + 顺序 ----------
    {
        QStrand strand(&pool);
        g_inCritical.storeRelaxed(0);
        g_maxConcurrent.storeRelaxed(0);

        QAtomicInt order{0};
        constexpr int kTasks = 200;

        for (int i = 0; i < kTasks; ++i) {
            strand.post([i, &order]() {
                enterCritical();
                QThread::msleep(1);
                const int myOrder = order.fetchAndAddOrdered(1);
                if (myOrder != i) {
                    qDebug() << "  [FAIL] 顺序错乱: 期望" << i << "实际" << myOrder;
                }
                leaveCritical();
            });
        }
        pool.waitForDone();

        qDebug() << "[测试1 串行+顺序] 任务 =" << kTasks
                 << ", 最大并发 =" << g_maxConcurrent.loadAcquire() << "(期望1)";
        qDebug() << "  顺序校验:" << (order.loadAcquire() == kTasks ? "通过" : "失败");
    }

    // ---------- 测试 2：多 strand 并行 ----------
    {
        QStrand s1(&pool);
        QStrand s2(&pool);
        QStrand s3(&pool);
        g_inCritical.storeRelaxed(0);
        g_maxConcurrent.storeRelaxed(0);

        for (int i = 0; i < 30; ++i) {
            s1.post([]() { enterCritical(); QThread::msleep(5); leaveCritical(); });
            s2.post([]() { enterCritical(); QThread::msleep(5); leaveCritical(); });
            s3.post([]() { enterCritical(); QThread::msleep(5); leaveCritical(); });
        }
        pool.waitForDone();

        qDebug() << "[测试2 多strand并行] 3个strand, 最大并发 ="
                 << g_maxConcurrent.loadAcquire() << "(期望>1, 约3)";
    }

    // ---------- 测试 3：任务抛异常 ----------
    {
        QStrand strand(&pool);
        QAtomicInt seq{0};
        QVector<int> executed;

        // 第 3 个任务（索引 2）抛异常
        for (int i = 0; i < 5; ++i) {
            strand.post([i, &seq, &executed]() {
                if (i == 2)
                    throw std::runtime_error("boom");
                executed.append(i);
                seq.fetchAndAddOrdered(1);
            });
        }
        pool.waitForDone();

        QStringList list;
        for (int v : executed)
            list << QString::number(v);
        qDebug() << "[测试3 异常] 抛异常后仍执行的任务:" << list.join(' ')
                 << "(期望 0 1 3 4，异常任务2不影响后续)";
        qDebug() << "  实际成功任务数 =" << seq.loadAcquire() << "(期望4)";
    }

    // ---------- 测试 4：多线程并发投递到同一个 strand ----------
    {
        QStrand strand(&pool);
        g_inCritical.storeRelaxed(0);
        g_maxConcurrent.storeRelaxed(0);

        // 每个线程投递一批任务，验证：串行不并发 + 无任务丢失
        constexpr int kProducers = 8;
        constexpr int kPerProducer = 1000;
        QAtomicInt executed{0};

        std::vector<std::thread> producers;
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&strand, &executed]() {
                for (int i = 0; i < kPerProducer; ++i) {
                    strand.post([&executed]() {
                        enterCritical();
                        QThread::msleep(1);
                        leaveCritical();
                        executed.fetchAndAddOrdered(1);
                    });
                }
            });
        }
        for (auto &th : producers)
            th.join();
        pool.waitForDone();

        const int expected = kProducers * kPerProducer;
        const int ran = executed.loadAcquire();
        const int maxConcurrent = g_maxConcurrent.loadAcquire();
        qDebug() << "[测试4 多线程并发投递] 投递 =" << expected
                 << ", 执行 =" << ran << ", 最大并发 =" << maxConcurrent;
        qDebug() << "  校验:" << ((ran == expected && maxConcurrent == 1) ? "通过" : "失败")
                 << "(期望 执行 =" << expected << ", 并发 = 1)";
    }

    qDebug() << "";
    qDebug() << "全部测试完成。";
    return 0;
}
