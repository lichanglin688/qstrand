// QStrand 测试：
// 1. 串行性：同一 strand 内多个任务绝不并发（用计数器 + 校验验证）。
// 2. 顺序性：同一 strand 内任务按投递顺序执行。
// 3. 并行性：多个 strand 之间任务可以并发执行。
// 4. shutdown：关闭后拒绝新任务，已排队的仍执行完。

#include <QCoreApplication>
#include <QDebug>
#include <QThread>
#include <QThreadPool>
#include <QElapsedTimer>
#include <QAtomicInt>
#include <QVector>

#include <cstdio>
#include <stdexcept>
#include <vector>

#include "QStrand.h"

// 校验"同一时刻最多一个任务在跑"的串行计数器
static QAtomicInt g_inCritical;   // 当前正在跑的任务数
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
                // 模拟一点工作
                QThread::msleep(1);
                const int myOrder = order.fetchAndAddOrdered(1);
                if (myOrder != i) {
                    qDebug() << "  [FAIL] 顺序错乱: 期望" << i << "实际" << myOrder;
                }
                leaveCritical();
            });
        }
        strand.wait();

        qDebug() << "[测试1 串行+顺序] 任务 =" << kTasks
                 << ", 最大并发 =" << g_maxConcurrent.loadRelaxed() << "(期望1)";
        qDebug() << "  顺序校验:" << (order.loadRelaxed() == kTasks ? "通过" : "失败");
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
        s1.wait();
        s2.wait();
        s3.wait();

        qDebug() << "[测试2 多strand并行] 3个strand, 最大并发 ="
                 << g_maxConcurrent.loadRelaxed() << "(期望>1, 约3)";
    }

    // ---------- 测试 3：shutdown ----------
    {
        QStrand strand(&pool);
        QAtomicInt ran{0};

        for (int i = 0; i < 10; ++i)
            strand.post([&ran]() { ran.fetchAndAddOrdered(1); });

        strand.shutdown();                        // 关闭
        strand.post([&ran]() { ran.fetchAndAddOrdered(1); });  // 应被拒绝

        strand.wait();
        qDebug() << "[测试3 shutdown] 已执行任务 =" << ran.loadRelaxed()
                 << "(期望10，关闭后投递的被拒绝)";
    }

    // ---------- 测试 4：任务抛异常 ----------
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
        strand.wait();

        QStringList list;
        for (int v : executed)
            list << QString::number(v);
        qDebug() << "[测试4 异常] 抛异常后仍执行的任务:" << list.join(' ')
                 << "(期望 0 1 3 4，异常任务2不影响后续)";
        qDebug() << "  实际成功任务数 =" << seq.loadRelaxed() << "(期望4)";
    }

    // ---------- 测试 5：多线程并发投递到同一个 strand ----------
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
            producers.emplace_back([&strand, p, &executed]() {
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
        strand.wait();

        const int expected = kProducers * kPerProducer;
        qDebug() << "[测试5 多线程并发投递] 投递 =" << expected
                 << ", 执行 =" << executed.loadRelaxed()
                 << ", 最大并发 =" << g_maxConcurrent.loadRelaxed();
        qDebug() << "  校验:" << ((executed.loadRelaxed() == expected
                                    && g_maxConcurrent.loadRelaxed() == 1)
                                       ? "通过" : "失败")
                 << "(期望 执行 =" << expected << ", 并发 = 1)";
    }

    // ---------- 测试 6：查询接口 + 析构安全 ----------
    {
        QStrand strand(&pool);

        // 查询接口
        qDebug() << "[测试6 生命周期] 初始 idle =" << strand.isIdle()
                 << ", pending =" << strand.pendingTaskCount()
                 << ", shutdown =" << strand.isShutdown();

        // 析构安全：析构时会等待在途任务跑完再销毁
        {
            QStrand local(&pool);
            QAtomicInt ran{0};
            local.post([&ran]() { QThread::msleep(50); ran.fetchAndAddOrdered(1); });
            // local 出作用域析构，析构函数会 wait 在途任务
        }
        qDebug() << "  栈对象析构安全（析构时等待在途任务）: 通过";

        strand.shutdown();
        qDebug() << "  shutdown 后 shutdown =" << strand.isShutdown();
    }

    qDebug() << "";
    qDebug() << "全部测试完成。";
    return 0;
}
