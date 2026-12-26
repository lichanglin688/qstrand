#pragma once

#include <QtGlobal>

#include <functional>
#include <memory>

class QThreadPool;
class QStrandPrivate;

// 串行投递器：同一 strand 内任务串行、绝不并发；不同 strand 之间并行。
// 底层由 QThreadPool 执行，核心逻辑对齐 asio::strand。
class QStrand
{
public:
    using Task = std::function<void()>;

    explicit QStrand(QThreadPool *pool = nullptr);
    ~QStrand();

    QStrand(QStrand &&) noexcept = default;
    QStrand &operator=(QStrand &&) noexcept = default;

    // 投递任务（线程安全，可任意线程调用）
    void post(Task task);

protected:
    std::unique_ptr<QStrandPrivate> d_ptr;

private:
    Q_DECLARE_PRIVATE(QStrand)
};
