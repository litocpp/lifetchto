export module lifetchto.http:disk_cache;
export import :cache;

using namespace rstd::prelude;

export namespace lifetchto::http
{
struct DiskCacheOptions {
    usize max_bytes { 128 * 1024 * 1024 };
    usize max_metadata { 256 * 1024 };
};

struct DiskCacheState;
class DiskCache {
    Arc<DiskCacheState> state_;
    explicit DiskCache(Arc<DiskCacheState> state);

public:
    DiskCache(DiskCache&&) noexcept;
    auto operator=(DiskCache&&) noexcept -> DiskCache&;
    ~DiskCache();

    // The directory belongs to this cache and has one active writer process.
    static auto open(rstd::async::RuntimeHandle runtime,
                     rstd::path::PathBuf        directory,
                     DiskCacheOptions           options = {}) -> coro<Result<DiskCache>>;
    auto        clone() const -> DiskCache;
    auto        store() const -> Arc<rstd::dyn<CacheStore>>;
    auto        lookup(CacheKey, TransferContext) const -> coro<Result<CacheLookup>>;
    auto        begin_write(CacheWriteSpec, TransferContext) const -> coro<Result<CacheWriter>>;
    auto update(u64, u64, CacheMetadata, TransferContext) const -> coro<Result<CommitResult>>;
    auto invalidate(CacheTarget, TransferContext) const -> coro<Result<empty>>;
    void request_close() const;
    auto close() const -> coro<Result<empty>>;
};
} // namespace lifetchto::http

export namespace rstd
{
template<>
struct Impl<lifetchto::http::CacheStore, lifetchto::http::DiskCache>
    : ImplBase<lifetchto::http::DiskCache> {
    auto lookup(lifetchto::http::CacheKey key, lifetchto::TransferContext context) const {
        return this->self().lookup(rstd::move(key), rstd::move(context));
    }
    auto begin_write(lifetchto::http::CacheWriteSpec spec,
                     lifetchto::TransferContext      context) const {
        return this->self().begin_write(rstd::move(spec), rstd::move(context));
    }
    auto update(u64                            id,
                u64                            generation,
                lifetchto::http::CacheMetadata metadata,
                lifetchto::TransferContext     context) const {
        return this->self().update(id, generation, rstd::move(metadata), rstd::move(context));
    }
    auto invalidate(lifetchto::http::CacheTarget target, lifetchto::TransferContext context) const {
        return this->self().invalidate(rstd::move(target), rstd::move(context));
    }
    void request_close() const { this->self().request_close(); }
    auto close() const { return this->self().close(); }
};
} // namespace rstd
