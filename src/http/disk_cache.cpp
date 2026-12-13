module;
#include <rstd/macro.hpp>
module lifetchto.http;
import :disk_cache;
import :disk_format;
import licache;

using namespace rstd::prelude;
using namespace rstd::literals;

namespace rstd
{
template<>
struct Impl<licache::StopSource, lifetchto::Cancellation> : ImplBase<lifetchto::Cancellation> {
    auto is_canceled() const -> bool { return this->self().is_canceled(); }
};
} // namespace rstd

namespace lifetchto::http
{
namespace fs = rstd::fs;
using rstd::path::PathBuf;
using rstd::async::RuntimeHandle;
using rstd::alloc::ArcAllocator;
using rstd::alloc::SharedAllocator;
using rstd::string::SmallStr;
using rstd::string::SmallString;
using rstd::sync::atomic::Atomic;
using rstd::sync::atomic::Ordering;

namespace
{
constexpr auto block_size = usize(64 * 1024);

auto disk_error(ref<str> operation, rstd::io::Error cause) -> Error {
    return Error::Extension(rstd::format("disk cache {}", operation),
                            Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(cause)));
}

auto cache_error(licache::Error error) -> Error {
    using enum licache::ErrorCode;
    switch (error.code) {
    case Io:
        if (error.cause) return disk_error(error.operation, error.cause.take().unwrap());
        return Error::BodySource(String::make(error.operation));
    case Capacity: return Error::Capacity();
    case TooLarge: return Error::TooLarge();
    case Closed: return Error::Closed();
    case Canceled: return Error::Canceled();
    case CacheMiss: return Error::CacheMiss();
    case Busy: return Error::Busy();
    case InvalidOptions: return Error::InvalidOptions(String::make(error.operation));
    case Unsupported: return Error::Unsupported(String::make(error.operation));
    }
    rstd::panic { "unknown disk cache error" };
}

auto cache_commit(licache::Result<licache::CommitResult> result) -> Result<CommitResult> {
    auto committed = rstd_try(rstd::move(result), cache_error(rstd::move(_e)));
    return Ok(committed == licache::CommitResult::Published ? CommitResult::Published
                                                            : CommitResult::Conflict);
}

template<class F, class T = rstd::mtp::invoke_result_t<F>>
auto disk_run(RuntimeHandle runtime, F function) -> coro<T> {
    auto started = runtime.spawn_blocking(rstd::move(function));
    if (started.is_err()) co_return Err(disk_error("worker"_str, rstd::move(started).unwrap_err()));
    auto joined = co_await rstd::move(started).unwrap();
    if (joined.is_err()) co_return Err(Error::Closed());
    co_return rstd::move(joined).unwrap();
}

auto persistent_key(ref<str>              target,
                    ref<str>              partition,
                    const Option<String>& name,
                    const ArcAllocator&   allocator) -> SmallStr {
    if (! name || name->is_empty()) return SmallStr::make_in(""_str, allocator.clone());
    auto key = SmallString<SmallStr::inline_capacity, ArcAllocator>::make_in(allocator.clone());
    rstd::fmt::Formatter formatter(key);
    if (! formatter.write_fmt(rstd::fmt::Arguments::make(
            "{}:{}{}:{}{}", name->len(), name->as_str(), partition.len(), partition, target)))
        rstd::panic { "formatting the disk cache key failed" };
    return key.to_small_str_in(allocator.clone());
}

} // namespace

struct DiskCacheState {
    RuntimeHandle     runtime;
    licache::Database database;
};

struct DiskSnapshotData {
    RuntimeHandle     runtime;
    ArcAllocator      allocator;
    CacheMetadata     metadata;
    licache::Snapshot body;
};

struct DiskReadCursor {
    Arc<DiskSnapshotData> snapshot;
    u64                   offset {};
};

struct DiskReadState {
    RuntimeHandle                     runtime;
    lihttpto::Headers                 trailers;
    rstd::sync::Mutex<DiskReadCursor> cursor;
    Atomic<bool>                      canceled { false };

    explicit DiskReadState(Arc<DiskSnapshotData> snapshot)
        : runtime(snapshot->runtime.clone()),
          trailers(snapshot->metadata.trailers.clone()),
          cursor(DiskReadCursor { rstd::move(snapshot) }) {}
};

struct DiskReader {
    Arc<DiskReadState> state;
    auto               next() const -> coro<Result<Option<Bytes>>> {
        return disk_run(
            state->runtime.clone(), [reader = state.clone()]() -> Result<Option<Bytes>> {
                auto cursor = reader->cursor.lock().unwrap();
                if (reader->canceled.load(Ordering::Acquire)) return Err(Error::Canceled());
                if (! cursor->snapshot) return Ok(None());
                const auto& snapshot = *cursor->snapshot;
                if (cursor->offset == snapshot.body.length) {
                    cursor->snapshot.reset();
                    return Ok(None());
                }
                auto length = rstd::cmp::min(snapshot.body.length - cursor->offset,
                                             u64(block_size.to_primitive()));
                auto bytes =
                    rstd_try(snapshot.body.read(cursor->offset, usize(length.to_primitive())),
                             cache_error(rstd::move(_e)));
                if (reader->canceled.load(Ordering::Acquire)) return Err(Error::Canceled());
                cursor->offset += length;
                return Ok(Some(rstd::move(bytes)));
            });
    }
    auto trailers() const -> Result<Option<lihttpto::Headers>> {
        if (state->canceled.load(Ordering::Acquire)) return Err(Error::Canceled());
        return Ok(Some(state->trailers.clone()));
    }
    void cancel() const { state->canceled.store(true, Ordering::Release); }
    auto close() const -> coro<Result<empty>> {
        cancel();
        return disk_run(state->runtime.clone(), [reader = state.clone()]() -> Result<empty> {
            auto cursor = reader->cursor.lock().unwrap();
            cursor->snapshot.reset();
            return Ok(empty {});
        });
    }
};

struct DiskSnapshot {
    Arc<DiskSnapshotData> value;
    auto                  metadata() const -> const CacheMetadata& { return value->metadata; }
    auto                  open(TransferContext context) const -> coro<Result<ResponseBody>>;
};

struct DiskWriteState {
    RuntimeHandle   runtime;
    ArcAllocator    allocator;
    licache::Writer writer;
    CacheMetadata   metadata;
};

struct DiskTransaction {
    Arc<DiskWriteState> state;

    auto write(Bytes bytes, TransferContext context) const -> coro<Result<empty>> {
        return disk_run(
            state->runtime.clone(),
            [state = state.clone(), bytes = rstd::move(bytes), stop = context.cancellation()] {
                return state->writer.write(bytes, licache::Stop::from_ref(stop))
                    .map_err(cache_error);
            });
    }
    auto commit(lihttpto::Headers trailers, TransferContext context) const
        -> coro<Result<CommitResult>> {
        return disk_run(state->runtime.clone(),
                        [state    = state.clone(),
                         trailers = rstd::move(trailers),
                         stop     = context.cancellation()]() -> Result<CommitResult> {
                            if (stop.is_canceled()) return Err(Error::Canceled());
                            if (state->writer.discarded()) return Ok(CommitResult::Conflict);
                            auto data = rstd_try(
                                disk_format::encode(state->metadata, trailers, state->allocator));
                            return cache_commit(state->writer.commit(
                                rstd::move(data), licache::Stop::from_ref(stop)));
                        });
    }
    void request_abort() const { state->writer.request_abort(); }
    auto abort() const -> coro<Result<empty>> {
        request_abort();
        return disk_run(state->runtime.clone(), [state = state.clone()] {
            return state->writer.abort().map_err(cache_error);
        });
    }
};
} // namespace lifetchto::http

namespace rstd
{
template<>
struct Impl<lifetchto::http::ResponseSource, lifetchto::http::DiskReader>
    : ImplBase<lifetchto::http::DiskReader> {
    auto next() const { return this->self().next(); }
    auto trailers() const { return this->self().trailers(); }
    void cancel() const { this->self().cancel(); }
    auto close() const { return this->self().close(); }
};

template<>
struct Impl<lifetchto::http::CacheSnapshot, lifetchto::http::DiskSnapshot>
    : ImplBase<lifetchto::http::DiskSnapshot> {
    auto metadata() const -> const lifetchto::http::CacheMetadata& {
        return this->self().metadata();
    }
    auto open(lifetchto::TransferContext context) const {
        return this->self().open(rstd::move(context));
    }
};

template<>
struct Impl<lifetchto::http::CacheTransaction, lifetchto::http::DiskTransaction>
    : ImplBase<lifetchto::http::DiskTransaction> {
    auto write(lifetchto::Bytes bytes, lifetchto::TransferContext context) const {
        return this->self().write(rstd::move(bytes), rstd::move(context));
    }
    auto commit(lihttpto::Headers trailers, lifetchto::TransferContext context) const {
        return this->self().commit(rstd::move(trailers), rstd::move(context));
    }
    void request_abort() const { this->self().request_abort(); }
    auto abort() const { return this->self().abort(); }
};
} // namespace rstd

namespace lifetchto::http
{
auto DiskSnapshot::open(TransferContext context) const -> coro<Result<ResponseBody>> {
    if (context.cancellation().is_canceled()) co_return Err(Error::Canceled());
    co_return Ok(ResponseBody::from_source(Arc<rstd::dyn<ResponseSource>>::make_in(
        value->allocator.clone(),
        DiskReader { Arc<DiskReadState>::make_in(value->allocator.clone(), value.clone()) })));
}

DiskCache::DiskCache(Arc<DiskCacheState> state): state_(rstd::move(state)) {
}
DiskCache::DiskCache(DiskCache&&) noexcept                    = default;
auto DiskCache::operator=(DiskCache&&) noexcept -> DiskCache& = default;
DiskCache::~DiskCache()                                       = default;

namespace
{
template<class Directory>
auto open_database(RuntimeHandle    runtime,
                   Directory        directory,
                   SharedAllocator  allocator,
                   DiskCacheOptions options) -> coro<Result<Arc<DiskCacheState>>> {
    return disk_run(
        runtime.clone(),
        [runtime   = runtime.clone(),
         directory = rstd::move(directory),
         options,
         allocator = rstd::move(allocator)]() mutable -> Result<Arc<DiskCacheState>> {
            auto database =
                rstd_try(licache::Database::open_in(rstd::move(directory),
                                                    rstd::move(allocator),
                                                    { .max_bytes    = options.max_bytes,
                                                      .max_metadata = options.max_metadata }),
                         cache_error(rstd::move(_e)));
            auto owner = database.allocator().clone();
            return Ok(Arc<DiskCacheState>::make_in(
                rstd::move(owner), DiskCacheState { rstd::move(runtime), rstd::move(database) }));
        });
}
} // namespace

auto DiskCache::open(RuntimeHandle runtime, fs::Dir directory, DiskCacheOptions options)
    -> coro<Result<DiskCache>> {
    return open_in(rstd::move(runtime), rstd::move(directory), {}, options);
}

auto DiskCache::open_in(RuntimeHandle    runtime,
                        fs::Dir          directory,
                        SharedAllocator  allocator,
                        DiskCacheOptions options) -> coro<Result<DiskCache>> {
    auto state = rstd_co_try(co_await open_database(
        rstd::move(runtime), rstd::move(directory), rstd::move(allocator), options));
    co_return Ok(DiskCache(rstd::move(state)));
}

auto DiskCache::open(RuntimeHandle runtime, PathBuf directory, DiskCacheOptions options)
    -> coro<Result<DiskCache>> {
    return open_in(rstd::move(runtime), rstd::move(directory), {}, options);
}

auto DiskCache::open_in(RuntimeHandle    runtime,
                        PathBuf          directory,
                        SharedAllocator  allocator,
                        DiskCacheOptions options) -> coro<Result<DiskCache>> {
    auto state = rstd_co_try(co_await open_database(
        rstd::move(runtime), rstd::move(directory), rstd::move(allocator), options));
    co_return Ok(DiskCache(rstd::move(state)));
}

auto DiskCache::clone() const -> DiskCache {
    return DiskCache(state_.clone());
}

auto DiskCache::store() const -> Arc<rstd::dyn<CacheStore>> {
    return Arc<rstd::dyn<CacheStore>>::make_in(state_->database.allocator().clone(), clone());
}

auto DiskCache::lookup(CacheKey key, TransferContext context) const -> coro<Result<CacheLookup>> {
    return disk_run(
        state_->runtime.clone(),
        [state = state_.clone(),
         key   = rstd::move(key),
         stop  = context.cancellation()]() -> Result<CacheLookup> {
            const auto& database  = state->database;
            const auto& allocator = database.allocator();
            auto        address   = persistent_key(
                key.target.as_str(), key.partition.as_str(), key.persistent_scope, allocator);
            auto        lookup = rstd_try(database.lookup(address, licache::Stop::from_ref(stop)),
                                          cache_error(rstd::move(_e)));
            CacheLookup result { lookup.generation, {}, lookup.writable };
            for (auto& candidate : lookup.candidates) {
                if (stop.is_canceled()) return Err(Error::Canceled());
                auto metadata = disk_format::decode(
                    candidate.metadata.as_slice(), candidate.variant.as_slice(), allocator);
                const auto id = candidate.id;
                if (metadata.is_err()) {
                    rstd_try(database.erase(id), cache_error(rstd::move(_e)));
                    continue;
                }
                if (metadata->request.method.as_ref() != key.method.as_str()) continue;
                auto snapshot =
                    Arc<DiskSnapshotData>::make_in(allocator.clone(),
                                                   DiskSnapshotData { state->runtime.clone(),
                                                                      allocator.clone(),
                                                                      rstd::move(metadata).unwrap(),
                                                                      rstd::move(candidate) });
                auto invalidate = [state = state.clone(), id] {
                    return disk_run(state->runtime.clone(), [state = state.clone(), id] {
                        return state->database.erase(id).map_err(cache_error);
                    });
                };
                result.candidates.push(
                    CacheEntry(id,
                               Arc<rstd::dyn<CacheSnapshot>>::make_in(
                                   allocator.clone(), DiskSnapshot { rstd::move(snapshot) }),
                               Some(Arc<rstd::dyn<Fn<coro<Result<bool>>()>>>::make_in(
                                   allocator.clone(), rstd::move(invalidate)))));
            }
            return Ok(rstd::move(result));
        });
}

auto DiskCache::begin_write(CacheWriteSpec spec, TransferContext context) const
    -> coro<Result<CacheWriter>> {
    return disk_run(
        state_->runtime.clone(),
        [state = state_.clone(),
         spec  = rstd::move(spec),
         stop  = context.cancellation()]() mutable -> Result<CacheWriter> {
            if (stop.is_canceled()) return Err(Error::Canceled());
            const auto& database  = state->database;
            const auto& allocator = database.allocator();
            auto        address   = persistent_key(spec.key.target.as_str(),
                                                   spec.key.partition.as_str(),
                                                   spec.key.persistent_scope,
                                                   allocator);
            if (address.is_empty())
                return Err(Error::Unsupported("request has no persistent cache scope"_Str));
            if (spec.metadata.request.method.as_ref() != spec.key.method.as_str())
                return Err(Error::Contract("cache key and metadata use different methods"_Str));
            auto variant = rstd_try(disk_format::encode_variant(spec.metadata, allocator));
            auto writer  = rstd_try(database.begin_write(rstd::move(address),
                                                         rstd::move(variant),
                                                         spec.generation,
                                                         spec.replacing,
                                                         licache::Stop::from_ref(stop)),
                                    cache_error(rstd::move(_e)));
            auto data    = Arc<DiskWriteState>::make_in(
                allocator.clone(),
                DiskWriteState { state->runtime.clone(),
                                 allocator.clone(),
                                 rstd::move(writer),
                                 disk_format::own_metadata(rstd::move(spec.metadata), allocator) });
            return Ok(CacheWriter(Arc<rstd::dyn<CacheTransaction>>::make_in(
                allocator.clone(), DiskTransaction { rstd::move(data) })));
        });
}

auto DiskCache::update(u64             id,
                       u64             generation,
                       CacheMetadata   metadata,
                       TransferContext context) const -> coro<Result<CommitResult>> {
    return disk_run(state_->runtime.clone(),
                    [state = state_.clone(),
                     id,
                     generation,
                     metadata = rstd::move(metadata),
                     stop     = context.cancellation()]() -> Result<CommitResult> {
                        if (stop.is_canceled()) return Err(Error::Canceled());
                        const auto& database = state->database;
                        auto        variant =
                            rstd_try(disk_format::encode_variant(metadata, database.allocator()));
                        auto data = rstd_try(
                            disk_format::encode(metadata, metadata.trailers, database.allocator()));
                        return cache_commit(database.update(id,
                                                            generation,
                                                            rstd::move(variant),
                                                            rstd::move(data),
                                                            licache::Stop::from_ref(stop)));
                    });
}

auto DiskCache::invalidate(CacheTarget target, TransferContext context) const
    -> coro<Result<empty>> {
    return disk_run(
        state_->runtime.clone(),
        [state = state_.clone(), target = rstd::move(target), stop = context.cancellation()] {
            auto address = persistent_key(target.target.as_str(),
                                          target.partition.as_str(),
                                          target.persistent_scope,
                                          state->database.allocator());
            return state->database.invalidate(address, licache::Stop::from_ref(stop))
                .map_err(cache_error);
        });
}

auto DiskCache::usage() const -> coro<Result<DiskCacheUsage>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone()]() -> Result<DiskCacheUsage> {
        auto usage = rstd_try(state->database.usage(), cache_error(rstd::move(_e)));
        return Ok(DiskCacheUsage {
            usage.maximum_bytes, usage.published_bytes, usage.pending_bytes, usage.retired_bytes });
    });
}

auto DiskCache::clear() const -> coro<Result<empty>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone()] {
        return state->database.clear().map_err(cache_error);
    });
}

auto DiskCache::set_maximum(usize bytes) const -> coro<Result<empty>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone(), bytes] {
        return state->database.set_maximum(bytes).map_err(cache_error);
    });
}

void DiskCache::request_close() const {
    state_->database.request_close();
}

auto DiskCache::close() const -> coro<Result<empty>> {
    request_close();
    return disk_run(state_->runtime.clone(), [state = state_.clone()] {
        return state->database.close().map_err(cache_error);
    });
}
} // namespace lifetchto::http
