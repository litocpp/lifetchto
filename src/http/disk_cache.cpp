module;
#include <rstd/macro.hpp>
module lifetchto.http;
import :disk_cache;
import :disk_format;

using namespace rstd::prelude;
using namespace rstd::literals;

namespace lifetchto::http
{
namespace fs = rstd::fs;
using rstd::path::PathBuf;
using rstd::async::RuntimeHandle;
using rstd::collections::HashMap;
using rstd::sync::Weak;
using rstd::sync::atomic::Atomic;
using rstd::sync::atomic::Ordering;

namespace
{
using disk_format::checksum_bytes;
using disk_format::initial_checksum;
constexpr auto block_size = usize(64 * 1024);

auto disk_error(ref<str> operation, rstd::io::Error cause) -> Error {
    return Error::Extension(rstd::format("disk cache {}", operation),
                            Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(cause)));
}

template<class F, class T = rstd::mtp::invoke_result_t<F>>
auto disk_run(RuntimeHandle runtime, F function) -> coro<T> {
    auto started = runtime.spawn_blocking(rstd::move(function));
    if (started.is_err()) co_return Err(disk_error("worker"_str, rstd::move(started).unwrap_err()));
    auto joined = co_await rstd::move(started).unwrap();
    if (joined.is_err()) co_return Err(Error::Closed());
    co_return rstd::move(joined).unwrap();
}

auto persistent_key(ref<str> target, ref<str> partition, const Option<String>& name)
    -> Option<String> {
    if (! name || name->is_empty()) return None();
    return Some(rstd::format(
        "{}:{}{}:{}{}", name->len(), name->as_str(), partition.len(), partition, target));
}

auto erase_file(const PathBuf& path) -> Result<empty> {
    auto removed = fs::remove_file(path.as_path());
    if (removed.is_err() &&
        removed.as_ref().unwrap_err().kind().code != rstd::io::ErrorKind::NotFound)
        return Err(disk_error("remove"_str, rstd::move(removed).unwrap_err()));
    return Ok(empty {});
}

auto create_private(const PathBuf& path) -> rstd::io::Result<fs::File> {
    return fs::File::options().write(true).create_new(true).mode(u32(0600)).open(path.as_path());
}

auto file_number(ref<str> name, ref<str> prefix) -> Option<u64> {
    auto suffix = name.strip_prefix(prefix);
    if (! suffix) return None();
    auto number = rstd::from_str<u64>(*suffix).ok();
    if (! number || *number == u64() || *number == u64::MAX ||
        rstd::format("{}", *number).as_str() != *suffix)
        return None();
    return number;
}

auto capacity_failure(const Error& error) -> bool {
    return error.is_Capacity() || error.is_TooLarge();
}

struct Entry {
    disk_format::Record value;
    u64                 sidecar_bytes;
    u64                 revision {};
    u64                 last_use {};
    bool                verified {};
    Arc<empty>          pins { Arc<empty>::make() };
};

enum class WriteState
{
    Active,
    Aborted,
    Discarded
};

struct Pending {
    CacheWriteSpec          spec;
    String                  key;
    fs::File                file;
    Arc<Atomic<WriteState>> state;
    u64                     length {};
    u64                     checksum { initial_checksum };
};

struct Retired {
    ref<str>    prefix;
    u64         file;
    u64         length;
    Weak<empty> pins;
};

struct DiskIndex {
    PathBuf                   directory;
    DiskCacheOptions          options;
    Option<fs::FileLock>      lock;
    HashMap<u64, Entry>       entries;
    HashMap<String, Vec<u64>> groups;
    HashMap<u64, Pending>     pending;
    Vec<Retired>              retired;
    u64 total {}, clock {}, latest_invalidation {}, latest_clear {}, latest_shrink {},
        next_id { 1 };

    auto path(ref<str> kind, u64 id) const -> PathBuf {
        return directory.join(rstd::format("{}{}", kind, id).as_str());
    }

    auto ids(const String& key) const -> Vec<u64> {
        if (auto group = groups.get(key)) return (*group)->clone();
        return {};
    }

    void insert(u64 id, Entry entry) {
        if (! groups.get(entry.value.key)) groups.insert(entry.value.key.clone(), {});
        auto group = groups.get_mut(entry.value.key);
        (*group)->push(u64(id));
        entries.insert(id, rstd::move(entry));
    }

    auto clean_retired() -> Result<empty> {
        Vec<Error> errors;
        for (usize index; index < retired.len();) {
            const auto& file = retired[index];
            if (! file.pins.expired()) {
                ++index;
                continue;
            }
            auto removed = erase_file(path(file.prefix, file.file));
            if (removed.is_err()) {
                errors.push(rstd::move(removed).unwrap_err());
                ++index;
                continue;
            }
            total -= file.length;
            (void)retired.remove(index);
        }
        return collect_errors(rstd::move(errors));
    }

    auto remove_counted_file(ref<str> prefix, u64 id, u64 length) -> Result<empty> {
        auto removed = erase_file(path(prefix, id));
        if (removed.is_err())
            retired.push({ prefix, id, length, Weak<empty>::make() });
        else
            total -= length;
        return removed;
    }

    auto remove(u64 id) -> Result<empty> {
        if (! entries.get(id)) return Ok(empty {});
        rstd_try(erase_file(path("entry-"_str, id)));
        auto old   = entries.remove(id).unwrap();
        auto group = groups.get_mut(old.value.key);
        for (usize index; index < (*group)->len(); ++index) {
            if ((**group)[index] != id) continue;
            (void)(*group)->remove(index);
            break;
        }
        if ((*group)->is_empty()) (void)groups.remove(old.value.key);
        total -= old.sidecar_bytes;
        if (old.pins.strong_count() == usize(1))
            return remove_counted_file("body-"_str, old.value.body, old.value.length);
        retired.push({ "body-"_str, old.value.body, old.value.length, old.pins.downgrade() });
        return Ok(empty {});
    }

    auto drop_pending(u64 id, ref<str> prefix = "part-"_str) -> Result<empty> {
        auto item = pending.remove(id);
        if (! item) return Ok(empty {});
        const auto length = item->length;
        item              = None();
        return remove_counted_file(prefix, id, length);
    }

    auto discard_pending(u64 id) -> Result<empty> {
        auto state = WriteState::Active;
        (*pending.get(id))
            ->state->compare_exchange_strong(
                state, WriteState::Discarded, Ordering::AcqRel, Ordering::Acquire);
        return drop_pending(id);
    }

    auto clean_pending() -> Result<empty> {
        Vec<u64> stale;
        auto     items = pending.iter();
        while (auto item = items.next()) {
            auto [id, entry] = *item;
            if (entry->state->load(Ordering::Acquire) == WriteState::Aborted) stale.push(u64(*id));
        }
        Vec<Error> errors;
        for (auto id : stale) {
            auto removed = drop_pending(id);
            if (removed.is_err()) errors.push(rstd::move(removed).unwrap_err());
        }
        return collect_errors(rstd::move(errors));
    }

    auto make_room(u64 extra, ref<str> protected_key = ""_str) -> Result<empty> {
        (void)clean_retired();
        if (extra > u64(options.max_bytes.to_primitive())) return Err(Error::TooLarge());
        while (total > u64(options.max_bytes.to_primitive()) - extra) {
            u64  victim, oldest = u64::MAX;
            auto items = entries.iter();
            while (auto item = items.next()) {
                auto [id, entry] = *item;
                if (entry->value.key.as_str() == protected_key ||
                    entry->pins.strong_count() > usize(1))
                    continue;
                if (entry->last_use <= oldest) {
                    oldest = entry->last_use;
                    victim = *id;
                }
            }
            if (victim == u64()) return Err(Error::Capacity());
            auto removed = remove(victim);
            if (removed.is_err()) return removed;
        }
        return Ok(empty {});
    }

    auto usage() const -> DiskCacheUsage {
        u64  incoming, obsolete;
        auto items = pending.values();
        while (auto item = items.next()) incoming += (*item)->length;
        for (const auto& file : retired) obsolete += file.length;
        return { options.max_bytes, total - incoming - obsolete, incoming, obsolete };
    }

    auto reserve_pending(u64 id, u64 extra) -> Result<bool> {
        const auto& item    = **pending.get(id);
        const auto  maximum = u64(options.max_bytes.to_primitive());
        auto        room    = item.length > maximum || extra > maximum - item.length
                                  ? Err(Error::TooLarge())
                                  : make_room(extra, item.key.as_str());
        if (room.is_ok()) return Ok(true);
        auto error = rstd::move(room).unwrap_err();
        if (! capacity_failure(error) || item.spec.generation >= latest_shrink)
            return Err(rstd::move(error));
        rstd_try(discard_pending(id));
        return Ok(false);
    }

    auto clear() -> Result<empty> {
        latest_clear = latest_invalidation = ++clock;
        Vec<Error> errors;
        Vec<u64>   ids;
        auto       writes = pending.keys();
        while (auto id = writes.next()) ids.push(u64(**id));
        auto reclaimed = clean_retired();
        if (reclaimed.is_err()) errors.push(rstd::move(reclaimed).unwrap_err());
        for (auto id : ids) {
            auto discarded = discard_pending(id);
            if (discarded.is_err()) errors.push(rstd::move(discarded).unwrap_err());
        }
        ids.clear();
        auto stored = entries.keys();
        while (auto id = stored.next()) ids.push(u64(**id));
        for (auto id : ids) {
            auto removed = remove(id);
            if (removed.is_err()) errors.push(rstd::move(removed).unwrap_err());
        }
        return collect_errors(rstd::move(errors));
    }

    auto set_maximum(usize bytes) -> Result<empty> {
        auto old          = options.max_bytes;
        options.max_bytes = bytes;
        if (bytes == usize()) return clear();
        auto maximum = u64(bytes.to_primitive());
        if (bytes > old && total <= maximum) return Ok(empty {});
        if (bytes < old) latest_shrink = ++clock;

        Vec<Error> errors;
        auto       reclaimed = clean_retired();
        if (reclaimed.is_err()) errors.push(rstd::move(reclaimed).unwrap_err());
        auto canceled = clean_pending();
        if (canceled.is_err()) errors.push(rstd::move(canceled).unwrap_err());
        if (total > maximum) {
            Vec<u64> writes;
            auto     items = pending.iter();
            while (auto item = items.next()) {
                auto [id, entry] = *item;
                if (entry->length > maximum) writes.push(u64(*id));
            }
            for (auto id : writes) {
                auto discarded = discard_pending(id);
                if (discarded.is_err()) errors.push(rstd::move(discarded).unwrap_err());
            }
            auto trimmed = make_room(u64());
            if (trimmed.is_err() && trimmed.as_ref().unwrap_err().is_Capacity()) {
                writes.clear();
                items = pending.iter();
                while (auto item = items.next()) {
                    auto [id, entry] = *item;
                    if (entry->length != u64()) writes.push(u64(*id));
                }
                for (auto id : writes) {
                    if (total <= maximum) break;
                    auto discarded = discard_pending(id);
                    if (discarded.is_err()) errors.push(rstd::move(discarded).unwrap_err());
                }
            } else if (trimmed.is_err()) {
                errors.push(rstd::move(trimmed).unwrap_err());
            }
        }
        return collect_errors(rstd::move(errors));
    }

    auto publish_sidecar(u64 id, const Bytes& data) -> Result<empty> {
        auto stage       = path("stage-"_str, id);
        auto destination = path("entry-"_str, id);
        auto file =
            rstd_try(create_private(stage), disk_error("create metadata"_str, rstd::move(_e)));
        auto result = [&]() -> Result<empty> {
            rstd_try(file.write_all(data.as_slice()),
                     disk_error("write metadata"_str, rstd::move(_e)));
            rstd_try(file.sync_all(), disk_error("sync metadata"_str, rstd::move(_e)));
            return fs::rename(stage.as_path(), destination.as_path()).map_err([](auto error) {
                return disk_error("publish metadata"_str, rstd::move(error));
            });
        }();
        if (result.is_err()) {
            auto info   = file.metadata();
            auto length = info.is_ok() ? info->len() : u64(data.len().to_primitive());
            total += length;
            (void)remove_counted_file("stage-"_str, id, length);
        }
        return result;
    }

    auto read_file(u64 id, u64 length) const -> Result<fs::File> {
        auto name = path("body-"_str, id);
        auto info = rstd_try(fs::symlink_metadata(name.as_path()),
                             disk_error("stat body"_str, rstd::move(_e)));
        if (! info.is_file() || info.len() != length) return Err(Error::CacheMiss());
        return fs::File::open(name.as_path()).map_err([](auto error) {
            return disk_error("open body"_str, rstd::move(error));
        });
    }

    auto restore(u64 id, const PathBuf& sidecar) -> Result<empty> {
        auto info = rstd_try(fs::symlink_metadata(sidecar.as_path()),
                             disk_error("stat metadata"_str, rstd::move(_e)));
        if (! info.is_file() || info.len() > u64(options.max_metadata.to_primitive()))
            return Err(Error::CacheMiss());
        auto raw =
            rstd_try(fs::read(sidecar.as_path()), disk_error("read metadata"_str, rstd::move(_e)));
        auto value  = rstd_try(disk_format::decode(raw.as_slice()));
        auto weight = value.length.checked_add(info.len());
        if (value.body != id || ! weight || *weight > u64(options.max_bytes.to_primitive()) ||
            value.key.is_empty())
            return Err(Error::CacheMiss());
        rstd_try(read_file(value.body, value.length));
        for (auto match : ids(value.key)) {
            const auto& other = **entries.get(match);
            if (other.value.metadata.request.method.as_ref() !=
                    value.metadata.request.method.as_ref() ||
                other.value.metadata.variant.as_slice() != value.metadata.variant.as_slice())
                continue;
            if (id < match) return Err(Error::CacheMiss());
            rstd_try(remove(match));
        }
        auto used = total.checked_add(*weight);
        if (! used) return Err(Error::Capacity());
        total = *used;
        insert(id, Entry { rstd::move(value), info.len(), {}, id, false });
        return Ok(empty {});
    }

    auto recover() -> Result<empty> {
        auto     files = rstd_try(fs::read_dir(directory.as_path()),
                                  disk_error("enumerate entries"_str, rstd::move(_e)));
        Vec<u64> bodies;
        while (auto file = files.next()) {
            auto item =
                rstd_try(rstd::move(*file), disk_error("enumerate entry"_str, rstd::move(_e)));
            auto filename = item.file_name();
            auto name     = filename.as_os_str().to_str();
            if (! name) continue;
            if (auto id = file_number(*name, "entry-"_str)) {
                next_id     = rstd::cmp::max(next_id, *id + u64(1));
                auto result = restore(*id, item.path());
                if (result.is_err()) rstd_try(erase_file(item.path()));
            } else if (auto id = file_number(*name, "body-"_str)) {
                next_id = rstd::cmp::max(next_id, *id + u64(1));
                bodies.push(u64(*id));
            } else if (file_number(*name, "part-"_str) || file_number(*name, "stage-"_str)) {
                rstd_try(erase_file(item.path()));
            }
        }
        for (auto id : bodies)
            if (! entries.get(id)) rstd_try(erase_file(path("body-"_str, id)));
        clock = next_id;
        return make_room(u64());
    }
};
} // namespace

struct DiskCacheState {
    RuntimeHandle                runtime;
    rstd::sync::Mutex<DiskIndex> index;
    Atomic<bool>                 closing { false };
    DiskCacheState(RuntimeHandle runtime, DiskIndex index)
        : runtime(rstd::move(runtime)), index(rstd::move(index)) {}
};

namespace
{
auto read_block(const fs::File& file, u64 offset, usize length) -> Result<Vec<u8>> {
    Vec<u8> buffer;
    buffer.resize(length, u8());
    rstd_try(file.read_exact_at(buffer.as_mut_slice().as_mut_ref(), offset),
             disk_error("read body"_str, rstd::move(_e)));
    return Ok(rstd::move(buffer));
}

auto verify_body(const fs::File& file, const disk_format::Record& value, const Cancellation& stop)
    -> Result<empty> {
    auto checksum = initial_checksum;
    for (u64 offset; offset < value.length;) {
        if (stop.is_canceled()) return Err(Error::Canceled());
        auto length = rstd::cmp::min(value.length - offset, u64(block_size.to_primitive()));
        auto bytes  = rstd_try(read_block(file, offset, usize(length.to_primitive())));
        checksum    = checksum_bytes(checksum, bytes.as_slice());
        offset += length;
    }
    if (checksum != value.checksum) return Err(Error::CacheMiss());
    return Ok(empty {});
}
} // namespace

struct DiskSnapshotData {
    RuntimeHandle runtime;
    CacheMetadata metadata;
    fs::File      file;
    u64           length;
    Arc<empty>    pins;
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
                if (cursor->offset == snapshot.length) {
                    cursor->snapshot.reset();
                    return Ok(None());
                }
                auto length = rstd::cmp::min(snapshot.length - cursor->offset,
                                             u64(block_size.to_primitive()));
                auto bytes  = rstd_try(
                    read_block(snapshot.file, cursor->offset, usize(length.to_primitive())));
                if (reader->canceled.load(Ordering::Acquire)) return Err(Error::Canceled());
                cursor->offset += length;
                return Ok(Some(Bytes::from_vec(rstd::move(bytes))));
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

namespace
{
auto cache_available(const DiskCacheState& cache) -> Result<empty> {
    if (cache.closing.load(Ordering::Acquire)) return Err(Error::Closed());
    return Ok(empty {});
}

auto cache_available(const DiskCacheState& cache, const Cancellation& stop) -> Result<empty> {
    if (stop.is_canceled()) return Err(Error::Canceled());
    return cache_available(cache);
}

auto same_variant(const CacheMetadata& left, const CacheMetadata& right) -> bool {
    return left.request.method.as_ref() == right.request.method.as_ref() &&
           left.variant.as_slice() == right.variant.as_slice();
}

auto write_pending(DiskCacheState&           cache,
                   u64                       id,
                   const Atomic<WriteState>& state,
                   const Bytes&              bytes,
                   const Cancellation&       stop) -> Result<empty> {
    auto index = cache.index.lock().unwrap();
    rstd_try(cache_available(cache, stop));
    if (state.load(Ordering::Acquire) == WriteState::Discarded) return Ok(empty {});
    (void)index->clean_pending();
    auto pending = index->pending.get_mut(id);
    if (! pending) return Err(Error::Closed());
    auto&      item   = **pending;
    const auto length = u64(bytes.len().to_primitive());
    if (! rstd_try(index->reserve_pending(id, length))) return Ok(empty {});
    auto written = item.file.write_all(bytes.as_slice());
    if (written.is_err()) {
        // A failed write may have advanced the file. Discard it instead of retrying a chunk.
        if (auto info = item.file.metadata(); info.is_ok()) {
            index->total = index->total - item.length + info->len();
            item.length  = info->len();
        }
        (void)index->drop_pending(id);
        return Err(disk_error("write body"_str, rstd::move(written).unwrap_err()));
    }
    item.length += length;
    item.checksum = checksum_bytes(item.checksum, bytes.as_slice());
    index->total += length;
    return Ok(empty {});
}

auto commit_pending(DiskCacheState&           cache,
                    u64                       id,
                    const Atomic<WriteState>& state,
                    lihttpto::Headers         trailers,
                    const Cancellation&       stop) -> Result<CommitResult> {
    auto index = cache.index.lock().unwrap();
    rstd_try(cache_available(cache, stop));
    if (state.load(Ordering::Acquire) == WriteState::Discarded) return Ok(CommitResult::Conflict);
    auto pending = index->pending.get_mut(id);
    if (! pending) return Err(Error::Closed());
    auto& item = **pending;
    if (state.load(Ordering::Acquire) == WriteState::Aborted) return Err(Error::Canceled());
    if (item.spec.generation < index->latest_invalidation) return Ok(CommitResult::Conflict);
    Option<u64> previous;
    for (auto match : index->ids(item.key)) {
        const auto& entry = **index->entries.get(match);
        if (! same_variant(entry.value.metadata, item.spec.metadata)) continue;
        if (entry.revision > item.spec.generation) return Ok(CommitResult::Conflict);
        previous = Some(match);
    }
    if (item.spec.replacing && item.spec.replacing != previous) return Ok(CommitResult::Conflict);
    auto record = disk_format::Record {
        item.key.clone(), item.spec.metadata.clone(), id, item.length, item.checksum
    };
    record.metadata.trailers = rstd::move(trailers);
    auto data                = rstd_try(disk_format::encode(record));
    if (data.len() > index->options.max_metadata) return Err(Error::TooLarge());
    if (! rstd_try(index->reserve_pending(id, u64(data.len().to_primitive()))))
        return Ok(CommitResult::Conflict);
    rstd_try(item.file.sync_all(), disk_error("sync body"_str, rstd::move(_e)));
    if (state.load(Ordering::Acquire) == WriteState::Aborted) return Err(Error::Canceled());
    rstd_try(cache_available(cache, stop));
    auto source      = index->path("part-"_str, id);
    auto destination = index->path("body-"_str, id);
    rstd_try(fs::rename(source.as_path(), destination.as_path()),
             disk_error("publish body"_str, rstd::move(_e)));
    auto published = index->publish_sidecar(id, data);
    if (published.is_err()) {
        (void)index->drop_pending(id, "body-"_str);
        return Err(rstd::move(published).unwrap_err());
    }
    const auto sidecar_bytes = u64(data.len().to_primitive());
    index->total += sidecar_bytes;
    if (previous) {
        auto removed = index->remove(*previous);
        if (removed.is_err()) {
            (void)index->remove_counted_file("entry-"_str, id, sidecar_bytes);
            (void)index->drop_pending(id, "body-"_str);
            return Err(rstd::move(removed).unwrap_err());
        }
    }
    (void)index->pending.remove(id);
    auto revision = ++index->clock;
    index->insert(id, Entry { rstd::move(record), sidecar_bytes, revision, revision, true });
    return Ok(CommitResult::Published);
}
} // namespace

struct DiskTransaction {
    Arc<DiskCacheState>     cache;
    Arc<Atomic<WriteState>> state;
    u64                     id;

    auto write(Bytes bytes, TransferContext context) const -> coro<Result<empty>> {
        auto stop = context.cancellation();
        rstd_co_try(cache_available(*cache, stop));
        if (state->load(Ordering::Acquire) == WriteState::Discarded) co_return Ok(empty {});
        co_return co_await disk_run(cache->runtime.clone(),
                                    [cache = cache.clone(),
                                     state = state.clone(),
                                     id    = id,
                                     bytes = rstd::move(bytes),
                                     stop  = rstd::move(stop)] {
                                        return write_pending(*cache, id, *state, bytes, stop);
                                    });
    }
    auto commit(lihttpto::Headers trailers, TransferContext context) const
        -> coro<Result<CommitResult>> {
        auto stop = context.cancellation();
        rstd_co_try(cache_available(*cache, stop));
        if (state->load(Ordering::Acquire) == WriteState::Discarded)
            co_return Ok(CommitResult::Conflict);
        co_return co_await disk_run(cache->runtime.clone(),
                                    [cache    = cache.clone(),
                                     state    = state.clone(),
                                     id       = id,
                                     trailers = rstd::move(trailers),
                                     stop     = rstd::move(stop)]() mutable {
                                        return commit_pending(
                                            *cache, id, *state, rstd::move(trailers), stop);
                                    });
    }
    void request_abort() const { state->store(WriteState::Aborted, Ordering::Release); }
    auto abort() const -> coro<Result<empty>> {
        request_abort();
        return disk_run(cache->runtime.clone(), [cache = cache.clone(), id = id] {
            auto index = cache->index.lock().unwrap();
            return index->drop_pending(id);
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
    co_return Ok(ResponseBody::from_source(Arc<rstd::dyn<ResponseSource>>::make(
        DiskReader { Arc<DiskReadState>::make(value.clone()) })));
}

DiskCache::DiskCache(Arc<DiskCacheState> state): state_(rstd::move(state)) {
}
DiskCache::DiskCache(DiskCache&&) noexcept                    = default;
auto DiskCache::operator=(DiskCache&&) noexcept -> DiskCache& = default;
DiskCache::~DiskCache()                                       = default;

auto DiskCache::open(RuntimeHandle runtime, PathBuf directory, DiskCacheOptions options)
    -> coro<Result<DiskCache>> {
    return disk_run(
        runtime.clone(),
        [runtime   = runtime.clone(),
         directory = rstd::move(directory),
         options]() mutable -> Result<DiskCache> {
            if (options.max_metadata == usize())
                return Err(Error::InvalidOptions("invalid disk cache capacity"_Str));
            rstd_try(fs::create_dir_all(directory.as_path()),
                     disk_error("create directory"_str, rstd::move(_e)));
            auto name = directory.join("lock"_str);
            auto file = rstd_try(
                fs::File::options().read(true).write(true).create(true).mode(u32(0600)).open(
                    name.as_path()),
                disk_error("open directory lock"_str, rstd::move(_e)));
            auto locked =
                rstd_try(fs::FileLock::try_acquire(rstd::move(file), fs::FileLockMode::Exclusive),
                         disk_error("lock directory"_str, rstd::move(_e)));
            if (! locked) return Err(Error::Busy());
            DiskIndex index { rstd::move(directory), options, rstd::move(locked) };
            rstd_try(index.recover());
            return Ok(DiskCache(Arc<DiskCacheState>::make(rstd::move(runtime), rstd::move(index))));
        });
}

auto DiskCache::clone() const -> DiskCache {
    return DiskCache(state_.clone());
}

auto DiskCache::store() const -> Arc<rstd::dyn<CacheStore>> {
    return Arc<rstd::dyn<CacheStore>>::make(clone());
}

auto DiskCache::lookup(CacheKey key, TransferContext context) const -> coro<Result<CacheLookup>> {
    return disk_run(
        state_->runtime.clone(),
        [state = state_.clone(),
         key   = rstd::move(key),
         stop  = context.cancellation()]() -> Result<CacheLookup> {
            auto index = state->index.lock().unwrap();
            rstd_try(cache_available(*state, stop));
            (void)index->clean_pending();
            (void)index->make_room(u64());
            CacheLookup result { index->clock, {}, index->options.max_bytes != usize() };
            if (! result.writable) return Ok(rstd::move(result));
            auto address =
                persistent_key(key.target.as_str(), key.partition.as_str(), key.persistent_scope);
            if (! address) return Ok(rstd::move(result));
            for (auto id : index->ids(*address)) {
                auto entry = index->entries.get_mut(id);
                if ((*entry)->value.metadata.request.method.as_ref() != key.method.as_str())
                    continue;
                auto& item   = **entry;
                auto  opened = index->read_file(item.value.body, item.value.length);
                if (opened.is_err()) {
                    rstd_try(index->remove(id));
                    continue;
                }
                if (! item.verified) {
                    auto verified = verify_body(*opened, item.value, stop);
                    if (verified.is_err()) {
                        if (stop.is_canceled()) return Err(Error::Canceled());
                        rstd_try(index->remove(id));
                        continue;
                    }
                    item.verified = true;
                }
                item.last_use = ++index->clock;
                auto snapshot =
                    Arc<DiskSnapshotData>::make(DiskSnapshotData { state->runtime.clone(),
                                                                   item.value.metadata.clone(),
                                                                   rstd::move(opened).unwrap(),
                                                                   item.value.length,
                                                                   item.pins.clone() });
                result.candidates.push(CacheEntry(
                    id,
                    Arc<rstd::dyn<CacheSnapshot>>::make(DiskSnapshot { rstd::move(snapshot) })));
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
            auto index = state->index.lock().unwrap();
            rstd_try(cache_available(*state, stop));
            auto address = persistent_key(
                spec.key.target.as_str(), spec.key.partition.as_str(), spec.key.persistent_scope);
            if (! address)
                return Err(Error::Unsupported("request has no persistent cache scope"_Str));
            if (spec.metadata.request.method.as_ref() != spec.key.method.as_str())
                return Err(Error::Contract("cache key and metadata use different methods"_Str));
            if (index->options.max_bytes == usize() || spec.generation < index->latest_clear) {
                auto write_state = Arc<Atomic<WriteState>>::make(WriteState::Discarded);
                return Ok(CacheWriter(Arc<rstd::dyn<CacheTransaction>>::make(
                    DiskTransaction { state.clone(), rstd::move(write_state), u64() })));
            }
            (void)index->clean_pending();
            if (index->next_id == u64::MAX) return Err(Error::Capacity());
            auto id          = index->next_id++;
            auto file        = rstd_try(create_private(index->path("part-"_str, id)),
                                        disk_error("create body"_str, rstd::move(_e)));
            auto write_state = Arc<Atomic<WriteState>>::make(WriteState::Active);
            index->pending.insert(id,
                                  Pending { rstd::move(spec),
                                            address.take().unwrap(),
                                            rstd::move(file),
                                            write_state.clone() });
            return Ok(CacheWriter(Arc<rstd::dyn<CacheTransaction>>::make(
                DiskTransaction { state.clone(), rstd::move(write_state), id })));
        });
}

auto DiskCache::update(u64             id,
                       u64             generation,
                       CacheMetadata   metadata,
                       TransferContext context) const -> coro<Result<CommitResult>> {
    return disk_run(
        state_->runtime.clone(),
        [state = state_.clone(),
         id,
         generation,
         metadata = rstd::move(metadata),
         stop     = context.cancellation()]() mutable -> Result<CommitResult> {
            auto index = state->index.lock().unwrap();
            rstd_try(cache_available(*state, stop));
            auto entry = index->entries.get_mut(id);
            if (index->options.max_bytes == usize() || ! entry || (*entry)->revision > generation ||
                index->latest_invalidation > generation)
                return Ok(CommitResult::Conflict);
            const auto& original = (*entry)->value;
            auto        record   = disk_format::Record { original.key.clone(),
                                                         rstd::move(metadata),
                                                         original.body,
                                                         original.length,
                                                         original.checksum };
            Vec<u64>    replaced;
            for (auto other_id : index->ids(record.key)) {
                if (other_id == id) continue;
                const auto& other = **index->entries.get(other_id);
                if (! same_variant(other.value.metadata, record.metadata)) continue;
                if (other.revision > generation) return Ok(CommitResult::Conflict);
                replaced.push(u64(other_id));
            }
            auto data = rstd_try(disk_format::encode(record));
            if (data.len() > index->options.max_metadata) return Err(Error::TooLarge());
            auto room = index->make_room(u64(data.len().to_primitive()), record.key.as_str());
            if (room.is_err()) {
                auto error = rstd::move(room).unwrap_err();
                if (generation < index->latest_shrink && capacity_failure(error))
                    return Ok(CommitResult::Conflict);
                return Err(rstd::move(error));
            }
            rstd_try(cache_available(*state, stop));
            for (auto other_id : replaced) rstd_try(index->remove(other_id));
            rstd_try(index->publish_sidecar(id, data));
            auto& item         = **index->entries.get_mut(id);
            index->total       = index->total - item.sidecar_bytes + u64(data.len().to_primitive());
            item.value         = rstd::move(record);
            item.sidecar_bytes = u64(data.len().to_primitive());
            item.last_use = item.revision = ++index->clock;
            return Ok(CommitResult::Published);
        });
}

auto DiskCache::invalidate(CacheTarget target, TransferContext context) const
    -> coro<Result<empty>> {
    return disk_run(state_->runtime.clone(),
                    [state  = state_.clone(),
                     target = rstd::move(target),
                     stop   = context.cancellation()]() -> Result<empty> {
                        auto index = state->index.lock().unwrap();
                        rstd_try(cache_available(*state, stop));
                        auto key = persistent_key(target.target.as_str(),
                                                  target.partition.as_str(),
                                                  target.persistent_scope);
                        if (! key) return Ok(empty {});
                        index->latest_invalidation = ++index->clock;
                        for (auto id : index->ids(*key)) rstd_try(index->remove(id));
                        return Ok(empty {});
                    });
}

auto DiskCache::usage() const -> coro<Result<DiskCacheUsage>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone()]() -> Result<DiskCacheUsage> {
        auto index = state->index.lock().unwrap();
        rstd_try(cache_available(*state));
        (void)index->clean_pending();
        (void)index->make_room(u64());
        return Ok(index->usage());
    });
}

auto DiskCache::clear() const -> coro<Result<empty>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone()]() -> Result<empty> {
        auto index = state->index.lock().unwrap();
        rstd_try(cache_available(*state));
        return index->clear();
    });
}

auto DiskCache::set_maximum(usize bytes) const -> coro<Result<empty>> {
    return disk_run(state_->runtime.clone(), [state = state_.clone(), bytes]() -> Result<empty> {
        auto index = state->index.lock().unwrap();
        rstd_try(cache_available(*state));
        return index->set_maximum(bytes);
    });
}

void DiskCache::request_close() const {
    state_->closing.store(true, Ordering::Release);
}

auto DiskCache::close() const -> coro<Result<empty>> {
    request_close();
    return disk_run(state_->runtime.clone(), [state = state_.clone()]() -> Result<empty> {
        auto index = state->index.lock().unwrap();
        if (! index->lock) return Ok(empty {});
        Vec<u64> abandoned;
        auto     items = index->pending.keys();
        while (auto id = items.next()) abandoned.push(u64(**id));
        for (auto id : abandoned) (void)index->drop_pending(id);
        (void)index->clean_retired();
        index->lock = None();
        return Ok(empty {});
    });
}
} // namespace lifetchto::http
