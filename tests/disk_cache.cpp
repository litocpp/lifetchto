#include <rstd/test/gtest.hpp>
import lifetchto;
import liserveto;

using namespace rstd::prelude;
using namespace rstd::literals;
using namespace lifetchto;
using rstd::async::RuntimeHandle;
using rstd::net::SocketAddr;
using rstd::net::TcpListener;
using rstd::path::PathBuf;

namespace
{
struct Session {
    Engine       engine;
    http::Client client;

    auto close() -> coro<empty> {
        EXPECT_TRUE((co_await client.close()).is_ok());
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    }
};

auto open_session(RuntimeHandle runtime, PathBuf directory, http::DiskCacheOptions limits = {})
    -> coro<Session> {
    auto engine = Engine::make(runtime.clone()).unwrap();
    auto native = http::NativeBackend::make(engine.resources()).unwrap();
    auto cache =
        (co_await http::DiskCache::open(runtime.clone(), rstd::move(directory), limits)).unwrap();
    http::ClientConfig config;
    config.policy.cache = http::CacheMode::Default;
    config.cache        = Some(http::CacheBinding::Store(http::StoreBinding::Owned(cache.store())));
    config.persistent_cache_scope = Some("disk-cache-test"_Str);
    config.total_timeout          = Some(Duration::from_secs(u64(5)));
    auto client = http::Client::make(engine.handle(),
                                     http::BackendBinding::Owned(native.backend()),
                                     rstd::move(config))
                      .unwrap();
    co_return Session { rstd::move(engine), rstd::move(client) };
}

auto get(http::Client& client,
         u16           port,
         ref<str>      path,
         ref<str>      variant   = ""_str,
         ref<str>      partition = ""_str) -> coro<rstd::tuple<String, http::CacheObservation>> {
    auto                   url = rstd::format("http://127.0.0.1:{}{}", port, path);
    http::ExecutionRequest request { { lihttpto::Url::parse_http(url.as_str()).unwrap(),
                                       lihttpto::Method::parse("GET"_str).unwrap(),
                                       {} },
                                     http::UploadPlan::empty() };
    if (! variant.is_empty()) request.parts.headers.add("X-Variant"_str, variant).unwrap();
    http::ExecutionObserver observer;
    http::ExecuteOptions    options;
    options.report    = Some(observer.clone());
    options.partition = String::make(partition);
    auto transfer     = client.execute(rstd::move(request), rstd::move(options)).unwrap();
    auto response     = (co_await transfer.output()).unwrap();
    EXPECT_EQ(response.head.status.value(), u16(200));
    Vec<u8> body;
    while (auto next = (co_await response.body.next()).unwrap())
        body.extend_from_slice(next->as_slice());
    auto report = (co_await observer.wait()).unwrap();
    EXPECT_TRUE(report.transfer->logical.result.is_ok());
    co_return rstd::tuple { String::from_utf8(rstd::move(body)).unwrap(), report.facts.cache };
}

auto content(ref<str> text, ref<str> policy = "max-age=600"_str) -> liserveto::Response {
    auto response = liserveto::Response::bytes(Bytes::copy_from_slice(text.as_bytes()));
    response.head.headers.add("Cache-Control"_str, policy).unwrap();
    return response;
}

struct Calls {
    usize fresh {}, vary {}, unchanged {}, conditional {}, no_store {};
};

auto respond(liserveto::Request request, Calls& calls) -> coro<liserveto::ResponseResult> {
    const auto path = request.head().line.resource.escaped_path.as_str();
    if (path == "/fresh"_str) {
        ++calls.fresh;
        co_return Ok(content("fresh"_str));
    }
    if (path == "/vary"_str) {
        ++calls.vary;
        auto variant  = lihttpto::header_text(request.head().headers, "X-Variant"_str).unwrap();
        auto response = content(variant);
        response.head.headers.add("Vary"_str, "X-Variant"_str).unwrap();
        co_return Ok(rstd::move(response));
    }
    if (path == "/unchanged"_str) {
        ++calls.unchanged;
        auto tag = lihttpto::header_text(request.head().headers, "If-None-Match"_str);
        if (tag == Some("\"cover-v1\""_str)) {
            ++calls.conditional;
            liserveto::Response response;
            response.head.status = lihttpto::StatusCode::make(u16(304)).unwrap();
            response.head.headers.add("Cache-Control"_str, "max-age=600"_str).unwrap();
            response.head.headers.add("ETag"_str, "\"cover-v1\""_str).unwrap();
            co_return Ok(rstd::move(response));
        }
        auto response = content("validated body"_str, "no-cache"_str);
        response.head.headers.add("ETag"_str, "\"cover-v1\""_str).unwrap();
        co_return Ok(rstd::move(response));
    }
    ++calls.no_store;
    co_return Ok(content("unstored"_str, "no-store"_str));
}

struct ContextDriver {
    auto run(TransferContext context, OutputSender<TransferContext> output)
        -> coro<ProtocolCompletion> {
        (void)output.publish(context.clone());
        auto completed = co_await context.delay(Duration::from_secs(u64(20)));
        co_return ProtocolCompletion { rstd::move(completed), RemoteOutcome::NotApplicable };
    }
    void request_stop(StopReason) {}
    auto release(ReleaseContext) -> coro<lifetchto::Result<empty>> { co_return Ok(empty {}); }
};

auto key(ref<str> url) -> http::CacheKey {
    return { String::make(url), "GET"_Str, {}, { {}, {} }, Some("direct-store"_Str) };
}

auto begin(http::DiskCache& store, const http::CacheKey& key, TransferContext& context)
    -> coro<http::CacheWriter> {
    auto generation = (co_await store.lookup(key.clone(), context.clone())).unwrap().generation;
    lihttpto::RequestParts request { lihttpto::Url::parse_http(key.target.as_str()).unwrap(),
                                     lihttpto::Method::parse("GET"_str).unwrap(),
                                     {} };
    lihttpto::ResponseHead head { lihttpto::StatusCode::make(u16(200)).unwrap(), {}, {}, {} };
    head.headers.add("Cache-Control"_str, "max-age=60"_str).unwrap();
    auto policy = lihttpto::CachePolicy::make(head.headers, http::cache_now(), http::cache_now());
    co_return (co_await store.begin_write(
                   { key.clone(),
                     generation,
                     { rstd::move(request), rstd::move(head), {}, rstd::move(policy), {} },
                     {} },
                   context.clone()))
        .unwrap();
}
} // namespace

TEST(HttpDiskCache, ReopensFreshAndRevalidatesWithoutMixingVariantsOrPartitions) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto  scratch  = rstd::fs::TempDir::make("lifetchto-disk-test"_str).unwrap();
        auto  listener = TcpListener::bind(SocketAddr::ipv4_loopback(u16())).unwrap();
        auto  port     = listener.local_addr().unwrap().port();
        auto  shutdown = liserveto::Shutdown::make().unwrap();
        Calls calls;
        auto  endpoint = liserveto::Endpoint::make([&calls](liserveto::Request request) {
            return respond(rstd::move(request), calls);
        });
        auto  server   = runtime.handle().spawn(
            liserveto::serve(rstd::move(listener),
                             Arc<liserveto::Endpoint>::make(rstd::move(endpoint)),
                             shutdown.clone()));
        for (int pass = 0; pass != 3; ++pass) {
            auto session = co_await open_session(runtime.handle(), PathBuf::from(scratch.path()));
            auto [fresh, fresh_report] = co_await get(session.client, port, "/fresh"_str);
            EXPECT_EQ(fresh.as_str(), "fresh"_str);
            EXPECT_EQ(fresh_report.from_cache(), pass > 0);

            auto [refreshed, revalidation] = co_await get(session.client, port, "/unchanged"_str);
            EXPECT_EQ(refreshed.as_str(), "validated body"_str);
            EXPECT_EQ(revalidation.from_cache(), pass > 0);
            if (pass > 0)
                EXPECT_EQ(revalidation.validation,
                          pass == 1 ? http::CacheValidation::Confirmed
                                    : http::CacheValidation::NotPerformed);

            auto [unstored, no_store_report] = co_await get(session.client, port, "/no-store"_str);
            EXPECT_EQ(unstored.as_str(), "unstored"_str);
            EXPECT_FALSE(no_store_report.from_cache());

            for (auto value : array<ref<str>, 2> { "warm"_str, "cool"_str }) {
                auto [vary, report] = co_await get(session.client, port, "/vary"_str, value);
                EXPECT_EQ(vary.as_str(), value);
                EXPECT_EQ(report.from_cache(), pass > 0);
            }
            if (pass == 1) {
                auto [isolated, report] =
                    co_await get(session.client, port, "/fresh"_str, ""_str, "independent"_str);
                EXPECT_EQ(isolated.as_str(), "fresh"_str);
                EXPECT_FALSE(report.from_cache());
            }
            co_await session.close();
        }
        EXPECT_EQ(calls.fresh, usize(2));
        EXPECT_EQ(calls.conditional, usize(1));
        EXPECT_EQ(calls.unchanged, usize(2));
        EXPECT_EQ(calls.vary, usize(2));
        EXPECT_EQ(calls.no_store, usize(3));
        (void)shutdown.request_stop();
        EXPECT_TRUE((co_await rstd::move(server)).unwrap().is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, ReplacesACorruptBodyAfterReopen) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto  scratch  = rstd::fs::TempDir::make("lifetchto-disk-corruption-test"_str).unwrap();
        auto  listener = TcpListener::bind(SocketAddr::ipv4_loopback(u16())).unwrap();
        auto  port     = listener.local_addr().unwrap().port();
        auto  shutdown = liserveto::Shutdown::make().unwrap();
        Calls calls;
        auto  endpoint = liserveto::Endpoint::make([&calls](liserveto::Request request) {
            return respond(rstd::move(request), calls);
        });
        auto  server   = runtime.handle().spawn(
            liserveto::serve(rstd::move(listener),
                             Arc<liserveto::Endpoint>::make(rstd::move(endpoint)),
                             shutdown.clone()));
        {
            auto session = co_await open_session(runtime.handle(), PathBuf::from(scratch.path()));
            auto [fresh, report] = co_await get(session.client, port, "/fresh"_str);
            EXPECT_EQ(fresh.as_str(), "fresh"_str);
            EXPECT_FALSE(report.from_cache());
            co_await session.close();
        }

        auto  files = rstd::fs::read_dir(scratch.path()).unwrap();
        usize tampered;
        while (auto next = files.next()) {
            auto entry = rstd::move(*next).unwrap();
            auto name  = entry.file_name();
            if (! name.as_os_str().to_str().unwrap().starts_with("body-"_str)) continue;
            EXPECT_TRUE(rstd::fs::write(entry.path().as_path(), "other"_str.as_bytes()).is_ok());
            ++tampered;
        }
        EXPECT_EQ(tampered, usize(1));

        auto session       = co_await open_session(runtime.handle(), PathBuf::from(scratch.path()));
        auto [fresh, miss] = co_await get(session.client, port, "/fresh"_str);
        EXPECT_EQ(fresh.as_str(), "fresh"_str);
        EXPECT_FALSE(miss.from_cache());
        auto [reused, hit] = co_await get(session.client, port, "/fresh"_str);
        EXPECT_EQ(reused.as_str(), "fresh"_str);
        EXPECT_TRUE(hit.from_cache());
        EXPECT_EQ(calls.fresh, usize(2));
        co_await session.close();
        (void)shutdown.request_stop();
        EXPECT_TRUE((co_await rstd::move(server)).unwrap().is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, KeepsSnapshotsAndRejectsStaleAndCanceledWriters) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-disk-transaction-test"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context = (co_await transfer.output()).unwrap();
        auto store =
            (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                .unwrap();
        auto alpha = key("https://example.test/alpha"_str);
        auto beta  = key("https://example.test/beta"_str);
        auto a     = co_await begin(store, alpha, context);
        auto b     = co_await begin(store, beta, context);
        EXPECT_TRUE(
            (co_await a.write(Bytes::copy_from_slice("original"_str.as_bytes()), context.clone()))
                .is_ok());
        EXPECT_TRUE((co_await b.write(Bytes::copy_from_slice("independent"_str.as_bytes()),
                                      context.clone()))
                        .is_ok());
        EXPECT_EQ((co_await a.commit({}, context.clone())).unwrap(), http::CommitResult::Published);
        EXPECT_EQ((co_await b.commit({}, context.clone())).unwrap(), http::CommitResult::Published);

        auto old       = (co_await store.lookup(alpha.clone(), context.clone())).unwrap();
        auto competing = co_await begin(store, alpha, context);
        EXPECT_TRUE((co_await competing.write(Bytes::copy_from_slice("replacement"_str.as_bytes()),
                                              context.clone()))
                        .is_ok());
        EXPECT_TRUE((co_await store.invalidate({ alpha.target.clone(),
                                                 alpha.partition.clone(),
                                                 alpha.scope.clone(),
                                                 alpha.persistent_scope.clone() },
                                               context.clone()))
                        .is_ok());
        EXPECT_EQ((co_await competing.commit({}, context.clone())).unwrap(),
                  http::CommitResult::Conflict);
        EXPECT_TRUE((co_await competing.abort()).is_ok());
        auto old_body = (co_await old.candidates[usize()].open(context.clone())).unwrap();
        EXPECT_EQ((co_await old_body.next()).unwrap().unwrap().as_slice(),
                  "original"_str.as_bytes());
        EXPECT_TRUE((co_await old_body.next()).unwrap().is_none());

        auto canceled = co_await begin(store, alpha, context);
        EXPECT_TRUE((co_await canceled.write(Bytes::copy_from_slice("discard"_str.as_bytes()),
                                             context.clone()))
                        .is_ok());
        canceled.request_abort();
        EXPECT_TRUE((co_await canceled.commit({}, context.clone())).is_err());
        EXPECT_TRUE((co_await canceled.abort()).is_ok());
        EXPECT_TRUE(
            (co_await store.lookup(alpha.clone(), context.clone())).unwrap().candidates.is_empty());
        EXPECT_EQ((co_await store.lookup(beta.clone(), context.clone())).unwrap().candidates.len(),
                  usize(1));
        EXPECT_TRUE((co_await old_body.close()).is_ok());
        EXPECT_TRUE((co_await store.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, EvictsUnpinnedEntriesWithinItsBudget) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-disk-eviction-test"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context = (co_await transfer.output()).unwrap();
        auto store =
            (co_await http::DiskCache::open(
                 runtime.handle(), PathBuf::from(scratch.path()), { .max_bytes = usize(1300) }))
                .unwrap();
        auto    alpha = key("https://example.test/alpha"_str);
        auto    beta  = key("https://example.test/beta"_str);
        Vec<u8> buffer;
        buffer.resize(usize(700), u8(42));
        auto body = Bytes::from_vec(rstd::move(buffer));
        auto a    = co_await begin(store, alpha, context);
        EXPECT_TRUE((co_await a.write(body.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await a.commit({}, context.clone())).unwrap(), http::CommitResult::Published);
        {
            auto pinned = (co_await store.lookup(alpha.clone(), context.clone())).unwrap();
            EXPECT_EQ(pinned.candidates.len(), usize(1));
            auto b      = co_await begin(store, beta, context);
            auto result = co_await b.write(body.clone(), context.clone());
            EXPECT_TRUE(result.is_err());
            EXPECT_TRUE((co_await b.abort()).is_ok());
        }
        auto b = co_await begin(store, beta, context);
        EXPECT_TRUE((co_await b.write(body.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await b.commit({}, context.clone())).unwrap(), http::CommitResult::Published);
        EXPECT_TRUE(
            (co_await store.lookup(alpha.clone(), context.clone())).unwrap().candidates.is_empty());
        EXPECT_EQ((co_await store.lookup(beta.clone(), context.clone())).unwrap().candidates.len(),
                  usize(1));
        EXPECT_TRUE((co_await store.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}
