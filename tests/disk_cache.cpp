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
    Engine          engine;
    http::Client    client;
    http::DiskCache cache;

    auto close() -> coro<empty> {
        EXPECT_TRUE((co_await client.close()).is_ok());
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    }
};

auto open_session(RuntimeHandle          runtime,
                  PathBuf                directory,
                  http::DiskCacheOptions limits  = {},
                  http::StoreFailure     failure = http::StoreFailure::Bypass) -> coro<Session> {
    auto engine = Engine::make(runtime.clone()).unwrap();
    auto native = http::NativeBackend::make(engine.resources()).unwrap();
    auto cache =
        (co_await http::DiskCache::open(runtime.clone(), rstd::move(directory), limits)).unwrap();
    http::ClientConfig config;
    config.policy.cache = http::CacheMode::Default;
    config.cache        = Some(http::CacheBinding::Store(http::StoreBinding::Owned(cache.store())));
    config.persistent_cache_scope = Some("disk-cache-test"_Str);
    config.total_timeout          = Some(Duration::from_secs(u64(5)));
    config.store_failure          = failure;
    auto client = http::Client::make(engine.handle(),
                                     http::BackendBinding::Owned(native.backend()),
                                     rstd::move(config))
                      .unwrap();
    co_return Session { rstd::move(engine), rstd::move(client), rstd::move(cache) };
}

auto get(http::Client&        client,
         u16                  port,
         ref<str>             path,
         ref<str>             variant   = ""_str,
         ref<str>             partition = ""_str,
         http::ExecuteOptions options   = {}) -> coro<rstd::tuple<String, http::CacheObservation>> {
    auto                   url = rstd::format("http://127.0.0.1:{}{}", port, path);
    http::ExecutionRequest request { { lihttpto::Url::parse_http(url.as_str()).unwrap(),
                                       lihttpto::Method::parse("GET"_str).unwrap(),
                                       {} },
                                     http::UploadPlan::empty() };
    if (! variant.is_empty()) request.parts.headers.add("X-Variant"_str, variant).unwrap();
    http::ExecutionObserver observer;
    options.report    = Some(observer.clone());
    options.partition = String::make(partition);
    auto transfer     = client.execute(rstd::move(request), rstd::move(options)).unwrap();
    auto output       = co_await transfer.output();
    if (output.is_err()) rstd::panic { "GET {} failed: {}", path, output.as_ref().unwrap_err() };
    auto response = rstd::move(output).unwrap();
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
    usize fresh {}, vary {}, unchanged {}, conditional {}, no_store {}, redirect {};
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
        auto response = content(variant, "private, must-revalidate"_str);
        response.head.headers.add("Vary"_str, "X-Variant"_str).unwrap();
        response.head.headers.add("Last-Modified"_str, "Wed, 21 Oct 2015 07:28:00 GMT"_str)
            .unwrap();
        co_return Ok(rstd::move(response));
    }
    if (path == "/unchanged"_str || path == "/private-after-validation"_str) {
        ++calls.unchanged;
        auto tag = lihttpto::header_text(request.head().headers, "If-None-Match"_str);
        if (tag == Some("\"cover-v1\""_str)) {
            ++calls.conditional;
            liserveto::Response response;
            response.head.status = lihttpto::StatusCode::make(u16(304)).unwrap();
            response.head.headers.add("Cache-Control"_str, "max-age=600"_str).unwrap();
            response.head.headers.add("ETag"_str, "\"cover-v1\""_str).unwrap();
            if (path == "/private-after-validation"_str) {
                response.head.headers.add("X-Private"_str, "1"_str).unwrap();
            }
            co_return Ok(rstd::move(response));
        }
        auto response = content("validated body"_str, "no-cache"_str);
        response.head.headers.add("ETag"_str, "\"cover-v1\""_str).unwrap();
        co_return Ok(rstd::move(response));
    }
    if (path == "/redirect"_str) {
        ++calls.redirect;
        auto response        = content("redirect"_str);
        response.head.status = lihttpto::StatusCode::make(u16(308)).unwrap();
        response.head.headers.add("Location"_str, "/fresh"_str).unwrap();
        co_return Ok(rstd::move(response));
    }
    ++calls.no_store;
    co_return Ok(content("unstored"_str, "no-store"_str));
}

struct ContextDriver {
    auto run(TransferContext context, OutputSender<TransferContext> output) const
        -> coro<ProtocolCompletion> {
        (void)output.publish(context.clone());
        auto completed = co_await context.delay(Duration::from_secs(u64(20)));
        co_return ProtocolCompletion { rstd::move(completed), RemoteOutcome::NotApplicable };
    }
    void request_stop(StopReason) const {}
    auto release(ReleaseContext) const -> coro<lifetchto::Result<empty>> { co_return Ok(empty {}); }
};

auto key(ref<str> url) -> http::CacheKey {
    return { String::make(url), "GET"_Str, {}, { {}, {} }, Some("direct-store"_Str) };
}

auto write_spec(const http::CacheKey& key, u64 generation) -> http::CacheWriteSpec {
    lihttpto::RequestParts request { lihttpto::Url::parse_http(key.target.as_str()).unwrap(),
                                     lihttpto::Method::parse(key.method.as_str()).unwrap(),
                                     {} };
    lihttpto::ResponseHead head { lihttpto::StatusCode::make(u16(200)).unwrap(), {}, {}, {} };
    head.headers.add("Cache-Control"_str, "max-age=60"_str).unwrap();
    auto policy = lihttpto::CachePolicy::make(head.headers, http::cache_now(), http::cache_now());
    return { key.clone(),
             generation,
             { rstd::move(request), rstd::move(head), {}, rstd::move(policy), {} },
             {} };
}

auto begin(http::DiskCache& store, const http::CacheKey& key, TransferContext& context)
    -> coro<http::CacheWriter> {
    auto generation = (co_await store.lookup(key.clone(), context.clone())).unwrap().generation;
    co_return (co_await store.begin_write(write_spec(key, generation), context.clone())).unwrap();
}
} // namespace

struct PublicStill {
    auto admit(const http::CacheAdmissionContext& context) const -> bool {
        return context.response.status.value() == u16(200) &&
               ! context.response.headers.contains("Vary"_str) &&
               ! (context.wire_response &&
                  context.wire_response->headers.contains("X-Private"_str));
    }
};

namespace rstd
{
template<>
struct Impl<http::CacheAdmission, PublicStill> : ImplBase<PublicStill> {
    auto admit(const http::CacheAdmissionContext& context) const -> bool {
        return this->self().admit(context);
    }
};
} // namespace rstd

TEST(HttpDiskCache, DefersPublicationAndInvalidatesOnlyDeliveredBody) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto       scratch  = rstd::fs::TempDir::make("lifetchto-cache-receipt"_str).unwrap();
        auto       listener = TcpListener::bind(SocketAddr::ipv4_loopback(u16())).unwrap();
        const auto port     = listener.local_addr().unwrap().port();
        auto       shutdown = liserveto::Shutdown::make().unwrap();
        Calls      calls;
        auto       endpoint = liserveto::Endpoint::make([&calls](liserveto::Request request) {
            return respond(rstd::move(request), calls);
        });
        auto       server   = runtime.handle().spawn(
            liserveto::serve(rstd::move(listener),
                             Arc<liserveto::Endpoint>::make(rstd::move(endpoint)),
                             shutdown.clone()));
        auto session      = co_await open_session(runtime.handle(), PathBuf::from(scratch.path()));
        auto with_receipt = [](const http::CacheReceipt& receipt) -> http::ExecuteOptions {
            http::ExecutionPolicy policy;
            policy.cache    = http::CacheMode::Default;
            policy.redirect = Some(http::RedirectPolicy {});
            return { .policy = Some(rstd::move(policy)),
                     .cache_admission =
                         Some(Arc<rstd::dyn<http::CacheAdmission>>::make(PublicStill {})),
                     .cache_after_redirect = false,
                     .cache_receipt        = Some(receipt.clone()) };
        };

        http::CacheReceipt unvalidated;
        auto               pending =
            co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(unvalidated));
        EXPECT_FALSE(pending.get<1>().from_cache());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().published_bytes, u64());
        EXPECT_GT((co_await session.cache.usage()).unwrap().pending_bytes, u64());
        EXPECT_TRUE((co_await unvalidated.confirm()).unwrap());
        EXPECT_FALSE((co_await unvalidated.confirm()).unwrap());

        http::CacheReceipt old_hit;
        auto hit = co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(old_hit));
        EXPECT_TRUE(hit.get<1>().from_cache());
        EXPECT_EQ(calls.fresh, usize(1));
        EXPECT_GT(*hit.get<1>().fresh_until, http::cache_now());

        http::CacheReceipt update;
        auto               refresh = with_receipt(update);
        refresh.policy->cache      = http::CacheMode::Revalidate;
        auto refreshed =
            co_await get(session.client, port, "/fresh"_str, {}, {}, rstd::move(refresh));
        EXPECT_FALSE(refreshed.get<1>().from_cache());
        EXPECT_TRUE((co_await update.confirm()).unwrap());
        EXPECT_FALSE((co_await old_hit.invalidate()).unwrap());
        http::CacheReceipt current_hit;
        auto               current =
            co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(current_hit));
        EXPECT_TRUE(current.get<1>().from_cache());
        EXPECT_TRUE((co_await current_hit.invalidate()).unwrap());

        http::CacheReceipt cleared;
        (void)co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(cleared));
        (co_await session.cache.clear()).unwrap();
        EXPECT_FALSE((co_await cleared.confirm()).unwrap());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());

        http::CacheReceipt aborted;
        (void)co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(aborted));
        aborted.request_abort();
        EXPECT_FALSE((co_await aborted.confirm()).unwrap());

        http::CacheReceipt disabled;
        (void)co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(disabled));
        (co_await session.cache.set_maximum(usize())).unwrap();
        (co_await session.cache.set_maximum(http::DiskCacheOptions {}.max_bytes)).unwrap();
        EXPECT_FALSE((co_await disabled.confirm()).unwrap());

        http::CacheReceipt vary;
        (void)co_await get(session.client, port, "/vary"_str, "test"_str, {}, with_receipt(vary));
        EXPECT_FALSE((co_await vary.confirm()).unwrap());
        http::CacheReceipt redirect;
        auto               redirected =
            co_await get(session.client, port, "/redirect"_str, {}, {}, with_receipt(redirect));
        EXPECT_FALSE(redirected.get<1>().from_cache());
        EXPECT_EQ(redirected.get<0>().as_str(), "fresh"_str);
        EXPECT_FALSE((co_await redirect.confirm()).unwrap());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());
        (void)co_await get(session.client, port, "/fresh"_str);
        const auto         fresh_before_redirect = calls.fresh;
        http::CacheReceipt bypass_warm_target;
        auto               warm_target = co_await get(
            session.client, port, "/redirect"_str, {}, {}, with_receipt(bypass_warm_target));
        EXPECT_FALSE(warm_target.get<1>().from_cache());
        EXPECT_EQ(calls.fresh, fresh_before_redirect + usize(1));
        EXPECT_FALSE((co_await bypass_warm_target.confirm()).unwrap());
        http::CacheReceipt held_hit;
        EXPECT_TRUE(
            (co_await get(session.client, port, "/fresh"_str, {}, {}, with_receipt(held_hit)))
                .get<1>()
                .from_cache());
        (co_await session.cache.clear()).unwrap();
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());

        http::CacheReceipt cold;
        (void)co_await get(session.client, port, "/unchanged"_str, {}, {}, with_receipt(cold));
        EXPECT_TRUE((co_await cold.confirm()).unwrap());
        http::CacheReceipt validates;
        auto               validated =
            co_await get(session.client, port, "/unchanged"_str, {}, {}, with_receipt(validates));
        EXPECT_EQ(validated.get<1>().validation, http::CacheValidation::Confirmed);
        EXPECT_TRUE((co_await validates.invalidate()).unwrap());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());

        http::CacheReceipt before_private;
        (void)co_await get(session.client,
                           port,
                           "/private-after-validation"_str,
                           {},
                           {},
                           with_receipt(before_private));
        EXPECT_TRUE((co_await before_private.confirm()).unwrap());
        http::CacheReceipt private_validation;
        auto               private_response = co_await get(session.client,
                                                           port,
                                                           "/private-after-validation"_str,
                                                           {},
                                                           {},
                                                           with_receipt(private_validation));
        EXPECT_EQ(private_response.get<1>().validation, http::CacheValidation::Confirmed);
        EXPECT_FALSE(private_response.get<1>().fresh_until.is_some());
        EXPECT_FALSE((co_await private_validation.invalidate()).unwrap());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());

        co_await session.close();
        (void)shutdown.request_stop();
        EXPECT_TRUE((co_await rstd::move(server)).unwrap().is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

#if defined(__unix__) || defined(__APPLE__)
TEST(HttpDiskCache, RecoversAndLocksTheOpenedDirectory) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-cache-open-dir"_str).unwrap();
        auto root    = PathBuf::from(scratch.path());
        auto before  = root.join("before"_str);
        auto after   = root.join("after"_str);
        rstd::fs::create_dir(before.as_path()).unwrap();
        auto held = rstd::fs::Dir::open(before.as_path()).unwrap();
        rstd::fs::rename(before.as_path(), after.as_path()).unwrap();
        rstd::fs::create_dir(before.as_path()).unwrap();
        auto decoy     = before.join("part-99"_str);
        auto abandoned = after.join("part-99"_str);
        rstd::fs::write(decoy.as_path(), "keep"_str.as_bytes()).unwrap();
        rstd::fs::write(abandoned.as_path(), "remove"_str.as_bytes()).unwrap();

        auto cache = (co_await http::DiskCache::open(runtime.handle(), rstd::move(held))).unwrap();
        EXPECT_TRUE(rstd::fs::metadata(after.join("lock"_str).as_path()).is_ok());
        EXPECT_TRUE(rstd::fs::metadata(before.join("lock"_str).as_path()).is_err());
        EXPECT_TRUE(rstd::fs::metadata(decoy.as_path()).is_ok());
        EXPECT_TRUE(rstd::fs::metadata(abandoned.as_path()).is_err());
        EXPECT_TRUE((co_await cache.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}
#endif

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
            auto [fresh, fresh_report] = co_await get(
                session.client, port, "/fresh"_str, pass == 0 ? "warm"_str : "cool"_str);
            EXPECT_EQ(fresh.as_str(), "fresh"_str);
            EXPECT_EQ(fresh_report.from_cache(), pass > 0);

            auto [refreshed, revalidation] = co_await get(session.client, port, "/unchanged"_str);
            EXPECT_EQ(refreshed.as_str(), "validated body"_str);
            EXPECT_EQ(revalidation.from_cache(), pass > 0);
            EXPECT_EQ(revalidation.fresh_until.is_some(), pass > 0);
            if (pass > 0)
                EXPECT_EQ(revalidation.validation,
                          pass == 1 ? http::CacheValidation::Confirmed
                                    : http::CacheValidation::NotPerformed);

            auto [unstored, no_store_report] = co_await get(session.client, port, "/no-store"_str);
            EXPECT_EQ(unstored.as_str(), "unstored"_str);
            EXPECT_FALSE(no_store_report.from_cache());
            EXPECT_FALSE(no_store_report.fresh_until.is_some());

            for (auto value : array<ref<str>, 2> { "warm"_str, "cool"_str }) {
                auto [vary, report] = co_await get(session.client, port, "/vary"_str, value);
                EXPECT_EQ(vary.as_str(), value);
                EXPECT_EQ(report.from_cache(), pass > 0);
                EXPECT_GT(report.fresh_until.unwrap_or(i64()), http::cache_now());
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

TEST(HttpDiskCache, KeepsMethodsDistinctForAnOpaqueVariantAndInvalidatesTheirSharedTarget) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-cache-methods"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context    = (co_await transfer.output()).unwrap();
        auto get_key    = key("https://example.test/resource"_str);
        auto head_key   = get_key.clone();
        head_key.method = "HEAD"_Str;
        const array<const http::CacheKey*, 2> addresses { &get_key, &head_key };
        const array<u8, 3>                    variant { u8(0), u8(255), u8('x') };
        {
            auto store =
                (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                    .unwrap();
            for (const auto* address : addresses) {
                auto lookup = (co_await store.lookup(address->clone(), context.clone())).unwrap();
                EXPECT_TRUE(lookup.candidates.is_empty());
                auto spec             = write_spec(*address, lookup.generation);
                spec.metadata.variant = Bytes::copy_from_slice(variant.as_slice());
                auto writer =
                    (co_await store.begin_write(rstd::move(spec), context.clone())).unwrap();
                if (address == &get_key)
                    (co_await writer.write(Bytes::copy_from_slice("data"_str.as_bytes()),
                                           context.clone()))
                        .unwrap();
                EXPECT_EQ((co_await writer.commit({}, context.clone())).unwrap(),
                          http::CommitResult::Published);
            }
            (co_await store.close()).unwrap();
        }
        auto store =
            (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                .unwrap();
        for (const auto* address : addresses) {
            auto lookup = (co_await store.lookup(address->clone(), context.clone())).unwrap();
            EXPECT_EQ(lookup.candidates.len(), usize(1));
            const auto& entry = lookup.candidates[usize()];
            EXPECT_EQ(entry.metadata().request.method.as_ref(), address->method.as_str());
            EXPECT_EQ(entry.metadata().variant.as_slice(), variant.as_slice());
            auto body = (co_await entry.open(context.clone())).unwrap();
            if (address == &get_key)
                EXPECT_EQ((co_await body.next()).unwrap().unwrap().as_slice(),
                          "data"_str.as_bytes());
            EXPECT_TRUE((co_await body.next()).unwrap().is_none());
            EXPECT_TRUE((co_await body.close()).is_ok());
        }
        (co_await store.invalidate({ get_key.target.clone(),
                                     get_key.partition.clone(),
                                     get_key.scope.clone(),
                                     get_key.persistent_scope.clone() },
                                   context.clone()))
            .unwrap();
        EXPECT_TRUE((co_await store.lookup(get_key.clone(), context.clone()))
                        .unwrap()
                        .candidates.is_empty());
        EXPECT_TRUE((co_await store.lookup(head_key.clone(), context.clone()))
                        .unwrap()
                        .candidates.is_empty());
        (co_await store.close()).unwrap();
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, KeepsScopedMetadataInRecoveredSnapshotsAfterClose) {
    using rstd::alloc::SharedAllocator;
    using rstd::alloc::SharedTrackingAllocator;
    using rstd::alloc::VirtualMemoryAllocator;
    auto tracker = SharedTrackingAllocator<VirtualMemoryAllocator>::make(VirtualMemoryAllocator {});
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-cache-allocator"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto               context = (co_await transfer.output()).unwrap();
        auto               address = key("https://example.test/scoped"_str);
        const array<u8, 2> raw { u8('x'), u8(255) };
        {
            auto store = (co_await http::DiskCache::open_in(runtime.handle(),
                                                            PathBuf::from(scratch.path()),
                                                            SharedAllocator::make(tracker.clone())))
                             .unwrap();
            auto baseline = tracker.snapshot().live_bytes;
            auto generation =
                (co_await store.lookup(address.clone(), context.clone())).unwrap().generation;
            auto spec = write_spec(address, generation);
            spec.metadata.request.headers.add("Accept"_str, "image/avif"_str).unwrap();
            spec.metadata.head.reason =
                Some(lihttpto::HeaderValue::make("Saved"_str.as_bytes()).unwrap());
            spec.metadata.head.headers
                .add("X-Raw"_str, lihttpto::HeaderValue::make(raw.as_slice()).unwrap())
                .unwrap();
            auto writer  = (co_await store.begin_write(rstd::move(spec), context.clone())).unwrap();
            auto payload = Bytes::copy_from_slice("scoped content"_str.as_bytes());
            (co_await writer.write(rstd::move(payload), context.clone())).unwrap();
            lihttpto::Headers trailers;
            trailers.add("X-Final"_str, "true"_str).unwrap();
            EXPECT_EQ((co_await writer.commit(rstd::move(trailers), context.clone())).unwrap(),
                      http::CommitResult::Published);
            EXPECT_TRUE(tracker.snapshot().live_bytes > baseline);
            (co_await store.close()).unwrap();
        }
        Option<http::CacheEntry> saved;
        {
            auto recovered =
                (co_await http::DiskCache::open_in(runtime.handle(),
                                                   PathBuf::from(scratch.path()),
                                                   SharedAllocator::make(tracker.clone())))
                    .unwrap();
            auto lookup = (co_await recovered.lookup(address.clone(), context.clone())).unwrap();
            saved       = lookup.candidates.pop();
            (co_await recovered.close()).unwrap();
        }
        EXPECT_TRUE(tracker.snapshot().live_bytes > u64());
        const auto& metadata = saved->metadata();
        EXPECT_EQ(metadata.request.headers.get_unique_text("accept"_str).unwrap().unwrap(),
                  "image/avif"_str);
        EXPECT_EQ(metadata.head.reason->to_str().unwrap(), "Saved"_str);
        EXPECT_EQ(metadata.head.headers.get("x-raw"_str).unwrap()->as_slice(), raw.as_slice());
        EXPECT_EQ(metadata.trailers.get_unique_text("x-final"_str).unwrap().unwrap(), "true"_str);
        auto reader = (co_await saved->open(context.clone())).unwrap();
        EXPECT_EQ((co_await reader.next()).unwrap().unwrap().as_slice(),
                  "scoped content"_str.as_bytes());
        EXPECT_TRUE((co_await reader.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
    EXPECT_EQ(tracker.snapshot().live_bytes, u64());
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

TEST(HttpDiskCache, ClearSeparatesPublishedPendingAndPinnedBytes) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-disk-clear-test"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context = (co_await transfer.output()).unwrap();
        auto store =
            (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                .unwrap();
        auto alpha = key("https://example.test/alpha"_str);
        auto beta  = key("https://example.test/beta"_str);
        auto body  = Bytes::copy_from_slice("old body"_str.as_bytes());
        auto a     = co_await begin(store, alpha, context);
        EXPECT_TRUE((co_await a.write(body.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await a.commit({}, context.clone())).unwrap(), http::CommitResult::Published);

        {
            auto  saved = (co_await store.lookup(alpha.clone(), context.clone())).unwrap();
            auto& entry = saved.candidates[usize()];
            auto  stale = write_spec(beta, saved.generation);
            auto  b     = co_await begin(store, beta, context);
            EXPECT_TRUE((co_await b.write(body.clone(), context.clone())).is_ok());
            auto before = (co_await store.usage()).unwrap();
            EXPECT_GT(before.published_bytes, u64(body.len().to_primitive()));
            EXPECT_EQ(before.pending_bytes, u64(body.len().to_primitive()));
            EXPECT_EQ(before.retired_bytes, u64());

            EXPECT_TRUE((co_await store.clear()).is_ok());
            auto after = (co_await store.usage()).unwrap();
            EXPECT_EQ(after.published_bytes, u64());
            EXPECT_EQ(after.pending_bytes, u64());
            EXPECT_EQ(after.retired_bytes, u64(body.len().to_primitive()));
            EXPECT_EQ(after.total_bytes(), after.retired_bytes);
            EXPECT_TRUE((co_await store.lookup(alpha.clone(), context.clone()))
                            .unwrap()
                            .candidates.is_empty());
            EXPECT_EQ((co_await store.update(
                           entry.id(), saved.generation, entry.metadata().clone(), context.clone()))
                          .unwrap(),
                      http::CommitResult::Conflict);
            EXPECT_TRUE((co_await b.write(body.clone(), context.clone())).is_ok());
            EXPECT_EQ((co_await b.commit({}, context.clone())).unwrap(),
                      http::CommitResult::Conflict);
            auto late = (co_await store.begin_write(rstd::move(stale), context.clone())).unwrap();
            EXPECT_TRUE((co_await late.write(body.clone(), context.clone())).is_ok());
            EXPECT_EQ((co_await late.commit({}, context.clone())).unwrap(),
                      http::CommitResult::Conflict);
            auto response = (co_await entry.open(context.clone())).unwrap();
            EXPECT_EQ((co_await response.next()).unwrap().unwrap().as_slice(), body.as_slice());
            EXPECT_TRUE((co_await response.next()).unwrap().is_none());
            EXPECT_TRUE((co_await response.close()).is_ok());
        }
        EXPECT_EQ((co_await store.usage()).unwrap().total_bytes(), u64());

        auto fresh = co_await begin(store, beta, context);
        EXPECT_TRUE((co_await fresh.write(body.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await fresh.commit({}, context.clone())).unwrap(),
                  http::CommitResult::Published);
        auto clearing = store.clear();
        store.request_close();
        EXPECT_TRUE((co_await rstd::move(clearing)).unwrap_err().is_Closed());
        EXPECT_TRUE((co_await store.usage()).unwrap_err().is_Closed());
        EXPECT_TRUE((co_await store.set_maximum(usize())).unwrap_err().is_Closed());
        EXPECT_TRUE((co_await store.close()).is_ok());
        auto reopened =
            (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                .unwrap();
        EXPECT_EQ(
            (co_await reopened.lookup(beta.clone(), context.clone())).unwrap().candidates.len(),
            usize(1));
        EXPECT_TRUE((co_await reopened.lookup(alpha.clone(), context.clone()))
                        .unwrap()
                        .candidates.is_empty());
        EXPECT_TRUE((co_await reopened.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, ShrinkDiscardsOversizedWritesAndDefersOnlyPinnedBytes) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = rstd::fs::TempDir::make("lifetchto-disk-resize-test"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context = (co_await transfer.output()).unwrap();
        auto store =
            (co_await http::DiskCache::open(runtime.handle(), PathBuf::from(scratch.path())))
                .unwrap();
        auto alpha = key("https://example.test/alpha"_str);
        auto beta  = key("https://example.test/beta"_str);
        auto tiny  = Bytes::copy_from_slice("keep"_str.as_bytes());
        auto a     = co_await begin(store, alpha, context);
        EXPECT_TRUE((co_await a.write(tiny.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await a.commit({}, context.clone())).unwrap(), http::CommitResult::Published);
        auto    published = (co_await store.usage()).unwrap().published_bytes;
        auto    b         = co_await begin(store, beta, context);
        auto    late      = co_await begin(store, beta, context);
        Vec<u8> buffer;
        buffer.resize(usize(published.to_primitive()) + usize(1), u8(42));
        auto oversized = Bytes::from_vec(rstd::move(buffer));
        EXPECT_TRUE((co_await b.write(oversized.clone(), context.clone())).is_ok());
        auto keep = usize(published.to_primitive());
        EXPECT_TRUE((co_await store.set_maximum(keep)).is_ok());
        auto reduced = (co_await store.usage()).unwrap();
        EXPECT_EQ(reduced.maximum_bytes, keep);
        EXPECT_EQ(reduced.published_bytes, published);
        EXPECT_EQ(reduced.pending_bytes, u64());
        EXPECT_TRUE((co_await b.write(tiny.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await b.commit({}, context.clone())).unwrap(), http::CommitResult::Conflict);
        EXPECT_TRUE((co_await late.write(oversized.clone(), context.clone())).is_ok());
        EXPECT_EQ((co_await late.commit({}, context.clone())).unwrap(),
                  http::CommitResult::Conflict);
        auto next = co_await begin(store, beta, context);
        EXPECT_TRUE((co_await next.write(rstd::move(oversized), context.clone()))
                        .unwrap_err()
                        .is_TooLarge());
        EXPECT_TRUE((co_await next.abort()).is_ok());

        {
            auto pinned = (co_await store.lookup(alpha.clone(), context.clone())).unwrap();
            EXPECT_TRUE((co_await store.set_maximum(usize(1))).is_ok());
            EXPECT_EQ((co_await store.usage()).unwrap().total_bytes(), published);
            auto response = (co_await pinned.candidates[usize()].open(context.clone())).unwrap();
            EXPECT_EQ((co_await response.next()).unwrap().unwrap().as_slice(), tiny.as_slice());
            EXPECT_TRUE((co_await response.next()).unwrap().is_none());
            EXPECT_TRUE((co_await response.close()).is_ok());
        }
        EXPECT_EQ((co_await store.usage()).unwrap().total_bytes(), u64());
        EXPECT_TRUE((co_await store.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, ZeroCapacityBypassesTheStoreWithStrictFailurePolicy) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto  scratch  = rstd::fs::TempDir::make("lifetchto-disk-disabled-test"_str).unwrap();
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
        auto session = co_await open_session(runtime.handle(),
                                             PathBuf::from(scratch.path()),
                                             { .max_bytes = usize() },
                                             http::StoreFailure::Fail);
        struct Case {
            usize limit;
            bool  hit;
        };
        for (auto test : array<Case, 4> { Case { usize(), false },
                                          Case { usize(4096), false },
                                          Case { usize(4096), true },
                                          Case { usize(), false } }) {
            EXPECT_TRUE((co_await session.cache.set_maximum(test.limit)).is_ok());
            auto [value, report] = co_await get(session.client, port, "/fresh"_str);
            EXPECT_EQ(value.as_str(), "fresh"_str);
            EXPECT_EQ(report.from_cache(), test.hit);
        }
        EXPECT_EQ(calls.fresh, usize(3));
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());
        co_await session.close();
        auto reopened = co_await open_session(runtime.handle(), PathBuf::from(scratch.path()));
        auto [value, report] = co_await get(reopened.client, port, "/fresh"_str);
        EXPECT_EQ(value.as_str(), "fresh"_str);
        EXPECT_FALSE(report.from_cache());
        co_await reopened.close();
        (void)shutdown.request_stop();
        EXPECT_TRUE((co_await rstd::move(server)).unwrap().is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, ClearingDuringOriginResponseKeepsStrictTransfersReadable) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch  = rstd::fs::TempDir::make("lifetchto-disk-clear-origin-test"_str).unwrap();
        auto listener = TcpListener::bind(SocketAddr::ipv4_loopback(u16())).unwrap();
        auto port     = listener.local_addr().unwrap().port();
        auto shutdown = liserveto::Shutdown::make().unwrap();
        auto session  = co_await open_session(
            runtime.handle(), PathBuf::from(scratch.path()), {}, http::StoreFailure::Fail);
        Calls calls;
        bool  clear_before_reply {};
        auto  endpoint = liserveto::Endpoint::make(
            [&](liserveto::Request request) -> coro<liserveto::ResponseResult> {
                if (clear_before_reply) EXPECT_TRUE((co_await session.cache.clear()).is_ok());
                co_return co_await respond(rstd::move(request), calls);
            });
        auto server = runtime.handle().spawn(
            liserveto::serve(rstd::move(listener),
                             Arc<liserveto::Endpoint>::make(rstd::move(endpoint)),
                             shutdown.clone()));

        auto [first, miss] = co_await get(session.client, port, "/unchanged"_str);
        EXPECT_EQ(first.as_str(), "validated body"_str);
        EXPECT_FALSE(miss.from_cache());
        clear_before_reply           = true;
        auto [validated, validation] = co_await get(session.client, port, "/unchanged"_str);
        EXPECT_EQ(validated.as_str(), "validated body"_str);
        EXPECT_TRUE(validation.from_cache());
        EXPECT_EQ(validation.validation, http::CacheValidation::Confirmed);
        EXPECT_EQ(calls.conditional, usize(1));
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());

        auto [fresh, late_write] = co_await get(session.client, port, "/fresh"_str);
        EXPECT_EQ(fresh.as_str(), "fresh"_str);
        EXPECT_FALSE(late_write.from_cache());
        EXPECT_EQ((co_await session.cache.usage()).unwrap().total_bytes(), u64());
        clear_before_reply     = false;
        auto [uncached, after] = co_await get(session.client, port, "/unchanged"_str);
        EXPECT_EQ(uncached.as_str(), "validated body"_str);
        EXPECT_FALSE(after.from_cache());
        EXPECT_EQ(calls.conditional, usize(1));

        co_await session.close();
        (void)shutdown.request_stop();
        EXPECT_TRUE((co_await rstd::move(server)).unwrap().is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}

TEST(HttpDiskCache, ClearReturnsRemovalFailureAndRetainsUsageUntilRetry) {
    namespace fs = rstd::fs;
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto run     = [&]() -> coro<empty> {
        auto scratch = fs::TempDir::make("lifetchto-disk-cleanup-error-test"_str).unwrap();
        auto engine  = Engine::make(runtime.handle()).unwrap();
        auto transfer =
            engine.submit(PreparedOperation<TransferContext>::make(ContextDriver {})).unwrap();
        auto context   = (co_await transfer.output()).unwrap();
        auto directory = PathBuf::from(scratch.path());
        auto store = (co_await http::DiskCache::open(runtime.handle(), directory.clone())).unwrap();
        auto entry = key("https://example.test/cache"_str);
        auto writer = co_await begin(store, entry, context);
        auto data   = Bytes::copy_from_slice("body"_str.as_bytes());
        EXPECT_TRUE((co_await writer.write(data.clone(), context.clone())).is_ok());

        auto staged = directory.join("part-1"_str);
        auto saved  = directory.join("saved"_str);
        EXPECT_TRUE(fs::rename(staged.as_path(), saved.as_path()).is_ok());
        EXPECT_TRUE(fs::create_dir(staged.as_path()).is_ok());
        EXPECT_TRUE((co_await store.clear()).unwrap_err().is_Extension());
        auto usage = (co_await store.usage()).unwrap();
        EXPECT_EQ(usage.published_bytes, u64());
        EXPECT_EQ(usage.pending_bytes, u64());
        EXPECT_EQ(usage.retired_bytes, u64(data.len().to_primitive()));
        EXPECT_EQ(usage.total_bytes(), usage.retired_bytes);
        EXPECT_EQ((co_await writer.commit({}, context.clone())).unwrap(),
                  http::CommitResult::Conflict);
        EXPECT_TRUE(fs::remove_dir(staged.as_path()).is_ok());
        EXPECT_TRUE(fs::rename(saved.as_path(), staged.as_path()).is_ok());
        EXPECT_TRUE((co_await store.clear()).is_ok());
        EXPECT_EQ((co_await store.usage()).unwrap().total_bytes(), u64());
        EXPECT_TRUE((co_await store.close()).is_ok());
        (void)co_await transfer.control().close();
        EXPECT_TRUE((co_await engine.close()).is_ok());
        co_return empty {};
    };
    runtime.block_on(run());
}
