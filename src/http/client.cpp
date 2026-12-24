module lifetchto.http;
import :client;
using namespace rstd::prelude;
using namespace rstd::literals;
namespace lifetchto::http
{
struct DeferredCacheWrite {
    Arc<CacheWriter>  writer;
    TransferContext   context;
    lihttpto::Headers trailers;
};
struct CacheReceiptFields {
    Option<DeferredCacheWrite>                       pending;
    Option<Arc<rstd::dyn<Fn<coro<Result<bool>>()>>>> hit;
    Option<Arc<CacheWriter>>                         in_use;
    bool                                             aborted {};
};
struct CacheReceiptState {
    rstd::sync::Mutex<CacheReceiptFields> fields { CacheReceiptFields {} };
};
struct CacheReceiptAccess {
    static auto defer(const CacheReceipt& receipt, DeferredCacheWrite write) -> bool {
        auto f = receipt.state_->fields.lock().unwrap();
        if (f->aborted || f->pending || f->hit) return false;
        f->pending = Some(rstd::move(write));
        return true;
    }
    static void set_hit(const CacheReceipt& receipt, const CacheEntry& hit) {
        auto f = receipt.state_->fields.lock().unwrap();
        if (! f->aborted && ! f->pending) f->hit = hit.invalidator_.clone();
    }
};
namespace
{
struct Confirmation {
    Arc<CacheReceiptState> state;
    ~Confirmation() {
        auto f = state->fields.lock().unwrap();
        if (f->in_use) (*f->in_use)->request_abort();
        f->in_use = None();
    }
};
auto confirm_cache_receipt(Arc<CacheReceiptState> state) -> coro<Result<bool>> {
    auto pending = [&] {
        auto f = state->fields.lock().unwrap();
        if (f->pending) f->in_use = Some(f->pending->writer.clone());
        return f->pending.take();
    }();
    if (! pending) co_return Ok(false);
    Confirmation completion { state.clone() };
    auto         completed = co_await pending->context.control().wait();
    if (completed->logical.result.is_err() || pending->context.cancellation().is_canceled() ||
        state->fields.lock().unwrap()->aborted) {
        (void)co_await pending->writer->abort();
        co_return Ok(false);
    }
    auto outcome =
        co_await pending->writer->commit(rstd::move(pending->trailers), pending->context.clone());
    if (outcome.is_err() || *outcome == CommitResult::Conflict)
        (void)co_await pending->writer->abort();
    co_return rstd::move(outcome).map([](CommitResult result) {
        return result == CommitResult::Published;
    });
}
auto invalidate_cache_receipt(Arc<CacheReceiptState> state) -> coro<Result<bool>> {
    auto hit = state->fields.lock().unwrap()->hit.take();
    if (! hit) co_return Ok(false);
    co_return co_await (**hit)();
}
} // namespace
CacheReceipt::CacheReceipt(Arc<CacheReceiptState> state): state_(rstd::move(state)) {
}
CacheReceipt::CacheReceipt(): state_(Arc<CacheReceiptState>::make()) {
}
CacheReceipt::CacheReceipt(CacheReceipt&&)                    = default;
auto CacheReceipt::operator=(CacheReceipt&&) -> CacheReceipt& = default;
CacheReceipt::~CacheReceipt()                                 = default;
auto CacheReceipt::clone() const -> CacheReceipt {
    return CacheReceipt(state_.clone());
}
auto CacheReceipt::confirm() const -> coro<Result<bool>> {
    return confirm_cache_receipt(state_.clone());
}
auto CacheReceipt::invalidate() const -> coro<Result<bool>> {
    return invalidate_cache_receipt(state_.clone());
}
void CacheReceipt::request_abort() const {
    auto f     = state_->fields.lock().unwrap();
    f->aborted = true;
    if (f->pending) f->pending->writer->request_abort();
    if (f->in_use) (*f->in_use)->request_abort();
    f->pending = None();
    f->hit     = None();
}
auto observe(Arc<ExecutionObserverState> state) -> coro<Result<ExecutionReport>> {
    Option<TransferControl> control;
    {
        auto f = state->fields.lock().unwrap();
        if (f->control.is_none()) co_return Err(Error::Closed());
        control = Some(f->control->clone());
    }
    auto report         = co_await control->wait();
    auto f              = state->fields.lock().unwrap();
    auto facts          = f->facts.clone();
    facts.body_progress = f->body_progress.snapshot();
    co_return Ok(ExecutionReport { rstd::move(facts), rstd::move(report) });
}
auto ExecutionObserver::wait() const -> coro<Result<ExecutionReport>> {
    return observe(state_.clone());
}
struct ClientFields {
    usize handles { 1 };
    bool  closed {};
};
struct ClientState {
    TransferScope                   scope;
    BackendBinding                  binding;
    Arc<rstd::dyn<ExchangeBackend>> backend;
    ClientConfig                    config;
    rstd::sync::Mutex<ClientFields> fields { ClientFields {} };
    ClientState(TransferScope scope, BackendBinding binding, ClientConfig config)
        : scope(rstd::move(scope)),
          binding(rstd::move(binding)),
          backend(this->binding.backend()),
          config(rstd::move(config)) {}
};
auto Client::capabilities() const -> BackendCapabilities {
    return state_->backend->capabilities();
}
void stop_http_client(const Arc<ClientState>& state) {
    if (! state) return;
    {
        auto f    = state->fields.lock().unwrap();
        f->closed = true;
    }
    state->scope.request_close();
    if (state->binding.is_Owned()) state->backend->request_close();
    if (state->config.cache.is_some() && state->config.cache->is_Store() &&
        state->config.cache->as_Store().value.is_Owned())
        state->config.cache->as_Store().value.store()->request_close();
    if (state->config.cookies.is_some() && state->config.cookies->is_Owned())
        state->config.cookies->jar()->request_close();
}
void drop_http_client(const Arc<ClientState>& state) {
    if (! state) return;
    bool last;
    {
        auto f = state->fields.lock().unwrap();
        last   = --f->handles == usize();
    }
    if (last) stop_http_client(state);
}
auto finish_http_client(Arc<ClientState> state) -> coro<Result<empty>> {
    stop_http_client(state);
    (void)co_await state->scope.close();
    if (state->binding.is_Owned()) {
        auto closed = co_await state->backend->close();
        if (closed.is_err()) state->scope.record_cleanup_error(rstd::move(closed).unwrap_err());
    }
    if (state->config.cache.is_some() && state->config.cache->is_Store() &&
        state->config.cache->as_Store().value.is_Owned()) {
        auto closed = co_await state->config.cache->as_Store().value.store()->close();
        if (closed.is_err()) state->scope.record_cleanup_error(rstd::move(closed).unwrap_err());
    }
    if (state->config.cookies.is_some() && state->config.cookies->is_Owned()) {
        auto closed = co_await state->config.cookies->jar()->close();
        if (closed.is_err()) state->scope.record_cleanup_error(rstd::move(closed).unwrap_err());
    }
    co_return Ok(empty {});
}
struct ClientOwner {
    Arc<ClientState> state;
    void             request_stop(StopReason) const { stop_http_client(state); }
    auto             release(ReleaseContext) const -> coro<Result<empty>> {
        return finish_http_client(state.clone());
    }
};
struct BodyOwner {
    BodyCleanup control;
    void        request_stop(StopReason reason) const { control.cancel(reason); }
    auto        release(ReleaseContext) const -> coro<Result<empty>> { return control.close(); }
};
struct LogicalFields {
    Option<BodyControl> body;
};
struct LogicalState {
    Arc<ClientState> client;
    // The driver runs and releases in sequence. Rejection returns the request before either runs.
    mutable Option<ExecutionRequest> request;
    ExecuteOptions                   options;
    mutable ExecutionPolicy          policy;
    Arc<ExecutionObserverState>      report;
    mutable Vec<Error>               release_errors;
    rstd::sync::Mutex<LogicalFields> fields { LogicalFields {} };
    LogicalState(Arc<ClientState>            client,
                 ExecutionRequest            request,
                 ExecuteOptions              options,
                 ExecutionPolicy             policy,
                 Arc<ExecutionObserverState> report)
        : client(rstd::move(client)),
          request(Some(rstd::move(request))),
          options(rstd::move(options)),
          policy(rstd::move(policy)),
          report(rstd::move(report)) {}
};
auto equal_fields(const lihttpto::Headers& a,
                  const lihttpto::Headers& b,
                  ref<str>                 name) noexcept(! rstd::panic_::can_unwind) -> bool {
    auto left = a.get_all(name), right = b.get_all(name);
    if (left.len() != right.len()) return false;
    for (usize i; i < left.len(); ++i)
        if (left[i]->as_slice() != right[i]->as_slice()) return false;
    return true;
}
auto cache_key(const PreparedExchange& prepared,
               ref<str>                partition,
               const Option<String>&   persistent_scope) -> CacheKey {
    const auto& parts = prepared.parts();
    return { rstd::format("{}{}", parts.url.http_origin()->serialize(), parts.url.request_target()),
             String::make(parts.method.as_ref()),
             String::make(partition),
             prepared.cache_scope().clone(),
             prepared.target().route.is_none() && prepared.proxy().is_none()
                 ? persistent_scope.clone()
                 : None<String>() };
}
auto cache_target(const CacheKey& key) noexcept(! rstd::panic_::can_unwind) -> CacheTarget {
    return {
        key.target.clone(), key.partition.clone(), key.scope.clone(), key.persistent_scope.clone()
    };
}
auto caching_request(const lihttpto::RequestParts& parts,
                     const UploadMetadata&         upload,
                     const lihttpto::CacheControl& fields) noexcept(! rstd::panic_::can_unwind)
    -> bool {
    return (parts.method.as_ref() == "GET"_str || parts.method.as_ref() == "HEAD"_str) &&
           upload.length == Some(u64()) && ! fields.no_store && ! fields.invalid &&
           ! parts.headers.contains("authorization"_str) &&
           ! parts.headers.contains("cookie"_str) && ! parts.headers.contains("range"_str) &&
           ! parts.headers.contains("if-match"_str) &&
           ! parts.headers.contains("if-unmodified-since"_str) &&
           ! parts.headers.contains("if-none-match"_str) &&
           ! parts.headers.contains("if-modified-since"_str);
}
auto permits_heuristic(u16 status) noexcept(! rstd::panic_::can_unwind) -> bool {
    return status == u16(200) || status == u16(203) || status == u16(204) || status == u16(301) ||
           status == u16(308);
}
auto storable_status(u16                          status,
                     const lihttpto::CachePolicy& policy) noexcept(! rstd::panic_::can_unwind)
    -> bool {
    if (permits_heuristic(status) || status == u16(404) || status == u16(405) ||
        status == u16(410) || status == u16(414) || status == u16(501))
        return true;
    if (status != u16(302) && status != u16(303) && status != u16(307)) return false;
    return policy.fields.control.max_age.is_some() || policy.fields.expires.is_some() ||
           policy.fields.control.public_response || policy.fields.control.private_response;
}
auto newer_response(const lihttpto::CachePolicy& left,
                    const lihttpto::CachePolicy& right) noexcept(! rstd::panic_::can_unwind)
    -> bool {
    auto left_date  = left.fields.date.is_some() ? *left.fields.date : left.date_anchor;
    auto right_date = right.fields.date.is_some() ? *right.fields.date : right.date_anchor;
    return left_date == right_date ? left.response_time > right.response_time
                                   : left_date > right_date;
}
auto conditional_request(const lihttpto::RequestParts& request, const lihttpto::CacheFields& fields)
    -> Option<lihttpto::RequestParts> {
    auto date = fields.last_modified.is_some() ? lihttpto::format_http_date(*fields.last_modified)
                                               : None<String>();
    if (fields.etag.is_none() && date.is_none()) return None();
    auto conditional = request.clone();
    if (fields.etag.is_some())
        conditional.headers.set("If-None-Match"_str, fields.etag->as_str()).unwrap();
    if (date.is_some()) conditional.headers.set("If-Modified-Since"_str, date->as_str()).unwrap();
    return Some(rstd::move(conditional));
}
auto matching_validation(const CacheMetadata& metadata, const lihttpto::Headers& update) -> bool {
    const auto& fields = metadata.policy.fields;
    if (update.contains("etag"_str)) {
        auto value = lihttpto::header_text(update, "etag"_str);
        if (value.is_none() || fields.etag.is_none()) return false;
        auto actual   = lihttpto::EntityTag::parse(value->trim_ascii().as_bytes());
        auto expected = lihttpto::EntityTag::parse(fields.etag->as_str().as_bytes());
        return actual.is_ok() && expected.is_ok() &&
               (actual->is_weak() ? actual->weak_eq(*expected) : actual->strong_eq(*expected));
    }
    if (update.contains("last-modified"_str)) {
        auto value = lihttpto::header_text(update, "last-modified"_str);
        return value.is_some() && fields.last_modified.is_some() &&
               lihttpto::http_date(*value) == fields.last_modified;
    }
    return true;
}
auto variant_key(const lihttpto::CacheFields& fields, const lihttpto::Headers& request) -> Bytes {
    Vec<u8> bytes;
    for (const auto& name : fields.vary) {
        auto prefix = rstd::format("{}:", name.len());
        bytes.extend_from_slice(prefix.as_str().as_bytes());
        bytes.extend_from_slice(name.as_str().as_bytes());
        auto values = request.get_all(name.as_str());
        prefix      = rstd::format("{}:", values.len());
        bytes.extend_from_slice(prefix.as_str().as_bytes());
        for (auto value : values) {
            prefix = rstd::format("{}:", value->as_slice().len());
            bytes.extend_from_slice(prefix.as_str().as_bytes());
            bytes.extend_from_slice(value->as_slice());
        }
    }
    return Bytes::copy_from_slice(bytes.as_slice());
}
void record_attempt(const Arc<LogicalState>&      state,
                    const lihttpto::RequestParts& parts,
                    Option<u16>                   status,
                    const Arc<TransferReport>&    report) noexcept(! rstd::panic_::can_unwind) {
    auto f = state->report->fields.lock().unwrap();
    ++f->facts.attempts;
    if (f->facts.history.len() < usize(64))
        f->facts.history.push({ String::make(parts.url.as_ref()),
                                status,
                                report->logical.remote,
                                report->progress,
                                report->logical.result.is_err()
                                    ? Some(report->logical.result.as_ref().unwrap_err().clone())
                                    : None<FailureReport>() });
    else
        f->facts.history_truncated = true;
}
auto drain_response(ResponseBody body, usize limit, Duration timeout, TransferContext context)
    -> coro<Result<empty>> {
    auto reading = [body = rstd::move(body), limit]() mutable -> coro<Result<empty>> {
        usize read {};
        for (;;) {
            auto next = co_await body.next();
            if (next.is_err()) co_return Err(rstd::move(next).unwrap_err());
            if (next->is_none()) co_return Ok(empty {});
            if ((**next).len() > limit - read) {
                body.cancel();
                co_return Err(Error::TooLarge());
            }
            read += (**next).len();
        }
    };
    auto ready =
        co_await rstd::async::select(reading().into_future(), context.delay(timeout).into_future());
    if (ready.is_left()) co_return rstd::move(ready).unwrap_left();
    co_return Err(Error::Timeout());
}
auto retry_delay(const RetryPolicy& policy, usize retries, Option<ref<lihttpto::ResponseHead>> head)
    -> Result<Duration> {
    auto cap = policy.max_backoff.as_millis();
    auto ms  = rstd::cmp::min(policy.backoff.as_millis(), cap);
    for (usize i; i < retries && i < usize(32); ++i)
        ms = ms > cap / u64(2) ? cap : rstd::cmp::min(cap, ms * u64(2));
    if (! policy.jitter.is_zero()) {
        array<u8, 8> random {};
        auto         filled = rstd::random::fill_secure(random.as_mut_slice());
        if (filled.is_err()) return Err(Error::Connect(rstd::move(filled).unwrap_err()));
        u64 value {};
        for (auto byte : random)
            value = (value << u64(8)) | u64(static_cast<u8>(byte).to_primitive());
        auto extra = value % (policy.jitter.as_millis() + u64(1));
        ms         = extra > cap - ms ? cap : ms + extra;
    }
    auto wait = Duration::from_millis(ms);
    if (head.is_some() && policy.respect_retry_after) {
        auto parsed = lihttpto::retry_after((*head)->headers);
        if (parsed.is_ok() && parsed->is_some()) {
            auto seconds = (**parsed).delay(cache_now());
            auto server  = Duration::from_secs(u64(seconds.to_primitive()));
            if (server > wait) wait = server;
        }
    }
    return Ok(wait);
}
auto method_allowed(const RetryPolicy&      policy,
                    const lihttpto::Method& method) noexcept(! rstd::panic_::can_unwind) -> bool {
    if (policy.business_idempotent) return true;
    for (const auto& text : policy.methods)
        if (text.as_str() == method.as_ref()) return true;
    return false;
}
auto status_allowed(const RetryPolicy& policy, u16 status) noexcept(! rstd::panic_::can_unwind)
    -> bool {
    for (auto value : policy.statuses)
        if (value == status) return true;
    return false;
}
auto decide_retry(const RetryPolicy&                  policy,
                  const lihttpto::RequestParts&       parts,
                  Option<ref<Error>>                  error,
                  Option<ref<lihttpto::ResponseHead>> head,
                  RemoteOutcome                       remote,
                  usize                               retries,
                  usize                               classified) -> Result<RetryDecision> {
    if (retries >= policy.max_retries) return Ok(RetryDecision {});
    bool retry = false;
    if (error.is_some())
        retry = classified < policy.connect_retries &&
                ((*error)->is_Connect() || (*error)->is_Resolve()) &&
                (remote == RemoteOutcome::NotDispatched || method_allowed(policy, parts.method));
    else
        retry = head.is_some() && classified < policy.status_retries &&
                status_allowed(policy, (*head)->status.value()) &&
                method_allowed(policy, parts.method);
    if (! retry && policy.decider.is_none()) return Ok(RetryDecision {});
    auto delay = retry_delay(policy, retries, head);
    if (delay.is_err()) return Err(rstd::move(delay).unwrap_err());
    if (policy.decider.is_some())
        return (*policy.decider)
            ->decide({ parts,
                       error.is_some() ? &**error : nullptr,
                       head.is_some() ? &**head : nullptr,
                       remote,
                       retries,
                       *delay });
    return Ok(RetryDecision { retry, *delay });
}
struct TapFields {
    bool active { true }, canceled {}, attempt_failed {}, store_failed {}, handed_off {};
};
struct TapState {
    ResponseBody                 body;
    Arc<CacheWriter>             writer;
    TransferControl              attempt;
    TransferContext              context;
    StoreFailure                 failure;
    Option<CacheReceipt>         receipt;
    rstd::sync::Mutex<TapFields> fields { TapFields {} };
    TapState(ResponseBody         body,
             CacheWriter          writer,
             TransferControl      attempt,
             TransferContext      context,
             StoreFailure         failure,
             Option<CacheReceipt> receipt)
        : body(rstd::move(body)),
          writer(Arc<CacheWriter>::make(rstd::move(writer))),
          attempt(rstd::move(attempt)),
          context(rstd::move(context)),
          failure(failure),
          receipt(rstd::move(receipt)) {}
};
auto tap_next(Arc<TapState> state) -> coro<Result<Option<Bytes>>> {
    auto result = co_await state->body.next();
    if (result.is_err()) {
        state->writer->request_abort();
        co_return Err(rstd::move(result).unwrap_err());
    }
    bool active;
    {
        auto f = state->fields.lock().unwrap();
        active = f->active && ! f->canceled;
    }
    if (! active) co_return rstd::move(result);
    if (result->is_some()) {
        auto written = co_await state->writer->write((**result).clone(), state->context.clone());
        if (written.is_err()) {
            {
                auto f          = state->fields.lock().unwrap();
                f->active       = false;
                f->store_failed = true;
            }
            state->writer->request_abort();
            if (state->failure == StoreFailure::Fail) {
                state->body.cancel();
                co_return Err(rstd::move(written).unwrap_err());
            }
        }
    } else {
        auto report = co_await state->attempt.wait();
        if (report->logical.result.is_err()) {
            state->writer->request_abort();
            state->fields.lock().unwrap()->attempt_failed = true;
            // The attempt owner forwards the original failure after the body is released.
            co_return Err(Error::Closed());
        }
        auto trailers = state->body.trailers();
        if (trailers.is_err()) {
            state->writer->request_abort();
            if (trailers.as_ref().unwrap_err().is_Unsupported()) {
                (void)co_await state->writer->abort();
                state->fields.lock().unwrap()->active = false;
                co_return rstd::move(result);
            }
            co_return Err(rstd::move(trailers).unwrap_err());
        }
        auto stored_trailers = trailers->is_some() ? lihttpto::cache_response_headers(**trailers)
                                                   : lihttpto::Headers {};
        if (state->receipt) {
            auto f    = state->fields.lock().unwrap();
            f->active = false;
            f->handed_off =
                ! f->canceled &&
                CacheReceiptAccess::defer(
                    *state->receipt,
                    { state->writer.clone(), state->context.clone(), rstd::move(stored_trailers) });
            if (! f->handed_off) state->writer->request_abort();
            co_return rstd::move(result);
        }
        auto committed =
            co_await state->writer->commit(rstd::move(stored_trailers), state->context.clone());
        {
            auto f          = state->fields.lock().unwrap();
            f->active       = false;
            f->store_failed = committed.is_err();
        }
        if (committed.is_err() || *committed == CommitResult::Conflict) {
            (void)co_await state->writer->abort();
            if (committed.is_err() && state->failure == StoreFailure::Fail)
                co_return Err(rstd::move(committed).unwrap_err());
        }
    }
    co_return rstd::move(result);
}
struct TapSource {
    Arc<TapState> state;
    auto          next() const -> coro<Result<Option<Bytes>>> { return tap_next(state.clone()); }
    auto trailers() const -> Result<Option<lihttpto::Headers>> { return state->body.trailers(); }
    void cancel() const {
        {
            auto f      = state->fields.lock().unwrap();
            f->canceled = true;
            f->active   = false;
            if (! f->handed_off) state->writer->request_abort();
        }
        state->body.cancel();
    }
    auto close() const -> coro<Result<empty>> {
        (void)co_await state->body.close();
        auto       closed = state->body.take_close_result();
        Vec<Error> errors;
        if (closed.is_some() && closed->is_err()) errors.push(rstd::move(*closed).unwrap_err());
        bool handed_off;
        {
            auto f     = state->fields.lock().unwrap();
            handed_off = f->handed_off;
        }
        if (! handed_off) {
            auto aborted = co_await state->writer->abort();
            if (aborted.is_err()) errors.push(rstd::move(aborted).unwrap_err());
        }
        co_return collect_errors(rstd::move(errors));
    }
};
struct LogicalDriver {
    Arc<LogicalState> state;
    auto              run(TransferContext context, OutputSender<ResponseMessage> output) const
        -> coro<ProtocolCompletion>;
    void request_stop(StopReason reason) const {
        Option<BodyControl> body;
        {
            auto f = state->fields.lock().unwrap();
            if (f->body.is_some()) body = Some(f->body->clone());
        }
        if (body.is_some()) body->cancel(reason);
    }
    auto release(ReleaseContext) const -> coro<Result<empty>> {
        if (state->request.is_some()) {
            auto closed = co_await state->request->body.close();
            if (closed.is_err()) state->release_errors.push(rstd::move(closed).unwrap_err());
        }
        co_return collect_errors(rstd::exchange(state->release_errors, Vec<Error> {}));
    }
};
struct Redirect {
    lihttpto::Url target;
    bool          cross_origin;
    bool          rewrite_get;
};
auto plan_redirect(const ExecutionPolicy&        policy,
                   const ExecutionRequest&       request,
                   const lihttpto::ResponseHead& head,
                   slice<String>                 visited,
                   usize                         hops) -> Result<Option<Redirect>> {
    if (policy.redirect.is_none()) return Ok(None());
    auto target = lihttpto::redirect_target(head, request.parts.url);
    if (target.is_err()) return Err(Error::Redirect("invalid redirect target"_Str));
    if (target->is_none()) return Ok(None());

    const auto& settings = *policy.redirect;
    auto        action   = RedirectAction::Follow;
    if (settings.decider.is_some()) {
        auto chosen = (*settings.decider)->decide({ request.parts, head, **target, hops });
        if (chosen.is_err()) return Err(rstd::move(chosen).unwrap_err());
        action = *chosen;
    }
    if (action == RedirectAction::Return) return Ok(None());
    auto next         = rstd::move(**target);
    bool cross_origin = ! request.parts.url.same_http_origin(next);
    bool downgraded =
        request.parts.url.scheme() == Some("https"_str) && next.scheme() == Some("http"_str);
    bool loop {};
    for (const auto& item : visited)
        if (item.as_str() == next.as_ref()) loop = true;
    if (action == RedirectAction::Fail || hops >= settings.max_hops || loop ||
        next.http_origin().is_none() || next.userinfo().is_some() ||
        (cross_origin && ! settings.allow_cross_origin) ||
        (downgraded && ! settings.allow_https_downgrade))
        return Err(Error::Redirect("redirect refused by policy or limit"_Str));

    const auto status      = head.status.value();
    const auto method      = request.parts.method.as_ref();
    bool       rewrite_get = (status == u16(303) && method != "HEAD"_str) ||
                             ((status == u16(301) || status == u16(302)) && method == "POST"_str &&
                              settings.rewrite_post_301_302);
    if (! rewrite_get && ! request.body.replayable()) return Err(Error::ReplayUnavailable());
    return Ok(Some(Redirect { rstd::move(next), cross_origin, rewrite_get }));
}
struct CachedHop {
    lihttpto::ResponseHead head;
    i64                    age;
    ResponseBody           body;
    bool                   validated {};
    Option<i64>            fresh_until;
    Option<CacheEntry>     hit;
};
auto freshness_deadline(const lihttpto::CachePolicy&  policy,
                        i64                           now,
                        const lihttpto::CacheControl& request,
                        bool heuristic) noexcept(! rstd::panic_::can_unwind) -> Option<i64> {
    if (! policy.fresh(now, request, heuristic)) return None();
    auto limit = policy.lifetime(heuristic);
    if (request.max_age) limit = rstd::cmp::min(limit, *request.max_age);
    return now.checked_add(limit - policy.age(now));
}
struct EmptyResponseSource {
    auto next() const -> coro<Result<Option<Bytes>>> { co_return Ok(None()); }
    auto trailers() const -> Result<Option<lihttpto::Headers>> { return Ok(None()); }
    void cancel() const {}
    auto close() const -> coro<Result<empty>> { co_return Ok(empty {}); }
};
} // namespace lifetchto::http
namespace rstd
{
template<>
struct Impl<lifetchto::ManagedResource, lifetchto::http::ClientOwner>
    : ImplBase<lifetchto::http::ClientOwner> {
    void request_stop(lifetchto::StopReason reason) const { this->self().request_stop(reason); }
    auto release(lifetchto::ReleaseContext context) const { return this->self().release(context); }
};
template<>
struct Impl<lifetchto::ManagedResource, lifetchto::http::BodyOwner>
    : ImplBase<lifetchto::http::BodyOwner> {
    void request_stop(lifetchto::StopReason reason) const { this->self().request_stop(reason); }
    auto release(lifetchto::ReleaseContext context) const { return this->self().release(context); }
};
template<>
struct Impl<lifetchto::http::ResponseSource, lifetchto::http::TapSource>
    : ImplBase<lifetchto::http::TapSource> {
    auto next() const { return this->self().next(); }
    auto trailers() const { return this->self().trailers(); }
    void cancel() const { this->self().cancel(); }
    auto close() const { return this->self().close(); }
};
template<>
struct Impl<lifetchto::http::ResponseSource, lifetchto::http::EmptyResponseSource>
    : ImplBase<lifetchto::http::EmptyResponseSource> {
    auto next() const { return this->self().next(); }
    auto trailers() const { return this->self().trailers(); }
    void cancel() const { this->self().cancel(); }
    auto close() const { return this->self().close(); }
};
} // namespace rstd
namespace lifetchto::http
{
auto publish_response(const Arc<LogicalState>&      state,
                      TransferContext               context,
                      OutputSender<ResponseMessage> output,
                      ResponseMessage               message) -> coro<ProtocolCompletion> {
    auto control = message.body.completion();
    {
        auto f  = state->fields.lock().unwrap();
        f->body = Some(control.clone());
    }
    auto registered = context.resources().attach(
        empty {},
        Arc<rstd::dyn<ManagedResource>>::make(BodyOwner { message.body.take_cleanup().unwrap() }));
    if (registered.is_err()) {
        auto rejected = rstd::move(registered).unwrap_err();
        rejected.input.request_close();
        auto closed = co_await rejected.input.close();
        if (closed.is_err())
            context.resources().record_cleanup_error(rstd::move(closed).unwrap_err());
        co_return ProtocolCompletion { Err(rstd::move(rejected.error)), RemoteOutcome::Unknown };
    }
    auto owner = rstd::move(registered).unwrap();
    {
        auto f                 = state->report->fields.lock().unwrap();
        f->facts.from_cache    = message.cache.from_cache();
        f->facts.cache         = message.cache;
        f->facts.head_received = Some(Instant::now());
    }
    auto remote    = message.cache.remote();
    auto published = output.publish(rstd::move(message));
    if (published.is_err()) control.cancel();
    auto completed = co_await control.wait();
    co_return ProtocolCompletion { rstd::move(completed), remote, control.failure() };
}
auto cached_response(const Arc<LogicalState>&      state,
                     TransferContext               context,
                     OutputSender<ResponseMessage> output,
                     lihttpto::ResponseHead        head,
                     i64                           age,
                     ResponseBody                  body,
                     bool                          validated,
                     bool                          reached_network,
                     Option<i64>                   fresh_until) -> coro<ProtocolCompletion> {
    head.headers.set("Age"_str, rstd::format("{}", age).as_str()).unwrap();
    co_return co_await publish_response(
        state,
        context.clone(),
        rstd::move(output),
        { rstd::move(head),
          rstd::move(body),
          { CacheOrigin::Store,
            reached_network ? NetworkAccess::Confirmed : NetworkAccess::None,
            validated ? CacheValidation::Confirmed : CacheValidation::NotPerformed,
            fresh_until } });
}
auto only_if_cached_miss(const Arc<LogicalState>&      state,
                         TransferContext               context,
                         OutputSender<ResponseMessage> output) -> coro<ProtocolCompletion> {
    lihttpto::ResponseHead head { lihttpto::StatusCode::make(u16(504)).unwrap(), {}, {}, {} };
    auto                   body =
        ResponseBody::from_source(Arc<rstd::dyn<ResponseSource>>::make(EmptyResponseSource {}));
    co_return co_await publish_response(
        state,
        rstd::move(context),
        rstd::move(output),
        { rstd::move(head),
          rstd::move(body),
          { CacheOrigin::Unknown, NetworkAccess::None, CacheValidation::NotPerformed } });
}
auto LogicalDriver::run(TransferContext context, OutputSender<ResponseMessage> output) const
    -> coro<ProtocolCompletion> {
    auto                               client  = state->client.clone();
    auto                               backend = client->backend.clone();
    Option<Arc<rstd::dyn<CacheStore>>> store;
    if (client->config.cache.is_some() && client->config.cache->is_Store())
        store = Some(client->config.cache->as_Store().value.store());
    auto directive = client->config.cache.is_some() && client->config.cache->is_Backend()
                         ? cache_directive(state->policy.cache)
                         : CacheDirective::Disabled;
    Option<Arc<rstd::dyn<CookieJar>>> cookies;
    if (state->options.cookies.is_Shared())
        cookies = Some(state->options.cookies.as_Shared().value.clone());
    else if (state->options.cookies.is_Inherit() && client->config.cookies.is_some())
        cookies = Some(client->config.cookies->jar());
    auto&                    request       = *state->request;
    bool                     manual_cookie = request.parts.headers.contains("cookie"_str);
    usize                    redirects {}, retries {}, connect_retries {}, status_retries {};
    Vec<String>              visited;
    Option<PreparedExchange> prepared_hop;
    Option<CacheKey>         hop_key;
    Option<CacheEntry>       cached;
    Option<CacheEntry>       replacing;
    Option<CachedHop>        cached_hop;
    u64                      generation {};
    bool                     cache_writable {}, eligible {}, recover_cache {}, reached_network {};
    auto                     follow_redirect = [&](Redirect next) -> coro<empty> {
        visited.push(String::make(request.parts.url.as_ref()));
        request.parts.url = rstd::move(next.target);
        if (next.cross_origin) {
            manual_cookie = false;
            for (auto name : array<ref<str>, 4> {
                     "authorization"_str, "proxy-authorization"_str, "cookie"_str, "host"_str })
                request.parts.headers.remove(name);
            for (const auto& name : state->policy.redirect->remove_on_cross_origin)
                request.parts.headers.remove(name.as_str());
            if (state->policy.retry.is_some()) state->policy.retry->business_idempotent = false;
        }
        if (next.rewrite_get) {
            auto closed = co_await request.body.close();
            if (closed.is_err()) state->release_errors.push(rstd::move(closed).unwrap_err());
            request.body         = UploadPlan::empty();
            request.parts.method = lihttpto::Method::parse("GET"_str).unwrap();
            for (auto name : array<ref<str>, 5> { "content-length"_str,
                                                  "transfer-encoding"_str,
                                                  "content-type"_str,
                                                  "expect"_str,
                                                  "trailer"_str })
                request.parts.headers.remove(name);
        }
        prepared_hop  = None();
        hop_key       = None();
        cached        = None();
        recover_cache = false;
        ++redirects;
        co_return empty {};
    };
    for (;;) {
        if (context.cancellation().is_canceled())
            co_return ProtocolCompletion { Err(stop_error(*context.cancellation().reason())),
                                           RemoteOutcome::Unknown };
        if (cached_hop.is_some()) {
            auto response = cached_hop.take().unwrap();
            auto redirect =
                plan_redirect(state->policy, request, response.head, visited.as_slice(), redirects);
            if (redirect.is_err()) {
                response.body.cancel();
                (void)co_await response.body.close();
                co_return ProtocolCompletion { Err(rstd::move(redirect).unwrap_err()),
                                               reached_network ? RemoteOutcome::Confirmed
                                                               : RemoteOutcome::NotApplicable };
            }
            if (redirect->is_some()) {
                (void)co_await response.body.close();
                co_await follow_redirect(rstd::move(**redirect));
                continue;
            }
            if (state->options.cache_receipt && response.hit)
                CacheReceiptAccess::set_hit(*state->options.cache_receipt, *response.hit);
            co_return co_await cached_response(state,
                                               context.clone(),
                                               rstd::move(output),
                                               rstd::move(response.head),
                                               response.age,
                                               rstd::move(response.body),
                                               response.validated,
                                               reached_network,
                                               response.fresh_until);
        }
        if (cookies.is_some() && ! manual_cookie) {
            auto selected = (*cookies)->select(request.parts.url, cache_now());
            if (selected.is_err())
                co_return ProtocolCompletion { Err(rstd::move(selected).unwrap_err()),
                                               RemoteOutcome::NotDispatched };
            auto encoded = selected->encode();
            auto current = request.parts.headers.get_unique_text("cookie"_str).unwrap();
            bool changed = current.is_some() != ! encoded.is_empty() ||
                           (current.is_some() && *current != encoded.as_str());
            if (changed) {
                request.parts.headers.remove("cookie"_str);
                if (! encoded.is_empty())
                    request.parts.headers.set("Cookie"_str, encoded.as_str()).unwrap();
                prepared_hop = None();
            }
        }
        if (prepared_hop.is_none()) {
            RouteChoice route { state->options.routing->route.clone() };
            if (state->options.routing->shared_provider.is_some()) {
                auto selected = co_await (*state->options.routing->shared_provider)
                                    ->select(request.parts.clone(), context.clone());
                if (selected.is_err())
                    co_return ProtocolCompletion { Err(rstd::move(selected).unwrap_err()),
                                                   RemoteOutcome::NotDispatched };
                route = rstd::move(selected).unwrap();
            }
            auto cache_supported = backend->capabilities().validate_cache(
                directive, request.parts, request.body.metadata());
            if (cache_supported.is_err())
                co_return ProtocolCompletion { Err(rstd::move(cache_supported).unwrap_err()),
                                               RemoteOutcome::NotDispatched };
            auto prepared_result = backend->prepare(
                request.parts.clone(), request.body.metadata(), rstd::move(route), directive);
            if (prepared_result.is_err())
                co_return ProtocolCompletion { Err(rstd::move(prepared_result).unwrap_err()),
                                               RemoteOutcome::NotDispatched };
            auto prepared = rstd::move(prepared_result).unwrap();
            if (prepared.cache_directive() != directive)
                co_return ProtocolCompletion {
                    Err(Error::Contract("backend changed the resolved cache directive"_Str)),
                    RemoteOutcome::NotDispatched
                };
            {
                auto f             = state->report->fields.lock().unwrap();
                f->facts.request   = Some(request.parts.clone());
                f->facts.redirects = redirects;
            }
            hop_key             = Some(cache_key(prepared,
                                                 state->options.partition.as_str(),
                                                 client->config.persistent_cache_scope));
            auto& key           = *hop_key;
            auto  request_cache = lihttpto::CacheControl::parse(request.parts.headers);
            bool  store_enabled = store.is_some() && state->policy.cache != CacheMode::Disabled &&
                                  state->policy.cache != CacheMode::Bypass &&
                                  (state->options.cache_after_redirect || redirects == usize()) &&
                                  (! client->config.persistent_cache_scope || key.persistent_scope);
            const bool only_cached = store_enabled && request_cache.only_if_cached;
            eligible       = store_enabled &&
                             caching_request(request.parts, request.body.metadata(), request_cache);
            cached         = None();
            replacing      = None();
            generation     = u64();
            cache_writable = false;
            if (eligible) {
                auto lookup = co_await (*store)->lookup(key.clone(), context.clone());
                if (lookup.is_err()) {
                    if (client->config.store_failure == StoreFailure::Fail)
                        co_return ProtocolCompletion { Err(rstd::move(lookup).unwrap_err()),
                                                       RemoteOutcome::NotApplicable };
                } else {
                    generation     = lookup->generation;
                    cache_writable = lookup->writable;
                    if (! recover_cache) {
                        for (const auto& entry : lookup->candidates) {
                            const auto& metadata = entry.metadata();
                            const auto  status   = metadata.head.status.value();
                            if (! state->options.cache_after_redirect && status >= u16(300) &&
                                status < u16(400))
                                continue;
                            if (state->options.cache_admission &&
                                ! (*state->options.cache_admission)
                                      ->admit({ request.parts, metadata.head, metadata.policy }))
                                continue;
                            if (metadata.policy.matches_request(
                                    [&](ref<str> name) noexcept(! rstd::panic_::can_unwind) {
                                        return equal_fields(
                                            request.parts.headers, metadata.request.headers, name);
                                    }) &&
                                (! cached ||
                                 newer_response(metadata.policy, cached->metadata().policy)))
                                cached = Some(entry.clone());
                        }
                    }
                }
            }
            if (cached.is_some() && state->policy.cache != CacheMode::Revalidate) {
                const auto& metadata  = cached->metadata();
                const auto  now       = cache_now();
                const auto  heuristic = permits_heuristic(metadata.head.status.value());
                if (metadata.policy.fresh(now, request_cache, heuristic) ||
                    metadata.policy.accepts_stale(now, request_cache, heuristic)) {
                    auto body = co_await cached->open(context.clone());
                    if (body.is_ok()) {
                        cached_hop = Some(CachedHop {
                            metadata.head.clone(),
                            metadata.policy.age(now),
                            rstd::move(body).unwrap(),
                            false,
                            freshness_deadline(metadata.policy, now, request_cache, heuristic),
                            Some(cached->clone()) });
                        continue;
                    }
                    if (client->config.store_failure == StoreFailure::Fail ||
                        context.cancellation().is_canceled())
                        co_return ProtocolCompletion { Err(rstd::move(body).unwrap_err()),
                                                       RemoteOutcome::NotApplicable };
                    replacing = cached.take();
                }
            }
            if (store.is_some() && state->policy.cache == CacheMode::OnlyIfCached)
                co_return ProtocolCompletion { Err(Error::CacheMiss()),
                                               RemoteOutcome::NotApplicable };
            if (only_cached)
                co_return co_await only_if_cached_miss(state, context.clone(), rstd::move(output));
            if (cached.is_some()) {
                replacing = Some(cached->clone());
                auto conditional =
                    conditional_request(request.parts, cached->metadata().policy.fields);
                if (conditional.is_some()) {
                    auto updated = backend->prepare(rstd::move(conditional).unwrap(),
                                                    request.body.metadata(),
                                                    prepared.target().clone(),
                                                    prepared.cache_directive());
                    if (updated.is_err())
                        co_return ProtocolCompletion { Err(rstd::move(updated).unwrap_err()),
                                                       RemoteOutcome::NotDispatched };
                    prepared = rstd::move(updated).unwrap();
                } else
                    cached = None();
            }
            prepared_hop = Some(rstd::move(prepared));
        }
        auto& prepared = *prepared_hop;
        auto& key      = *hop_key;
        auto  opened   = co_await request.body.open(context.clone());
        if (opened.is_err())
            co_return ProtocolCompletion { Err(rstd::move(opened).unwrap_err()),
                                           RemoteOutcome::NotDispatched };
        auto traffic = [&] {
            auto f = state->report->fields.lock().unwrap();
            return f->body_progress.clone();
        }();
        auto operation = backend->operation(
            { prepared.clone(), rstd::move(opened).unwrap(), Some(rstd::move(traffic)) });
        if (operation.is_err()) {
            auto rejected = rstd::move(operation).unwrap_err();
            rejected.input.body.cancel();
            auto closed = co_await rejected.input.body.close();
            if (closed.is_err()) state->release_errors.push(rstd::move(closed).unwrap_err());
            co_return ProtocolCompletion { Err(rstd::move(rejected.error)),
                                           RemoteOutcome::NotDispatched };
        }
        auto submitted = context.submit(rstd::move(operation).unwrap());
        if (submitted.is_err()) {
            auto rejected = rstd::move(submitted).unwrap_err();
            auto closed   = co_await rejected.input.close();
            if (closed.is_err())
                context.resources().record_cleanup_error(rstd::move(closed).unwrap_err());
            co_return ProtocolCompletion { Err(rstd::move(rejected.error)),
                                           RemoteOutcome::NotDispatched };
        }
        auto attempt         = rstd::move(submitted).unwrap();
        auto attempt_control = attempt.control();
        auto requested       = cache_now();
        auto response        = co_await attempt.output();
        if (response.is_err()) {
            auto report = co_await attempt_control.wait();
            record_attempt(state, request.parts, {}, report);
            auto error = rstd::move(response).unwrap_err();
            if (state->policy.retry.is_some() && ! context.cancellation().is_canceled()) {
                auto decision = decide_retry(*state->policy.retry,
                                             request.parts,
                                             Some(ref<Error>::from_ref(error)),
                                             None<ref<lihttpto::ResponseHead>>(),
                                             report->logical.remote,
                                             retries,
                                             connect_retries);
                if (decision.is_err())
                    co_return ProtocolCompletion { Err(rstd::move(decision).unwrap_err()),
                                                   report->logical.remote };
                if (decision->retry) {
                    if (! request.body.replayable())
                        co_return ProtocolCompletion { Err(Error::ReplayUnavailable()),
                                                       report->logical.remote };
                    ++retries;
                    ++connect_retries;
                    auto wait = co_await context.delay(decision->delay);
                    if (wait.is_err())
                        co_return ProtocolCompletion { Err(rstd::move(wait).unwrap_err()),
                                                       report->logical.remote };
                    continue;
                }
            }
            co_return ProtocolCompletion { Err(rstd::move(error)), report->logical.remote };
        }
        auto message = rstd::move(response).unwrap();
        auto status  = message.head.status.value();
        auto remote  = message.cache.remote();
        reached_network |= message.cache.network == NetworkAccess::Confirmed;
        if (cookies.is_some()) {
            for (auto value : message.head.headers.get_all("set-cookie"_str)) {
                auto parsed = lihttpto::SetCookie::parse_bytes(value->as_slice());
                if (parsed.is_err()) continue;
                auto stored = (*cookies)->store(request.parts.url, *parsed, cache_now());
                if (stored.is_err()) {
                    message.body.cancel();
                    (void)co_await attempt_control.close();
                    co_return ProtocolCompletion { Err(rstd::move(stored).unwrap_err()), remote };
                }
            }
        }
        if (request.parts.method.as_ref() != "GET"_str &&
            request.parts.method.as_ref() != "HEAD"_str &&
            request.parts.method.as_ref() != "OPTIONS"_str &&
            request.parts.method.as_ref() != "TRACE"_str && status >= u16(200) &&
            status < u16(400) && store.is_some() &&
            (! client->config.persistent_cache_scope || key.persistent_scope)) {
            auto invalidated = co_await (*store)->invalidate(cache_target(key), context.clone());
            if (invalidated.is_err() && client->config.store_failure == StoreFailure::Fail) {
                message.body.cancel();
                (void)co_await attempt_control.close();
                co_return ProtocolCompletion { Err(rstd::move(invalidated).unwrap_err()), remote };
            }
        }
        if (status == u16(304) && cached.is_some()) {
            (void)co_await drain_response(
                rstd::move(message.body), usize(), client->config.drain_timeout, context.clone());
            auto report = co_await attempt_control.wait();
            record_attempt(state, request.parts, Some(status), report);
            if (report->logical.result.is_err())
                co_return ProtocolCompletion { Err(attempt.take_error().unwrap()),
                                               report->logical.remote };
            Option<ResponseBody> body;
            const auto&          snapshot = cached->metadata();
            if (matching_validation(snapshot, message.head.headers)) {
                auto opened = co_await cached->open(context.clone());
                if (opened.is_ok())
                    body = Some(rstd::move(opened).unwrap());
                else if (client->config.store_failure == StoreFailure::Fail ||
                         context.cancellation().is_canceled())
                    co_return ProtocolCompletion { Err(rstd::move(opened).unwrap_err()), remote };
            }
            if (body.is_none()) {
                auto removed =
                    state->options.cache_admission || state->options.cache_receipt
                        ? (co_await cached->invalidate()).map([](bool) {
                              return empty {};
                          })
                        : co_await (*store)->invalidate(cache_target(key), context.clone());
                if (removed.is_err() && client->config.store_failure == StoreFailure::Fail)
                    co_return ProtocolCompletion { Err(rstd::move(removed).unwrap_err()), remote };
                recover_cache = true;
                prepared_hop  = None();
                continue;
            }
            auto metadata = snapshot.clone();
            metadata.head.headers.remove("age"_str);
            metadata.head.headers =
                lihttpto::merge_not_modified(metadata.head.headers, message.head.headers);
            const auto received = cache_now();
            metadata.policy     = lihttpto::CachePolicy::make(
                metadata.head.headers, requested, received, Some(i64(metadata.policy.date_anchor)));
            metadata.request = request.parts.clone();
            metadata.variant = variant_key(metadata.policy.fields, metadata.request.headers);
            auto       head  = metadata.head.clone();
            auto       age   = metadata.policy.age(received);
            const bool admitted =
                ! state->options.cache_admission ||
                (*state->options.cache_admission)
                    ->admit({ request.parts, head, metadata.policy, &message.head });
            auto fresh_until =
                admitted ? freshness_deadline(metadata.policy,
                                              received,
                                              lihttpto::CacheControl::parse(request.parts.headers),
                                              permits_heuristic(head.status.value()))
                         : None<i64>();
            if (admitted && metadata.policy.fields.reusable &&
                ! head.headers.contains("set-cookie"_str)) {
                auto updated = co_await (*store)->update(
                    cached->id(), generation, rstd::move(metadata), context.clone());
                if (updated.is_err() && client->config.store_failure == StoreFailure::Fail)
                    co_return ProtocolCompletion { Err(rstd::move(updated).unwrap_err()), remote };
            } else {
                auto removed =
                    state->options.cache_admission || state->options.cache_receipt
                        ? (co_await cached->invalidate()).map([](bool) {
                              return empty {};
                          })
                        : co_await (*store)->invalidate(cache_target(key), context.clone());
                if (removed.is_err() && client->config.store_failure == StoreFailure::Fail)
                    co_return ProtocolCompletion { Err(rstd::move(removed).unwrap_err()), remote };
            }
            cached_hop = Some(CachedHop { rstd::move(head),
                                          age,
                                          rstd::move(body).unwrap(),
                                          true,
                                          fresh_until,
                                          admitted ? Some(cached->clone()) : None<CacheEntry>() });
            continue;
        }
        struct ResponsePlan {
            Option<Redirect> redirect;
            Option<Duration> retry_after;
        };
        auto plan = [&]() -> Result<ResponsePlan> {
            auto redirect =
                plan_redirect(state->policy, request, message.head, visited.as_slice(), redirects);
            if (redirect.is_err()) return Err(rstd::move(redirect).unwrap_err());
            if (redirect->is_some() || state->policy.retry.is_none() ||
                context.cancellation().is_canceled())
                return Ok(ResponsePlan { rstd::move(redirect).unwrap(), {} });
            auto decision = decide_retry(*state->policy.retry,
                                         request.parts,
                                         None<ref<Error>>(),
                                         Some(ref<lihttpto::ResponseHead>::from_ref(message.head)),
                                         remote,
                                         retries,
                                         status_retries);
            if (decision.is_err()) return Err(rstd::move(decision).unwrap_err());
            if (decision->retry && ! request.body.replayable())
                return Err(Error::ReplayUnavailable());
            return Ok(ResponsePlan { None(),
                                     decision->retry ? Some(decision->delay) : None<Duration>() });
        }();
        if (plan.is_err()) {
            message.body.cancel();
            (void)co_await attempt_control.close();
            co_return ProtocolCompletion { Err(rstd::move(plan).unwrap_err()), remote };
        }
        if (plan->retry_after.is_some()) {
            (void)co_await drain_response(rstd::move(message.body),
                                          client->config.drain_limit,
                                          client->config.drain_timeout,
                                          context.clone());
            auto report = co_await attempt_control.wait();
            record_attempt(state, request.parts, Some(status), report);
            ++retries;
            ++status_retries;
            auto wait = co_await context.delay(*plan->retry_after);
            if (wait.is_err())
                co_return ProtocolCompletion { Err(rstd::move(wait).unwrap_err()), remote };
            continue;
        }
        Option<Arc<TapState>> cache_tap;
        const auto            received = cache_now();
        const auto            origin_policy =
            lihttpto::CachePolicy::make(message.head.headers, requested, received);
        const bool admitted =
            (! state->options.cache_admission ||
             (*state->options.cache_admission)
                 ->admit({ request.parts, message.head, origin_policy, &message.head })) &&
            (state->options.cache_after_redirect ||
             (redirects == usize() && plan->redirect.is_none()));
        if (admitted && plan->redirect.is_none())
            message.cache.fresh_until =
                freshness_deadline(origin_policy,
                                   received,
                                   lihttpto::CacheControl::parse(request.parts.headers),
                                   permits_heuristic(status));
        if (eligible && cache_writable) {
            const auto& received_headers = message.head.headers;
            auto        headers          = lihttpto::cache_response_headers(received_headers);
            const bool  no_store         = ! headers.contains("cache-control"_str) &&
                                           received_headers.contains("cache-control"_str) &&
                                           lihttpto::CacheControl::parse(received_headers).no_store;
            const bool  missing_representation_fields =
                (received_headers.contains("content-encoding"_str) &&
                 ! headers.contains("content-encoding"_str)) ||
                (received_headers.contains("location"_str) && ! headers.contains("location"_str)) ||
                (received_headers.contains("vary"_str) && ! headers.contains("vary"_str));
            auto       policy    = lihttpto::CachePolicy::make(headers, requested, received);
            const bool supported = storable_status(status, policy);
            bool reusable = admitted && supported && policy.fields.reusable && ! no_store &&
                            ! missing_representation_fields &&
                            ! received_headers.contains("set-cookie"_str) &&
                            (policy.lifetime(permits_heuristic(status)) > i64() ||
                             policy.fields.etag.is_some() || policy.fields.last_modified.is_some());
            if (! reusable && replacing.is_some() &&
                (supported || policy.fields.control.no_store || no_store)) {
                auto invalidated =
                    state->options.cache_admission || state->options.cache_receipt
                        ? (co_await replacing->invalidate()).map([](bool) {
                              return empty {};
                          })
                        : co_await (*store)->invalidate(cache_target(key), context.clone());
                if (invalidated.is_err() && client->config.store_failure == StoreFailure::Fail) {
                    message.body.cancel();
                    (void)co_await attempt_control.close();
                    co_return ProtocolCompletion { Err(rstd::move(invalidated).unwrap_err()),
                                                   remote };
                }
            }
            if (reusable) {
                auto replaces                  = replacing ? Some(replacing->id()) : None<u64>();
                replacing                      = None();
                auto                   variant = variant_key(policy.fields, request.parts.headers);
                lihttpto::ResponseHead stored_head { message.head.status,
                                                     rstd::move(headers),
                                                     message.head.version,
                                                     message.head.reason.clone() };
                auto writer = co_await (*store)->begin_write({ key.clone(),
                                                               generation,
                                                               { request.parts.clone(),
                                                                 rstd::move(stored_head),
                                                                 {},
                                                                 rstd::move(policy),
                                                                 rstd::move(variant) },
                                                               replaces },
                                                             context.clone());
                if (writer.is_err()) {
                    if (client->config.store_failure == StoreFailure::Fail) {
                        message.body.cancel();
                        (void)co_await attempt_control.close();
                        co_return ProtocolCompletion { Err(rstd::move(writer).unwrap_err()),
                                                       remote };
                    }
                } else {
                    auto tap = Arc<TapState>::make(rstd::move(message.body),
                                                   rstd::move(writer).unwrap(),
                                                   attempt_control.clone(),
                                                   context.clone(),
                                                   client->config.store_failure,
                                                   state->options.cache_receipt.is_some()
                                                       ? Some(state->options.cache_receipt->clone())
                                                       : None<CacheReceipt>());
                    cache_tap    = Some(tap.clone());
                    message.body = ResponseBody::from_source(
                        Arc<rstd::dyn<ResponseSource>>::make(TapSource { rstd::move(tap) }));
                }
            }
        }
        if (plan->redirect.is_some()) {
            auto drained = co_await drain_response(rstd::move(message.body),
                                                   client->config.drain_limit,
                                                   client->config.drain_timeout,
                                                   context.clone());
            auto report  = co_await attempt_control.wait();
            record_attempt(state, request.parts, Some(status), report);
            if (drained.is_err() && cache_tap.is_some() &&
                (*cache_tap)->fields.lock().unwrap()->store_failed &&
                client->config.store_failure == StoreFailure::Fail)
                co_return ProtocolCompletion { Err(rstd::move(drained).unwrap_err()), remote };
            co_await follow_redirect(rstd::move(*plan->redirect));
            continue;
        }
        auto completion = co_await publish_response(
            state, context.clone(), rstd::move(output), rstd::move(message));
        auto report = co_await attempt_control.wait();
        record_attempt(state, request.parts, Some(status), report);
        bool observed_attempt_failure =
            cache_tap.is_some() && (*cache_tap)->fields.lock().unwrap()->attempt_failed &&
            completion.result.is_err() && completion.result.as_ref().unwrap_err().is_Closed();
        if (report->logical.result.is_err() &&
            (completion.result.is_ok() || observed_attempt_failure)) {
            auto original = attempt.take_error();
            if (original.is_some()) {
                completion.result     = Err(original.take().unwrap());
                completion.diagnostic = None();
            }
        }
        co_return rstd::move(completion);
    }
}
auto valid_policy(const ExecutionPolicy& policy, bool store) -> bool {
    return (! policy.redirect.is_some() || policy.redirect->max_hops <= usize(64)) &&
           (! policy.retry.is_some() || (policy.retry->max_retries <= usize(64) &&
                                         policy.retry->jitter.as_millis() < u64(3600000))) &&
           (policy.cache == CacheMode::Disabled || policy.cache == CacheMode::Bypass || store);
}
auto ClientConfig::validate() const -> Result<empty> {
    if (! valid_policy(policy, cache.is_some()) ||
        (cache.is_some() && cache->is_Store() && ! cache->as_Store().value.store()) ||
        (cookies.is_some() && ! cookies->jar()) ||
        (routing.route.is_some() && routing.shared_provider.is_some()) ||
        (total_timeout.is_some() && total_timeout->is_zero()))
        return Err(Error::InvalidOptions(String::make("invalid HTTP policy or cache binding"_str)));
    return Ok(empty {});
}
auto Client::make(EngineHandle engine, BackendBinding backend, ClientConfig config)
    -> Result<Client> {
    auto valid = config.validate();
    if (valid.is_err()) return Err(rstd::move(valid).unwrap_err());
    if (! backend.backend())
        return Err(Error::InvalidOptions(String::make("null HTTP backend"_str)));
    if (config.cache.is_some() && config.cache->is_Backend()) {
        auto supported = backend.backend()->capabilities().cache.validate(
            config.policy.cache, ""_str, config.store_failure);
        if (supported.is_err()) return Err(rstd::move(supported).unwrap_err());
    }
    auto scope = engine.scope();
    if (scope.is_err()) return Err(rstd::move(scope).unwrap_err());
    auto state =
        Arc<ClientState>::make(rstd::move(scope).unwrap(), rstd::move(backend), rstd::move(config));
    auto resources = engine.resources();
    if (resources.is_err()) return Err(rstd::move(resources).unwrap_err());
    auto attached = resources->attach(
        empty {}, Arc<rstd::dyn<ManagedResource>>::make(ClientOwner { state.clone() }));
    if (attached.is_err()) return Err(rstd::move(attached).unwrap_err().error);
    return Ok(
        Client(rstd::move(state), Arc<ResourceLease<empty>>::make(rstd::move(attached).unwrap())));
}
Client::Client(Arc<ClientState> state, Arc<ResourceLease<empty>> registration)
    : state_(rstd::move(state)), registration_(rstd::move(registration)) {
}
Client::Client(Client&&) noexcept = default;
Client::~Client() {
    drop_http_client(state_);
}
auto Client::operator=(Client&& other) noexcept -> Client& {
    if (this != &other) {
        drop_http_client(state_);
        state_        = rstd::move(other.state_);
        registration_ = rstd::move(other.registration_);
    }
    return *this;
}
auto Client::clone() const -> Client {
    {
        auto f = state_->fields.lock().unwrap();
        ++f->handles;
    }
    return Client(state_.clone(), registration_.clone());
}
auto Client::policy() const -> ExecutionPolicy {
    return state_->config.policy.clone();
}
auto Client::cache_capabilities() const -> CacheCapabilities {
    if (state_->config.cache.is_none()) return {};
    if (state_->config.cache->is_Backend()) return capabilities().cache;
    return { .provider       = CacheProvider::Store,
             .configured     = true,
             .default_mode   = true,
             .revalidate     = true,
             .only_if_cached = true,
             .head           = true,
             .vary           = true,
             .store_errors   = true,
             .readiness      = CacheReadiness::Ready };
}
auto Client::resources() const -> ResourceContext {
    return state_->scope.resources();
}
auto resolve_transfer_options(TransferOptions      options,
                              Option<TotalTimeout> override_timeout,
                              Option<Duration>     default_timeout) -> Result<TransferOptions> {
    auto duration = override_timeout.is_some() ? override_timeout->duration() : default_timeout;
    if (duration.is_some() && duration->is_zero())
        return Err(Error::InvalidOptions(String::make("zero total timeout"_str)));
    if (duration.is_some()) {
        auto deadline = Instant::now() + *duration;
        if (options.deadline.is_none() || deadline < *options.deadline)
            options.deadline = Some(deadline);
    }
    return Ok(options);
}
auto Client::prepare_connection(DuplexRequest request, DuplexOptions options) const
    -> rstd::Result<ConnectionPlan, Rejected<DuplexRequest>> {
    if (state_->fields.lock().unwrap()->closed)
        return Err(Rejected<DuplexRequest> { Error::Closed(), rstd::move(request) });
    auto transfer_options = resolve_transfer_options(
        options.transfer, options.total_timeout, state_->config.total_timeout);
    if (transfer_options.is_err())
        return Err(Rejected<DuplexRequest> { rstd::move(transfer_options).unwrap_err(),
                                             rstd::move(request) });
    auto selected = request.clone();
    if (selected.route.route.is_none()) {
        if (state_->config.routing.shared_provider.is_some())
            return Err(Rejected<DuplexRequest> {
                Error::Unsupported(
                    "connection requires an explicit route with a dynamic route provider"_Str),
                rstd::move(request) });
        selected.route.route = state_->config.routing.route.clone();
    }
    return Ok(ConnectionPlan { rstd::move(selected), *transfer_options });
}
auto Client::duplex(DuplexRequest request, DuplexOptions options) const
    -> rstd::Result<PendingDuplex, Rejected<DuplexRequest>> {
    auto plan = prepare_connection(request.clone(), options);
    if (plan.is_err()) return Err(rstd::move(plan).unwrap_err());
    auto prepared = state_->backend->duplex(rstd::move(plan->request));
    if (prepared.is_err())
        return Err(Rejected<DuplexRequest> { rstd::move(prepared).unwrap_err().error,
                                             rstd::move(request) });
    auto submitted = state_->scope.submit(rstd::move(prepared).unwrap(), plan->transfer);
    if (submitted.is_err())
        return Err(Rejected<DuplexRequest> { rstd::move(submitted).unwrap_err().error,
                                             rstd::move(request) });
    return Ok(PendingDuplex(rstd::move(submitted).unwrap()));
}
auto Client::upgrade(UpgradeRequest request, UpgradeOptions options) const
    -> rstd::Result<PendingUpgrade, Rejected<UpgradeRequest>> {
    if (options.handshake_timeout.is_zero() || options.header_bytes == usize() ||
        options.header_bytes > usize(65536) || options.error_body_bytes > usize(65536) ||
        request.handshake.bytes().len() > usize(65536))
        return Err(Rejected<UpgradeRequest> { Error::InvalidOptions("invalid Upgrade limits"_Str),
                                              rstd::move(request) });
    auto pending = duplex(request.target.clone(), options.duplex);
    if (pending.is_err())
        return Err(Rejected<UpgradeRequest> { rstd::move(pending).unwrap_err().error,
                                              rstd::move(request) });
    return Ok(PendingUpgrade(rstd::move(pending).unwrap(), rstd::move(request.handshake), options));
}
auto Client::execute(ExecutionRequest request, ExecuteOptions options) const
    -> rstd::Result<Transfer<ResponseMessage>, Rejected<ExecutionRequest>> {
    {
        auto f = state_->fields.lock().unwrap();
        if (f->closed)
            return Err(Rejected<ExecutionRequest> { Error::Closed(), rstd::move(request) });
    }
    if (options.routing.is_none()) options.routing = Some(state_->config.routing.clone());
    auto supported = state_->backend->capabilities().validate(
        request.parts, request.body.metadata(), { options.routing->route.clone() });
    if (supported.is_err())
        return Err(
            Rejected<ExecutionRequest> { rstd::move(supported).unwrap_err(), rstd::move(request) });
    auto policy =
        options.policy.is_some() ? options.policy->clone() : state_->config.policy.clone();
    if (! valid_policy(policy, state_->config.cache.is_some()) ||
        (options.routing->route.is_some() && options.routing->shared_provider.is_some()) ||
        (options.cookies.is_Shared() && ! options.cookies.as_Shared().value))
        return Err(Rejected<ExecutionRequest> {
            Error::InvalidOptions(String::make("invalid HTTP policy or routing"_str)),
            rstd::move(request) });
    if (state_->config.cache.is_some() && state_->config.cache->is_Backend()) {
        if (options.cache_admission || options.cache_receipt ||
            (! options.cache_after_redirect && policy.cache != CacheMode::Disabled &&
             policy.cache != CacheMode::Bypass))
            return Err(Rejected<ExecutionRequest> {
                Error::InvalidOptions("per-request cache admission requires a client store"_Str),
                rstd::move(request) });
        auto cached = cache_capabilities().validate(
            policy.cache, options.partition.as_str(), state_->config.store_failure);
        if (cached.is_err())
            return Err(Rejected<ExecutionRequest> { rstd::move(cached).unwrap_err(),
                                                    rstd::move(request) });
        auto supported = capabilities().validate_cache(
            cache_directive(policy.cache), request.parts, request.body.metadata());
        if (supported.is_err())
            return Err(Rejected<ExecutionRequest> { rstd::move(supported).unwrap_err(),
                                                    rstd::move(request) });
    }
    auto resolved = resolve_transfer_options(
        options.transfer, options.total_timeout, state_->config.total_timeout);
    if (resolved.is_err())
        return Err(
            Rejected<ExecutionRequest> { rstd::move(resolved).unwrap_err(), rstd::move(request) });
    options.transfer = *resolved;
    auto report =
        options.report.is_some() ? options.report->state() : Arc<ExecutionObserverState>::make();
    auto transfer_options = options.transfer;
    auto logical          = Arc<LogicalState>::make(state_.clone(),
                                                    rstd::move(request),
                                                    rstd::move(options),
                                                    rstd::move(policy),
                                                    report.clone());
    auto submitted        = state_->scope.submit(
        PreparedOperation<ResponseMessage>::make(LogicalDriver { logical.clone() }),
        transfer_options);
    if (submitted.is_err()) {
        auto rejected = rstd::move(submitted).unwrap_err();
        return Err(Rejected<ExecutionRequest> { rstd::move(rejected.error),
                                                logical->request.take().unwrap() });
    }
    auto transfer = rstd::move(submitted).unwrap();
    {
        auto f     = report->fields.lock().unwrap();
        f->control = Some(transfer.control());
    }
    return Ok(rstd::move(transfer));
}
void Client::request_close() const {
    stop_http_client(state_);
}
auto client_close_report(Arc<ClientState> state, coro<CleanupReport> closing)
    -> coro<CleanupReport> {
    auto closed = co_await rstd::move(closing);
    auto report = co_await state->scope.close();
    report.merge(rstd::move(closed));
    co_return rstd::move(report);
}
auto Client::close() const -> coro<CleanupReport> {
    request_close();
    return client_close_report(state_.clone(), registration_->wait_released());
}
auto Client::take_close_errors() const -> Vec<Error> {
    auto errors = state_->scope.take_close_errors();
    auto result = registration_->take_release_result();
    if (result && result->is_err()) errors.push(rstd::move(*result).unwrap_err());
    return errors;
}

auto RedirectPolicy::clone() const -> RedirectPolicy {
    return { max_hops,
             allow_cross_origin,
             allow_https_downgrade,
             rewrite_post_301_302,
             remove_on_cross_origin.clone(),
             decider.clone() };
}

auto RetryPolicy::clone() const -> RetryPolicy {
    return { max_retries,         connect_retries,  status_retries,
             methods.clone(),     statuses.clone(), backoff,
             max_backoff,         jitter,           respect_retry_after,
             business_idempotent, decider.clone() };
}

auto ExecutionPolicy::clone() const -> ExecutionPolicy {
    return { redirect.is_some() ? Some(redirect->clone()) : None<RedirectPolicy>(),
             retry.is_some() ? Some(retry->clone()) : None<RetryPolicy>(),
             cache };
}

auto AttemptReport::clone() const noexcept(! rstd::panic_::can_unwind) -> AttemptReport {
    return { target.clone(),
             status,
             remote,
             progress,
             error.is_some() ? Some(error->clone()) : None<FailureReport>() };
}

auto ExecutionFacts::clone() const -> ExecutionFacts {
    ExecutionFacts copy;
    copy.request    = request.is_some() ? Some(request->clone()) : None<lihttpto::RequestParts>();
    copy.from_cache = from_cache;
    copy.cache      = cache;
    copy.history_truncated = history_truncated;
    copy.redirects         = redirects;
    copy.attempts          = attempts;
    copy.started           = started;
    copy.head_received     = head_received;
    copy.body_progress     = body_progress;
    for (const auto& item : history) copy.history.push(item.clone());
    return copy;
}

auto ExecutionObserver::snapshot() const -> ExecutionFacts {
    auto f               = state_->fields.lock().unwrap();
    auto result          = f->facts.clone();
    result.body_progress = f->body_progress.snapshot();
    return result;
}

auto ExecuteOptions::clone() const -> ExecuteOptions {
    return { transfer,
             policy.is_some() ? Some(policy->clone()) : None<ExecutionPolicy>(),
             routing.is_some() ? Some(routing->clone()) : None<Routing>(),
             partition.clone(),
             report.is_some() ? Some(report->clone()) : None<ExecutionObserver>(),
             total_timeout,
             cookies.clone(),
             cache_admission.clone(),
             cache_after_redirect,
             cache_receipt.is_some() ? Some(cache_receipt->clone()) : None<CacheReceipt>() };
}

auto ClientConfig::clone() const -> ClientConfig {
    return { policy.clone(),
             cache.is_some() ? Some(cache->clone()) : None<CacheBinding>(),
             store_failure,
             total_timeout,
             drain_limit,
             drain_timeout,
             cookies.is_some() ? Some(cookies->clone()) : None<CookieBinding>(),
             routing.clone(),
             persistent_cache_scope.clone() };
}
} // namespace lifetchto::http
