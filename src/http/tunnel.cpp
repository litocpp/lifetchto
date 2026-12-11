module;
#include <rstd/enum.hpp>
module lifetchto.http;
import :tunnel;
import :backend;
import :connection;
import :state;
using namespace rstd::prelude;
using namespace rstd::literals;
namespace lifetchto::http
{
struct TunnelWrite {
    Bytes bytes;
    usize queued {}, confirmed {};
    bool  done {};
};
struct TunnelFields {
    Option<lihttpto::ResponseHead> head;
    Option<Error>                  error, cleanup_error;
    Option<ResourcePermit>         permit;
    Option<ConnectStage>           stage;
    u32                            stream_id {};
    Vec<Bytes>                     incoming;
    usize                          buffered {}, consumed {};
    Option<TunnelWrite>            write;
    Option<TunnelWrite>            initial_write;
    Option<InitialPayloadProgress> initial_payload;
    bool reading {}, writing {}, stopping {}, failed {}, released {}, transferred {}, claimed {},
        remote_end {}, local_end {}, shutdown_requested {}, shutdown_done {}, graceful_reset {},
        close_taken {};
    auto initial_complete() const -> bool {
        return initial_payload.is_none() || initial_payload->confirmed == initial_payload->total;
    }
    void stop() {
        stopping = true;
        incoming = {};
        buffered = usize();
        if (released) permit = None();
    }
};
struct TunnelStreamState {
    rstd::sync::Mutex<TunnelFields> fields { TunnelFields {} };
    Event                           changed, connection_changed;
    Instant                         deadline;
    usize                           upload_window;
    u64                             session_id;
    Arc<BodyState>                  connection;
    struct DriverState {
        lihttpto::h2::Request request;
        u32                   id {};
        u64                   last_serial {};
        bool                  reset {};
        Option<Instant>       stop_deadline;
    };
    // Only the session's driver accesses this state after construction.
    mutable DriverState driver;
    TunnelStreamState(lihttpto::h2::Request   request,
                      ResourcePermit          permit,
                      Event                   event,
                      const TransportOptions& options,
                      u64                     session_id,
                      Arc<BodyState>          connection,
                      Option<Bytes>           initial_payload)
        : connection_changed(rstd::move(event)),
          deadline(Instant::now() + options.connect_timeout),
          upload_window(options.upload_window),
          session_id(session_id),
          connection(rstd::move(connection)),
          driver { .request = rstd::move(request) } {
        auto f    = fields.lock().unwrap();
        f->permit = Some(rstd::move(permit));
        if (initial_payload.is_some()) {
            auto bytes         = initial_payload.take().unwrap();
            f->initial_payload = Some(InitialPayloadProgress { bytes.len() });
            auto done          = bytes.is_empty();
            f->initial_write   = Some(TunnelWrite { rstd::move(bytes), usize(), usize(), done });
        }
    }
    auto connect_stage(Option<ConnectStage> stage) const -> ConnectStage {
        auto shared = connection->connect_stage();
        switch (shared) {
        case ConnectStage::Dial:
        case ConnectStage::Tls:
        case ConnectStage::ProxyConnect:
        case ConnectStage::Http2Settings: return shared;
        default: return stage.unwrap_or(shared);
        }
    }
    auto progress() const -> ConnectProgress {
        Option<ConnectStage> stage;
        u32                  stream;
        {
            auto f = fields.lock().unwrap();
            stage  = f->stage;
            stream = f->stream_id;
        }
        return { connect_stage(stage), session_id, stream };
    }
    void notify() const {
        changed.notify();
        connection_changed.notify();
    }
    void stop() const {
        {
            auto f = fields.lock().unwrap();
            f->stop();
        }
        notify();
    }
    void fail(Error error) const {
        auto                           context = failure_progress(error, progress());
        Option<InitialPayloadProgress> initial;
        context.session_id = session_id;
        {
            auto f            = fields.lock().unwrap();
            context.stream_id = f->stream_id;
            initial           = f->initial_payload;
        }
        auto annotated = connect_failure(rstd::move(error), context, initial);
        {
            auto f = fields.lock().unwrap();
            if (! f->failed) {
                f->failed = true;
                f->error  = Some(rstd::move(annotated));
                f->stage  = Some(context.stage);
            }
            f->stopping = true;
        }
        notify();
    }
};
struct TunnelSessionFields {
    Vec<Arc<TunnelStreamState>> streams;
    bool                        closing {}, draining {}, done {};
    usize                       peer_limit;
    Vec<Error>                  errors;
    Option<TaskControl>         task;
    Option<ResourcePermit>      permit;
    TunnelSessionFields(usize limit, ResourcePermit permit)
        : peer_limit(limit), permit(Some(rstd::move(permit))) {}
};
struct TunnelSession {
    u64                                    id;
    rstd::sync::Mutex<TunnelSessionFields> fields;
    Event                                  changed;
    Arc<BodyState>                         connecting { Arc<BodyState>::make(None<Instant>()) };
    explicit TunnelSession(u64 id, usize limit, ResourcePermit permit)
        : id(id), fields(TunnelSessionFields(limit, rstd::move(permit))) {}
    void release_permit() const { auto permit = fields.lock().unwrap()->permit.take(); }
    void stop() const {
        {
            auto f     = fields.lock().unwrap();
            f->closing = true;
            for (const auto& stream : f->streams) stream->stop();
        }
        connecting->cancel();
        changed.notify();
    }
};
struct TunnelPoolFields {
    Vec<Arc<TunnelSession>> sessions;
    Vec<Error>              errors;
    usize                   handles { 1 };
    u64                     next_session_id { 1 };
    bool                    closed {};
};
struct TunnelPool {
    NativeBackend                       backend;
    Arc<NativeState>                    native;
    ResourceContext                     resources;
    lihttpto::Url                       url;
    RouteChoice                         route;
    rstd::sync::Mutex<TunnelPoolFields> fields { TunnelPoolFields {} };
    TunnelPool(NativeBackend    backend,
               Arc<NativeState> native,
               ResourceContext  resources,
               lihttpto::Url    url,
               RouteChoice      route)
        : backend(rstd::move(backend)),
          native(rstd::move(native)),
          resources(rstd::move(resources)),
          url(rstd::move(url)),
          route(rstd::move(route)) {}
    void stop() const {
        auto f    = fields.lock().unwrap();
        f->closed = true;
        for (const auto& session : f->sessions) session->stop();
    }
};
auto tunnel_io_error(Error error) -> rstd::io::Error {
    if (error.is_Connect()) {
        auto& cause = error.as_Connect().cause;
        if (error.context().is_none()) {
            return rstd::move(cause);
        }
        auto kind = cause.kind();
        return rstd::io::Error::with_source(
            kind, Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(error)));
    }
    auto kind = rstd::io::ErrorKind::ConnectionReset;
    if (error.is_Timeout())
        kind = rstd::io::ErrorKind::TimedOut;
    else if (error.is_Canceled())
        kind = rstd::io::ErrorKind::Interrupted;
    else if (error.is_Closed())
        kind = rstd::io::ErrorKind::NotConnected;
    else if (error.is_Busy())
        kind = rstd::io::ErrorKind::ResourceBusy;
    else if (error.is_Capacity())
        kind = rstd::io::ErrorKind::OutOfMemory;
    return rstd::io::Error::with_source(
        rstd::io::ErrorKind { kind }, Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(error)));
}
struct TunnelOperation {
    Arc<TunnelStreamState> stream;
    bool                   read {}, armed { true }, stop_on_drop { true };
    ~TunnelOperation() {
        {
            auto f = stream->fields.lock().unwrap();
            if (read)
                f->reading = false;
            else
                f->writing = false;
            if (armed && stop_on_drop) f->stop();
        }
        stream->notify();
    }
};
auto tunnel_read(Arc<TunnelPool> pool, Arc<TunnelStreamState> stream, rstd::bytes::BytesMut buffer)
    -> coro<rstd::async::io::StreamReceive> {
    (void)pool;
    buffer.clear();
    {
        auto f = stream->fields.lock().unwrap();
        if (f->reading)
            co_return rstd::async::io::StreamReceive {
                Err(rstd::io::Error::from_kind(
                    rstd::io::ErrorKind { rstd::io::ErrorKind::ResourceBusy })),
                rstd::move(buffer)
            };
        f->reading = true;
    }
    TunnelOperation operation { stream.clone(), true, true, false };
    for (;;) {
        auto event = stream->changed.listen();
        {
            auto f = stream->fields.lock().unwrap();
            if (! f->incoming.is_empty()) {
                auto& bytes = f->incoming[usize()];
                auto  count = rstd::min(buffer.remaining_mut(), bytes.len());
                buffer.put_slice(bytes.slice(usize(), count).as_slice());
                bytes.advance(count);
                if (bytes.is_empty()) f->incoming.remove(usize());
                f->buffered -= count;
                f->consumed += count;
                if (f->released && f->buffered == usize()) f->permit = None();
                operation.armed = false;
                stream->connection_changed.notify();
                co_return rstd::async::io::StreamReceive { Ok(count), rstd::move(buffer) };
            }
            if (f->error.is_some()) {
                operation.armed = false;
                co_return rstd::async::io::StreamReceive {
                    Err(tunnel_io_error(f->error.take().unwrap())), rstd::move(buffer)
                };
            }
            if (f->stopping) {
                operation.armed = false;
                co_return rstd::async::io::StreamReceive {
                    Err(rstd::io::Error::from_kind(
                        rstd::io::ErrorKind { rstd::io::ErrorKind::Interrupted })),
                    rstd::move(buffer)
                };
            }
            if (f->remote_end || buffer.remaining_mut() == usize()) {
                operation.armed = false;
                co_return rstd::async::io::StreamReceive { Ok(usize()), rstd::move(buffer) };
            }
        }
        co_await rstd::move(event);
    }
}
auto tunnel_send(Arc<TunnelPool> pool, Arc<TunnelStreamState> stream, Bytes bytes)
    -> coro<rstd::io::Result<usize>> {
    (void)pool;
    {
        auto f = stream->fields.lock().unwrap();
        if (f->writing)
            co_return Err(rstd::io::Error::from_kind(
                rstd::io::ErrorKind { rstd::io::ErrorKind::ResourceBusy }));
        if (f->failed) co_return Err(tunnel_io_error(Error::Closed()));
        if (f->stopping || f->local_end || f->shutdown_requested)
            co_return Err(rstd::io::Error::from_kind(
                rstd::io::ErrorKind { rstd::io::ErrorKind::BrokenPipe }));
        if (bytes.is_empty()) co_return Ok(usize());
        f->writing = true;
        auto count = rstd::min(bytes.len(), stream->upload_window);
        f->write   = Some(TunnelWrite { bytes.slice(usize(), count) });
    }
    TunnelOperation operation { stream.clone(), false };
    stream->connection_changed.notify();
    for (;;) {
        auto event = stream->changed.listen();
        {
            auto  f     = stream->fields.lock().unwrap();
            auto& write = *f->write;
            if (write.done || f->released) {
                auto count = write.confirmed;
                auto error = f->failed
                                 ? tunnel_io_error(Error::Closed())
                                 : rstd::io::Error::from_kind(rstd::io::ErrorKind {
                                       f->graceful_reset ? rstd::io::ErrorKind::BrokenPipe
                                                         : rstd::io::ErrorKind::Interrupted });
                if (write.done || f->released) f->write = None();
                operation.armed = false;
                if (count != usize()) co_return Ok(count);
                co_return Err(rstd::move(error));
            }
        }
        co_await rstd::move(event);
    }
}
auto tunnel_flush(Arc<TunnelPool> pool, Arc<TunnelStreamState> stream, bool shutdown)
    -> coro<rstd::io::Result<empty>> {
    (void)pool;
    {
        auto f = stream->fields.lock().unwrap();
        if (f->writing)
            co_return Err(rstd::io::Error::from_kind(
                rstd::io::ErrorKind { rstd::io::ErrorKind::ResourceBusy }));
        if (f->failed) co_return Err(tunnel_io_error(Error::Closed()));
        if (f->stopping)
            co_return Err(rstd::io::Error::from_kind(
                rstd::io::ErrorKind { rstd::io::ErrorKind::Interrupted }));
        if (f->graceful_reset) {
            if (f->released) co_return Ok(empty {});
        } else {
            if (! shutdown || f->shutdown_done) co_return Ok(empty {});
            f->shutdown_requested = true;
        }
        f->writing = true;
    }
    TunnelOperation operation { stream.clone(), false };
    stream->connection_changed.notify();
    for (;;) {
        auto event = stream->changed.listen();
        {
            auto f = stream->fields.lock().unwrap();
            if (f->failed) {
                operation.armed = false;
                co_return Err(tunnel_io_error(Error::Closed()));
            }
            if (f->stopping) {
                operation.armed = false;
                co_return Err(rstd::io::Error::from_kind(
                    rstd::io::ErrorKind { rstd::io::ErrorKind::Interrupted }));
            }
            if (f->graceful_reset ? f->released : f->shutdown_done) {
                operation.armed = false;
                co_return Ok(empty {});
            }
        }
        co_await rstd::move(event);
    }
}
auto tunnel_close(Arc<TunnelStreamState> stream) -> coro<Result<empty>> {
    stream->stop();
    for (;;) {
        auto event = stream->changed.listen();
        {
            auto f = stream->fields.lock().unwrap();
            if (f->released) {
                if (f->close_taken)
                    co_return Err(Error::Contract("tunnel close result already taken"_Str));
                f->close_taken = true;
                if (f->cleanup_error.is_some()) co_return Err(f->cleanup_error.take().unwrap());
                co_return Ok(empty {});
            }
        }
        co_await rstd::move(event);
    }
}
auto tunnel_stream_wait_closed(Arc<TunnelPool> pool, Arc<TunnelStreamState> stream)
    -> coro<rstd::io::Result<empty>> {
    (void)pool;
    stream->stop();
    for (;;) {
        auto event = stream->changed.listen();
        {
            auto fields = stream->fields.lock().unwrap();
            if (fields->released) co_return Ok(empty {});
        }
        co_await rstd::move(event);
    }
}
struct TunnelStream {
    Arc<TunnelPool>        pool;
    Arc<TunnelStreamState> stream;
    auto                   recv_into(rstd::bytes::BytesMut buffer) const {
        return tunnel_read(pool.clone(), stream.clone(), rstd::move(buffer));
    }
    auto send(Bytes bytes) const {
        return tunnel_send(pool.clone(), stream.clone(), rstd::move(bytes));
    }
    auto flush() const { return tunnel_flush(pool.clone(), stream.clone(), false); }
    auto shutdown_write() const { return tunnel_flush(pool.clone(), stream.clone(), true); }
    void request_stop() const { stream->stop(); }
    auto wait_closed() const { return tunnel_stream_wait_closed(pool.clone(), stream.clone()); }
    auto take_close_result() const -> Option<rstd::io::Result<empty>> {
        auto fields = stream->fields.lock().unwrap();
        if (! fields->released || fields->close_taken) return None();
        fields->close_taken = true;
        if (fields->cleanup_error)
            return Some(rstd::io::Result<empty>(
                Err(tunnel_io_error(fields->cleanup_error.take().unwrap()))));
        return Some(rstd::io::Result<empty>(Ok(empty {})));
    }
};
struct TunnelPoolOwner {
    Arc<TunnelPool> pool;
    void            request_stop(StopReason) const { pool->stop(); }
    auto            release(ReleaseContext) const -> coro<Result<empty>> {
        pool->stop();
        Vec<Arc<TunnelSession>> sessions;
        {
            auto f = pool->fields.lock().unwrap();
            for (const auto& s : f->sessions) sessions.push(s.clone());
        }
        Vec<Error> errors;
        {
            auto f = pool->fields.lock().unwrap();
            errors = rstd::move(f->errors);
        }
        for (const auto& session : sessions) {
            auto task = [&] {
                auto f = session->fields.lock().unwrap();
                return f->task.is_some() ? Some(f->task->clone()) : None<TaskControl>();
            }();
            if (task.is_some()) {
                auto result = co_await task->wait();
                // Task failures are collected by the task's registration scope.
            }
            auto f = session->fields.lock().unwrap();
            for (auto& error : f->errors) errors.push(rstd::move(error));
            f->errors.clear();
        }
        auto closed = co_await pool->backend.close();
        if (closed.is_err()) errors.push(rstd::move(closed).unwrap_err());
        co_return collect_errors(rstd::move(errors));
    }
};
using TunnelRead  = coro<Result<Bytes>>::Future;
using TunnelSend  = coro<Result<usize>>::Future;
using TunnelTimer = decltype(rstd::async::into_future(rstd::async::sleep(Duration {})));
struct TunnelIo {
    Option<TunnelRead>    read;
    Option<TunnelSend>    write;
    Option<Result<Bytes>> received;
    Option<Result<usize>> written;
};
struct TunnelWake {
    mut_ref<TunnelIo>   io;
    EventWait           changed;
    Option<TunnelTimer> timer;
    bool                immediate {};
    using Output = empty;
    auto poll(mut_ref<TunnelWake> self, rstd::task::Context& cx) -> rstd::task::Poll<empty> {
        bool ready = false;
        if (self->io->read.is_some()) {
            auto next = rstd::future::poll(*self->io->read, cx);
            if (next.is_ready()) {
                self->io->received = Some(rstd::move(next).take());
                self->io->read     = None();
                ready              = true;
            }
        }
        if (self->io->write.is_some()) {
            auto next = rstd::future::poll(*self->io->write, cx);
            if (next.is_ready()) {
                self->io->written = Some(rstd::move(next).take());
                self->io->write   = None();
                ready             = true;
            }
        }
        if (rstd::future::poll(self->changed, cx).is_ready()) ready = true;
        if (self->timer.is_some() && rstd::future::poll(*self->timer, cx).is_ready()) ready = true;
        return ready || self->immediate ? rstd::task::Poll<empty>::Ready(empty {})
                                        : rstd::task::Poll<empty>::Pending();
    }
};
struct TunnelWire {
    lihttpto::h2::Outbound output;
    u64                    serial;
    usize                  offset {};
};
struct TunnelBatch {
    Bytes bytes;
    usize frames {}, offset {};
    bool  copied {};
};
auto tunnel_driver(Arc<TunnelPool> pool, Arc<TunnelSession> owner) -> coro<empty>;
struct TunnelTask {
    rstd::sync::Weak<TunnelPool>    pool;
    rstd::sync::Weak<TunnelSession> session;
    auto                            run(Cancellation) const -> coro<Result<empty>> {
        auto p = pool.upgrade();
        auto s = session.upgrade();
        if (p && s) co_await tunnel_driver(rstd::move(p), rstd::move(s));
        co_return Ok(empty {});
    }
    void request_stop(StopReason) const {
        auto s = session.upgrade();
        if (s) s->stop();
    }
};
} // namespace lifetchto::http
namespace rstd
{
template<>
struct Impl<async::io::CompletionStream, lifetchto::http::TunnelStream>
    : ImplBase<lifetchto::http::TunnelStream> {
    auto recv_into(bytes::BytesMut buffer) const {
        return this->self().recv_into(rstd::move(buffer));
    }
    auto send(bytes::Bytes bytes) const { return this->self().send(rstd::move(bytes)); }
    auto flush() const { return this->self().flush(); }
    auto shutdown_write() const { return this->self().shutdown_write(); }
    void request_stop() const { this->self().request_stop(); }
    auto wait_closed() const { return this->self().wait_closed(); }
    auto take_close_result() const { return this->self().take_close_result(); }
};
template<>
struct Impl<lifetchto::ManagedResource, lifetchto::http::TunnelPoolOwner>
    : ImplBase<lifetchto::http::TunnelPoolOwner> {
    void request_stop(lifetchto::StopReason reason) const { this->self().request_stop(reason); }
    auto release(lifetchto::ReleaseContext context) const { return this->self().release(context); }
};
} // namespace rstd
namespace lifetchto::http
{
auto tunnel_driver(Arc<TunnelPool> pool, Arc<TunnelSession> owner) -> coro<empty> {
    auto slot = Arc<Slot>::make(pool->url.http_origin()->serialize(), pool->route.route.clone());
    auto connected = co_await connect_to(
        pool->native.clone(), slot.clone(), pool->url, owner->connecting.clone());
    Option<Connection> native;
    Option<Error>      fatal;
    if (connected.is_err())
        fatal = Some(rstd::move(connected).unwrap_err());
    else
        native = Some(rstd::move(connected).unwrap());
    if (native.is_some() && ! native->http2)
        fatal =
            Some(connect_failure(Error::Unsupported("CONNECT tunnels require negotiated h2"_Str),
                                 ConnectProgress { ConnectStage::Tls, owner->id }));
    if (fatal.is_none()) owner->connecting->set_connect_stage(ConnectStage::Http2Settings);
    lihttpto::h2::Limits limits;
    limits.header_bytes          = pool->native->options.head_limit;
    limits.maximum_streams       = pool->native->options.max_http2_streams;
    limits.receive_window        = pool->native->options.receive_window;
    limits.maximum_informational = pool->native->options.max_informational;
    auto created =
        lihttpto::h2::ClientConnection::make(limits, pool->native->buffer_allocator.clone());
    if (created.is_err() && fatal.is_none())
        fatal = Some(http2_error(rstd::move(created).unwrap_err()));
    Option<lihttpto::h2::ClientConnection> protocol;
    if (created.is_ok()) protocol = Some(rstd::move(created).unwrap());
    TunnelIo                    io;
    Vec<TunnelWire>             outgoing;
    Option<TunnelBatch>         current;
    rstd::bytes::BytesMut       batch_buffer;
    Vec<Arc<TunnelStreamState>> streams;
    u64                         scheduled {}, completed {};
    Option<u64>                 pending_data;
    usize                       next_upload {}, turns {};
    constexpr usize             batch_limit { 64 * 1024 };
    auto settings_deadline = Instant::now() + pool->native->options.connect_timeout;
    auto idle_deadline     = Instant::now() + pool->native->options.idle_timeout;
    auto find              = [&](u32 id) -> Option<ref<TunnelStreamState>> {
        for (const auto& stream : streams)
            if (stream->driver.id == id) return Some(stream.deref());
        return None();
    };
    auto queue = [&] {
        if (protocol.is_none()) return;
        auto output = protocol->take_output();
        for (auto& item : output) {
            ++scheduled;
            if (item.stream != u32())
                if (auto stream = find(item.stream); stream.is_some())
                    (*stream)->driver.last_serial = scheduled;
            outgoing.push(TunnelWire { rstd::move(item), scheduled });
        }
    };
    while (fatal.is_none()) {
        if (++turns == usize(64)) {
            turns = usize();
            co_await rstd::async::yield_now();
        }
        auto event    = owner->changed.listen();
        bool progress = false, closing;
        auto now      = Instant::now();
        {
            auto f  = owner->fields.lock().unwrap();
            closing = f->closing;
            for (const auto& stream : f->streams) {
                bool known = false;
                for (const auto& existing : streams)
                    if (Arc<TunnelStreamState>::ptr_eq(stream, existing)) known = true;
                if (! known) {
                    streams.push(stream.clone());
                    progress = true;
                }
            }
        }
        if (closing) break;
        if (! protocol->established() && now >= settings_deadline) {
            fatal = Some(connect_failure(
                Error::Timeout(), ConnectProgress { ConnectStage::Http2Settings, owner->id }));
            break;
        }
        if (io.written.is_some()) {
            progress    = true;
            auto result = io.written.take().unwrap();
            if (result.is_err()) {
                fatal = Some(rstd::move(result).unwrap_err());
                break;
            }
            if (current.is_none() || *result == usize() ||
                *result > current->bytes.len() - current->offset) {
                fatal = Some(Error::Contract("invalid tunnel write completion"_Str));
                break;
            }
            auto remaining = *result;
            while (remaining != usize()) {
                auto& wire  = outgoing[usize()];
                auto  count = rstd::min(remaining, wire.output.bytes.len() - wire.offset);
                auto  begin = rstd::cmp::max(wire.offset, wire.output.payload_offset);
                auto  end   = rstd::min(wire.offset + count,
                                        wire.output.payload_offset + wire.output.payload_length);
                if (auto found = find(wire.output.stream); found.is_some()) {
                    auto stream = *found;
                    auto f      = stream->fields.lock().unwrap();
                    if (end > begin) {
                        if (f->initial_write.is_some() && ! f->initial_write->done) {
                            auto& write = *f->initial_write;
                            write.confirmed += end - begin;
                            f->initial_payload->confirmed = write.confirmed;
                            write.done = write.confirmed == f->initial_payload->total;
                            if (write.done) {
                                write.bytes = {};
                                if (f->head.is_some() && ! f->failed && ! f->stopping)
                                    f->stage = Some(ConnectStage::TunnelIo);
                            }
                        } else if (f->write.is_some()) {
                            f->write->confirmed += end - begin;
                            f->write->done = f->write->confirmed == f->write->bytes.len();
                        }
                    }
                    if (wire.offset + count == wire.output.bytes.len()) {
                        if (wire.output.headers_end && f->head.is_none() && ! f->transferred &&
                            ! f->failed)
                            f->stage = Some(ConnectStage::ConnectHead);
                        if (wire.output.stream_end) f->shutdown_done = true;
                    }
                    stream->changed.notify();
                }
                wire.offset += count;
                remaining -= count;
                if (wire.offset == wire.output.bytes.len()) {
                    completed = wire.serial;
                    outgoing.remove(usize());
                    --current->frames;
                }
            }
            current->offset += *result;
            if (current->offset == current->bytes.len()) {
                if (current->copied) {
                    auto reclaimed = rstd::move(current->bytes).try_into_mut();
                    if (reclaimed.is_ok()) {
                        batch_buffer = rstd::move(reclaimed).unwrap();
                        batch_buffer.clear();
                    }
                }
                current = None();
            }
        }
        if (io.received.is_some()) {
            progress    = true;
            auto result = io.received.take().unwrap();
            if (result.is_err()) {
                fatal = Some(rstd::move(result).unwrap_err());
                break;
            }
            if (result->is_empty()) {
                fatal = Some(protocol_error("EOF in HTTP/2 tunnel connection"_Str));
                break;
            }
            auto fed = protocol->feed(rstd::move(*result));
            if (fed.is_err()) {
                fatal = Some(http2_error(rstd::move(fed).unwrap_err()));
                break;
            }
        }
        if (protocol->established() &&
            owner->connecting->connect_stage() == ConnectStage::Http2Settings)
            owner->connecting->set_connect_stage(ConnectStage::ConnectQueued);
        auto events = protocol->take_events();
        for (auto& item : events) {
            progress = true;
            RSTD_MATCH(item) {
                RSTD_CASE(Head, stream, head, informational) {
                    auto found = find(stream);
                    if (found.is_none()) break;
                    auto s = *found;
                    {
                        auto f = s->fields.lock().unwrap();
                        if (f->head.is_none() && ! f->transferred && ! f->failed)
                            f->stage = Some(ConnectStage::ConnectHead);
                    }
                    if (informational) {
                        s->changed.notify();
                        break;
                    }
                    auto code = head.status.value();
                    if (code < u16(200) || code >= u16(300)) {
                        ProxyConnectFailure failure { rstd::move(head) };
                        s->fail(Error::Extension(
                            "http CONNECT"_Str,
                            Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(failure))));
                    } else {
                        {
                            auto f  = s->fields.lock().unwrap();
                            f->head = Some(rstd::move(head));
                            if (! f->failed && ! f->stopping)
                                f->stage =
                                    Some(f->initial_complete() ? ConnectStage::TunnelIo
                                                               : ConnectStage::ConnectPayload);
                        }
                        s->changed.notify();
                    }
                    break;
                }
                RSTD_CASE(Data, stream, bytes) {
                    auto found = find(stream);
                    if (found.is_none()) break;
                    auto s = *found;
                    {
                        auto f = s->fields.lock().unwrap();
                        f->buffered += bytes.len();
                        f->incoming.push(rstd::move(bytes));
                    }
                    s->changed.notify();
                    break;
                }
                RSTD_CASE(Trailers, stream, headers) {
                    if (auto s = find(stream); s.is_some())
                        (*s)->fail(protocol_error("trailers in CONNECT tunnel"_Str));
                    break;
                }
                RSTD_CASE(End, stream) {
                    auto found = find(stream);
                    if (found.is_none()) break;
                    auto s = *found;
                    {
                        auto f        = s->fields.lock().unwrap();
                        f->remote_end = true;
                    }
                    s->changed.notify();
                    break;
                }
                RSTD_CASE(Reset, stream, code) {
                    auto found = find(stream);
                    if (found.is_none()) break;
                    auto s = *found;
                    bool graceful;
                    {
                        auto f   = s->fields.lock().unwrap();
                        graceful = code == u32() && f->remote_end &&
                                   (f->head.is_some() || f->transferred) && f->error.is_none() &&
                                   ! f->stopping &&
                                   (f->initial_complete() ||
                                    (f->initial_write.is_some() &&
                                     f->initial_write->queued == f->initial_payload->total));
                        if (graceful) {
                            f->graceful_reset = true;
                            f->local_end      = true;
                        }
                    }
                    if (graceful) {
                        s->driver.reset = true;
                        s->driver.stop_deadline =
                            Some(now + pool->native->options.tls_close_timeout);
                        s->changed.notify();
                        break;
                    }
                    s->fail(http2_error(lihttpto::h2::Error::Stream(stream, code)));
                    break;
                }
                RSTD_CASE(Goaway, last_stream, code) {
                    {
                        auto f      = owner->fields.lock().unwrap();
                        f->draining = true;
                    }
                    for (const auto& s : streams)
                        if (s->driver.id == u32() || s->driver.id > last_stream)
                            s->fail(http2_error(lihttpto::h2::Error::Stream(s->driver.id, u32(7))));
                    if (code != u32())
                        fatal = Some(http2_error(lihttpto::h2::Error::Connection(code)));
                    break;
                }
            }
        }
        Option<Instant> wake_at;
        auto            wake = [&](Instant time) {
            if (wake_at.is_none() || time < *wake_at) wake_at = Some(time);
        };
        if (! protocol->established()) wake(settings_deadline);
        for (const auto& s : streams) {
            bool stopping;
            {
                auto f = s->fields.lock().unwrap();
                if ((f->head.is_none() || ! f->initial_complete()) && ! f->transferred &&
                    f->error.is_none()) {
                    if (now >= s->deadline) {
                        auto stage = s->connect_stage(f->stage);
                        f->error =
                            Some(connect_failure(Error::Timeout(),
                                                 ConnectProgress { stage, owner->id, s->driver.id },
                                                 f->initial_payload));
                        f->stage    = Some(stage);
                        f->failed   = true;
                        f->stopping = true;
                    } else
                        wake(s->deadline);
                }
                stopping = f->stopping;
                if (f->consumed != usize()) {
                    protocol->consume(s->driver.id, f->consumed);
                    f->consumed = usize();
                    progress    = true;
                }
            }
            if (! stopping && s->driver.id == u32() && ! protocol->accepting()) {
                s->fail(http2_error(lihttpto::h2::Error::Stream(u32(), u32(7))));
                stopping = true;
            }
            if (stopping && ! s->driver.reset) {
                if (s->driver.id != u32()) protocol->reset(s->driver.id);
                s->driver.reset         = true;
                s->driver.stop_deadline = Some(now + pool->native->options.tls_close_timeout);
                progress                = true;
            }
            if (! stopping && s->driver.id == u32() && protocol->accepting()) {
                auto opened = protocol->open(s->driver.request);
                if (opened.is_ok()) {
                    s->driver.id = *opened;
                    {
                        auto f       = s->fields.lock().unwrap();
                        f->stream_id = s->driver.id;
                        f->stage     = Some(ConnectStage::ConnectQueued);
                    }
                    s->driver.request = {};
                    progress          = true;
                }
            }
            if (s->driver.stop_deadline.is_some()) {
                if (now >= *s->driver.stop_deadline && completed < s->driver.last_serial) {
                    fatal = Some(Error::Timeout());
                    break;
                }
                wake(*s->driver.stop_deadline);
            }
        }
        queue();
        for (usize i; i < streams.len();) {
            auto s = streams[i].clone();
            bool done;
            {
                auto f = s->fields.lock().unwrap();
                done   = (s->driver.reset ||
                          (f->local_end && f->remote_end && f->buffered == usize())) &&
                         completed >= s->driver.last_serial;
                if (done) {
                    f->released = true;
                    if (! f->graceful_reset || f->stopping) {
                        f->incoming = {};
                        f->buffered = usize();
                    }
                    if (f->write.is_some()) f->write->bytes = {};
                    if (f->initial_write.is_some()) f->initial_write->bytes = {};
                    if (f->buffered == usize()) f->permit = None();
                }
            }
            if (! done) {
                ++i;
                continue;
            }
            if (s->driver.id != u32()) protocol->forget(s->driver.id);
            s->changed.notify();
            streams.remove(i);
            progress = true;
            {
                auto f = owner->fields.lock().unwrap();
                for (usize j; j < f->streams.len(); ++j)
                    if (Arc<TunnelStreamState>::ptr_eq(s, f->streams[j])) {
                        f->streams.remove(j);
                        break;
                    }
            }
        }
        if (fatal.is_some()) break;
        bool draining;
        {
            auto f        = owner->fields.lock().unwrap();
            f->peer_limit = protocol->capacity();
            draining      = f->draining;
        }
        if (streams.is_empty()) {
            if (draining || now >= idle_deadline) break;
            wake(idle_deadline);
        } else
            idle_deadline = now + pool->native->options.idle_timeout;
        if (current.is_none() && io.write.is_none()) {
            // Admit one DATA frame only when the previous native batch is confirmed.
            if (pending_data.is_some() && completed >= *pending_data) pending_data = None();
            bool admitted = false;
            for (usize checked; pending_data.is_none() && checked < streams.len(); ++checked) {
                next_upload %= streams.len();
                auto s       = streams[next_upload].clone();
                next_upload  = (next_upload + usize(1)) % streams.len();
                auto f       = s->fields.lock().unwrap();
                bool initial = f->initial_write.is_some() && ! f->initial_write->done;
                if (s->driver.id == u32() || f->stopping || f->local_end ||
                    (f->head.is_none() && ! f->transferred && ! initial))
                    continue;
                Bytes bytes;
                usize count;
                bool  ending = ! initial && f->shutdown_requested && f->write.is_none();
                auto& write  = initial ? f->initial_write : f->write;
                if (write.is_some() && ! write->done) {
                    count = rstd::min(write->bytes.len() - write->queued,
                                      protocol->writable(s->driver.id));
                    if (count != usize())
                        bytes = write->bytes.slice(write->queued, write->queued + count);
                }
                if (count == usize() && ! ending) continue;
                auto sent = protocol->send(s->driver.id, rstd::move(bytes), ending);
                if (sent.is_err()) {
                    auto stage = initial ? s->connect_stage(f->stage) : ConnectStage::TunnelIo;
                    f->error =
                        Some(connect_failure(http2_error(rstd::move(sent).unwrap_err()),
                                             ConnectProgress { stage, owner->id, s->driver.id },
                                             f->initial_payload));
                    f->stopping = true;
                    f->failed   = true;
                    s->changed.notify();
                } else {
                    admitted = true;
                    if (ending)
                        f->local_end = true;
                    else {
                        write->queued += count;
                        if (initial) f->initial_payload->may_have_been_sent = true;
                    }
                }
                progress = true;
                break;
            }
            queue();
            if (admitted) pending_data = Some(scheduled);
            if (! outgoing.is_empty()) {
                TunnelBatch batch;
                if (outgoing[usize()].output.bytes.len() > batch_limit) {
                    batch.bytes  = outgoing[usize()].output.bytes.clone();
                    batch.frames = usize(1);
                } else {
                    if (batch_buffer.capacity() < batch_limit) {
                        auto allocated = rstd::bytes::BytesMut::try_with_capacity(batch_limit);
                        if (allocated.is_err()) {
                            fatal = Some(Error::Capacity());
                            break;
                        }
                        batch_buffer = rstd::move(allocated).unwrap();
                    }
                    while (batch.frames < outgoing.len() &&
                           outgoing[batch.frames].output.bytes.len() <=
                               batch_limit - batch_buffer.len()) {
                        batch_buffer.put_slice(outgoing[batch.frames].output.bytes.as_slice());
                        ++batch.frames;
                    }
                    batch.bytes  = batch_buffer.freeze();
                    batch_buffer = {};
                    batch.copied = true;
                }
                for (usize i; i < batch.frames; ++i)
                    if (outgoing[i].output.headers_start)
                        if (auto s = find(outgoing[i].output.stream); s.is_some()) {
                            auto f = (*s)->fields.lock().unwrap();
                            if (f->head.is_none() && ! f->transferred && ! f->failed)
                                f->stage = Some(ConnectStage::ConnectWrite);
                        }
                current = Some(rstd::move(batch));
            }
        }
        if (io.write.is_none() && current.is_some())
            io.write = Some(
                native->send_confirmed(current->bytes.slice(current->offset, current->bytes.len()))
                    .into_future());
        if (io.read.is_none()) io.read = Some(native->recv(usize(16384)).into_future());
        co_await TunnelWake { mut_ref<TunnelIo>::from_ref(io),
                              rstd::move(event),
                              wake_at.is_some() ? Some(rstd::async::into_future(
                                                      rstd::async::sleep(remaining(*wake_at))))
                                                : None<TunnelTimer>(),
                              progress };
    }
    {
        auto f     = owner->fields.lock().unwrap();
        f->closing = true;
    }
    io.read  = None();
    io.write = None();
    outgoing.clear();
    current      = None();
    batch_buffer = {};
    Option<Error> cleanup;
    if (native.is_some()) {
        auto closed = co_await native->close();
        if (closed.is_err()) cleanup = Some(rstd::move(closed).unwrap_err());
    }
    {
        auto f = owner->fields.lock().unwrap();
        for (const auto& s : f->streams) {
            s->fail(Error::Closed());
            {
                auto b      = s->fields.lock().unwrap();
                b->released = true;
                b->stopping = true;
                b->incoming = {};
                b->buffered = usize();
                if (b->write.is_some()) b->write->bytes = {};
                if (b->initial_write.is_some()) b->initial_write->bytes = {};
                b->permit = None();
            }
            s->notify();
        }
        f->streams.clear();
        f->done = true;
        if (cleanup.is_some()) f->errors.push(cleanup.take().unwrap());
        if (fatal.is_some()) f->errors.push(fatal.take().unwrap());
        auto connecting = owner->connecting->fields.lock().unwrap();
        for (auto& error : connecting->cleanup_errors) f->errors.push(rstd::move(error));
        connecting->cleanup_errors.clear();
    }
    owner->release_permit();
    owner->changed.notify();
    co_return empty {};
}
PendingTunnel::PendingTunnel(Arc<TunnelStreamState> state, Arc<TunnelPool> pool)
    : state_(rstd::move(state)), pool_(rstd::move(pool)) {
}
PendingTunnel::PendingTunnel(PendingTunnel&&) noexcept = default;
auto PendingTunnel::operator=(PendingTunnel&& other) noexcept -> PendingTunnel& {
    if (this != &other) {
        abandon();
        state_ = rstd::move(other.state_);
        pool_  = rstd::move(other.pool_);
    }
    return *this;
}
PendingTunnel::~PendingTunnel() {
    abandon();
}
void PendingTunnel::abandon() const {
    if (! state_) return;
    bool transferred;
    {
        auto f      = state_->fields.lock().unwrap();
        transferred = f->transferred;
    }
    if (! transferred) state_->stop();
}
void PendingTunnel::request_stop() const {
    if (state_) state_->stop();
}
auto PendingTunnel::close() const -> coro<Result<empty>> {
    return tunnel_close(state_.clone());
}
auto tunnel_connected(Arc<TunnelPool> pool, Arc<TunnelStreamState> state)
    -> coro<Result<TunnelConnection>> {
    {
        auto f = state->fields.lock().unwrap();
        if (f->claimed) co_return Err(Error::Busy());
        f->claimed = true;
    }
    TunnelOperation operation { state.clone(), true };
    for (;;) {
        auto event = state->changed.listen();
        {
            auto f = state->fields.lock().unwrap();
            if (f->error.is_some()) {
                operation.armed = false;
                auto error      = f->error.take().unwrap();
                if (f->initial_payload.is_some()) {
                    auto context = failure_progress(
                        error,
                        ConnectProgress {
                            state->connect_stage(f->stage), state->session_id, f->stream_id });
                    error = connect_failure(rstd::move(error), context, f->initial_payload);
                }
                co_return Err(rstd::move(error));
            }
            if (f->stopping) {
                operation.armed = false;
                if (f->initial_payload.is_some())
                    co_return Err(connect_failure(Error::Canceled(),
                                                  ConnectProgress { state->connect_stage(f->stage),
                                                                    state->session_id,
                                                                    f->stream_id },
                                                  f->initial_payload));
                co_return Err(Error::Canceled());
            }
            if (f->head.is_some() && f->initial_complete()) {
                auto head = f->head.take().unwrap();
                auto confirmed =
                    f->initial_payload.is_some() ? f->initial_payload->confirmed : usize();
                f->initial_write = None();
                f->transferred   = true;
                operation.armed  = false;
                auto backend     = Arc<rstd::dyn<rstd::async::io::CompletionStream>>::make(
                    TunnelStream { pool.clone(), state.clone() });
                co_return Ok(TunnelConnection(
                    rstd::move(head), rstd::async::io::Stream(rstd::move(backend)), confirmed));
            }
        }
        co_await rstd::move(event);
    }
}
auto PendingTunnel::connected() const -> coro<Result<TunnelConnection>> {
    return tunnel_connected(pool_.clone(), state_.clone());
}
auto PendingTunnel::progress() const -> ConnectProgress {
    return state_->progress();
}
auto PendingTunnel::initial_payload_progress() const -> Option<InitialPayloadProgress> {
    return state_->fields.lock().unwrap()->initial_payload;
}
TunnelClient::TunnelClient(Arc<TunnelPool> pool, Arc<ResourceLease<empty>> registration)
    : pool_(rstd::move(pool)), registration_(rstd::move(registration)) {
}
TunnelClient::TunnelClient(TunnelClient&&) noexcept = default;
auto TunnelClient::operator=(TunnelClient&& other) noexcept -> TunnelClient& {
    if (this != &other) {
        abandon();
        pool_         = rstd::move(other.pool_);
        registration_ = rstd::move(other.registration_);
    }
    return *this;
}
TunnelClient::~TunnelClient() {
    abandon();
}
void TunnelClient::abandon() const {
    if (! pool_) return;
    bool last;
    {
        auto f = pool_->fields.lock().unwrap();
        last   = --f->handles == usize();
    }
    if (last) registration_->request_stop();
}
auto TunnelClient::clone() const -> TunnelClient {
    {
        auto f = pool_->fields.lock().unwrap();
        ++f->handles;
    }
    return TunnelClient(pool_.clone(), registration_.clone());
}
void TunnelClient::request_close() const {
    registration_->request_stop();
}
auto TunnelClient::close() const -> coro<Result<empty>> {
    return registration_->release();
}
auto TunnelClient::wait_closed() const -> coro<CleanupReport> {
    request_close();
    return registration_->wait_released();
}
auto TunnelClient::take_close_result() const -> Option<Result<empty>> {
    return registration_->take_release_result();
}
auto TunnelClient::make(ResourceContext              resources,
                        lihttpto::Url                proxy_url,
                        RouteChoice                  route,
                        TransportOptions             options,
                        rstd::alloc::SharedAllocator buffer_allocator) -> Result<TunnelClient> {
#if LITO_FEAT_HTTP2 && LITO_FEAT_TLS
    auto origin = proxy_url.http_origin();
    if (origin.is_none() || origin->scheme != "https"_str || proxy_url.userinfo().is_some() ||
        proxy_url.query().is_some() || proxy_url.fragment().is_some() ||
        (! proxy_url.path().is_empty() && proxy_url.path() != "/"_str) || options.proxy.enabled())
        return Err(
            Error::InvalidOptions("CONNECT client requires a direct HTTPS proxy origin"_Str));
    if (route.route.is_some() && (*route.route)->origin() != origin->serialize().as_str())
        return Err(Error::InvalidOptions("CONNECT route origin mismatch"_Str));
    if (options.tls.is_none()) {
        auto tls = TlsProfile::make({}, VersionPolicy::Http2);
        if (tls.is_err()) return Err(rstd::move(tls).unwrap_err());
        options.tls = Some(rstd::move(tls).unwrap());
    }
    if (options.tls->version_policy() == VersionPolicy::Http1)
        return Err(Error::InvalidOptions("CONNECT client requires h2 ALPN"_Str));
    auto backend =
        NativeBackend::make(resources.clone(), rstd::move(options), rstd::move(buffer_allocator));
    if (backend.is_err()) return Err(rstd::move(backend).unwrap_err());
    auto native = backend->state_.clone();
    auto pool   = Arc<TunnelPool>::make(rstd::move(*backend),
                                        rstd::move(native),
                                        resources.clone(),
                                        rstd::move(proxy_url),
                                        rstd::move(route));
    auto lease  = resources.attach(
        empty {}, Arc<rstd::dyn<ManagedResource>>::make(TunnelPoolOwner { pool.clone() }));
    if (lease.is_err()) return Err(rstd::move(lease).unwrap_err().error);
    return Ok(TunnelClient(rstd::move(pool), Arc<ResourceLease<empty>>::make(rstd::move(*lease))));
#else
    (void)resources;
    (void)proxy_url;
    (void)route;
    (void)buffer_allocator;
    (void)options;
    return Err(Error::Unsupported("CONNECT tunnels require features tls and http2"_Str));
#endif
}
auto tunnel_open(Arc<TunnelPool>          pool,
                 String                   authority,
                 Vec<lihttpto::h2::Field> fields,
                 Option<Bytes> initial_payload) -> rstd::Result<PendingTunnel, Rejected<Bytes>> {
    auto initial_size = initial_payload.is_some() ? initial_payload->len() : usize();
    bool has_initial  = initial_payload.is_some();
    auto reject       = [&](Error error) -> rstd::Result<PendingTunnel, Rejected<Bytes>> {
        if (has_initial) {
            auto context = failure_progress(error, ConnectProgress {});
            error        = connect_failure(
                rstd::move(error), context, Some(InitialPayloadProgress { initial_size }));
        }
        auto bytes = initial_payload.is_some() ? initial_payload.take().unwrap() : Bytes {};
        return Err(Rejected<Bytes> { rstd::move(error), rstd::move(bytes) });
    };
    if (initial_size > pool->native->options.upload_window) return reject(Error::TooLarge());
    auto request = lihttpto::h2::connect_request(
        authority.as_str(), fields.as_slice(), pool->native->options.head_limit);
    if (request.is_err())
        return reject(Error::Protocol(
            "invalid CONNECT request"_Str,
            Some(Box<rstd::dyn<rstd::error::Error>>::make(rstd::move(request).unwrap_err()))));
    auto& options = pool->native->options;
    auto  permit  = pool->resources.try_reserve(ResourceAmount {
        .bytes = options.receive_window + options.upload_window + options.head_limit });
    if (permit.is_err()) return reject(rstd::move(permit).unwrap_err());
    auto f = pool->fields.lock().unwrap();
    if (f->closed || pool->resources.closed()) return reject(Error::Closed());
    Option<Arc<TunnelSession>> choice;
    usize                      active;
    for (usize i; i < f->sessions.len();) {
        auto session = f->sessions[i].clone();
        auto s       = session->fields.lock().unwrap();
        if (s->done && s->task.is_some() && s->task->is_finished()) {
            for (auto& error : s->errors) f->errors.push(rstd::move(error));
            s->errors.clear();
            f->sessions.remove(i);
            continue;
        }
        if (! s->done) ++active;
        if (! s->closing && ! s->draining && s->streams.len() < s->peer_limit && choice.is_none())
            choice = Some(session.clone());
        ++i;
    }
    if (choice.is_none()) {
        if (active >= rstd::min(options.max_connections, options.max_connections_per_origin))
            return reject(Error::Busy());
        auto permit = pool->resources.try_reserve(
            ResourceAmount { .resources = usize(1), .bytes = usize(64 * 1024) });
        if (permit.is_err()) return reject(rstd::move(permit).unwrap_err());
        if (f->next_session_id == u64::MAX) return reject(Error::Capacity());
        auto session = Arc<TunnelSession>::make(
            f->next_session_id++, options.max_http2_streams, rstd::move(*permit));
        f->sessions.push(session.clone());
        choice = Some(rstd::move(session));
    }

    auto selected = choice.take().unwrap();
    auto state    = Arc<TunnelStreamState>::make(rstd::move(*request),
                                                 rstd::move(*permit),
                                                 selected->changed.clone(),
                                                 options,
                                                 selected->id,
                                                 selected->connecting.clone(),
                                                 rstd::move(initial_payload));
    bool launch;
    {
        auto s = selected->fields.lock().unwrap();
        s->streams.push(state.clone());
        launch = s->task.is_none();
    }
    if (launch) {
        auto task = pool->resources.spawn(TunnelTask { pool.downgrade(), selected.downgrade() });
        if (task.is_err()) {
            state->fail(rstd::move(task).unwrap_err().error);
            {
                auto s  = selected->fields.lock().unwrap();
                s->done = s->closing = true;
                s->streams.clear();
            }
            {
                auto s      = state->fields.lock().unwrap();
                s->released = true;
                s->permit   = None();
                if (s->initial_write.is_some())
                    initial_payload = Some(rstd::move(s->initial_write->bytes));
            }
            selected->release_permit();
            return reject(state->fields.lock().unwrap()->error.take().unwrap());
        }
        selected->fields.lock().unwrap()->task = Some(rstd::move(*task));
    }
    selected->changed.notify();
    return Ok(PendingTunnel(rstd::move(state), rstd::move(pool)));
}
auto TunnelClient::open(String authority, Vec<lihttpto::h2::Field> fields) const
    -> Result<PendingTunnel> {
    auto result =
        tunnel_open(pool_.clone(), rstd::move(authority), rstd::move(fields), None<Bytes>());
    if (result.is_err()) return Err(rstd::move(result).unwrap_err().error);
    return Ok(rstd::move(result).unwrap());
}
auto TunnelClient::open(String                   authority,
                        Vec<lihttpto::h2::Field> fields,
                        Bytes                    initial_payload) const
    -> rstd::Result<PendingTunnel, Rejected<Bytes>> {
    return tunnel_open(pool_.clone(),
                       rstd::move(authority),
                       rstd::move(fields),
                       Some(rstd::move(initial_payload)));
}
} // namespace lifetchto::http
