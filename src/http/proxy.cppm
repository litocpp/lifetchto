export module lifetchto.http:proxy;
export import :route;
using namespace rstd::prelude;
using namespace rstd::literals;
export namespace lifetchto::http
{
enum class ProxyType
{
    Http,
    Https,
    Socks4,
    Socks4a,
    Socks5,
    Socks5h
};
enum class ProxyMode
{
    Disabled,
    Explicit,
    System
};
struct ProxyCapabilities {
    bool http {}, https {}, socks4 {}, socks4a {}, socks5 {}, socks5h {}, system_snapshot {};
};
class ProxyEndpoint {
    struct State {
        lihttpto::Url   url;
        ProxyType       type;
        u16             port;
        Option<Vec<u8>> username;
        Vec<u8>         password;
        State(lihttpto::Url   url,
              ProxyType       type,
              u16             port,
              Option<Vec<u8>> username,
              Vec<u8>         password)
            : url(rstd::move(url)),
              type(type),
              port(port),
              username(rstd::move(username)),
              password(rstd::move(password)) {}
    };
    Arc<State> state_;
    explicit ProxyEndpoint(Arc<State> state) noexcept: state_(rstd::move(state)) {}
    static auto credentials(ref<str> value) -> Vec<u8>;

public:
    static auto make(lihttpto::Url url) -> Result<ProxyEndpoint>;
    auto        clone() const noexcept(noexcept(state_.clone())) -> ProxyEndpoint {
        return ProxyEndpoint(state_.clone());
    }
    auto url() const noexcept(! rstd::panic_::can_unwind) -> const lihttpto::Url& {
        return state_->url;
    }
    auto type() const noexcept(! rstd::panic_::can_unwind) -> ProxyType { return state_->type; }
    auto port() const noexcept(! rstd::panic_::can_unwind) -> u16 { return state_->port; }
    auto host_name() const noexcept(! rstd::panic_::can_unwind) -> String {
        return String::make(*state_->url.host_name());
    }
    auto username() const noexcept(! rstd::panic_::can_unwind) -> Option<slice<u8>> {
        return state_->username.is_some() ? Some(state_->username->as_slice()) : None<slice<u8>>();
    }
    auto password() const noexcept(! rstd::panic_::can_unwind) -> slice<u8> {
        return state_->password.as_slice();
    }
    auto authorization() const -> Option<String>;
};
struct ProxyEnvironment {
    Option<String> http, https, all, no_proxy;
    static auto    capture() -> Result<ProxyEnvironment>;
};
struct ProxyConnectFailure {
    lihttpto::ResponseHead        response;
    Bytes                         body;
    bool                          body_complete {};
    Option<lihttpto::DecodeError> framing;
    Option<Error>                 transport;
};
class ProxyOptions {
    struct Bypass {
        String      host;
        Option<u16> port;
        bool        subdomains {}, all {};
    };
    struct State {
        ProxyMode             mode { ProxyMode::Disabled };
        Option<ProxyEndpoint> http, https, all;
        Vec<Bypass>           bypass;
    };
    Arc<State> state_ { Arc<State>::make() };
    explicit ProxyOptions(Arc<State> state) noexcept: state_(rstd::move(state)) {}

public:
    ProxyOptions() = default;
    static auto disabled() -> ProxyOptions { return ProxyOptions {}; }
    static auto explicit_proxy(lihttpto::Url url) -> Result<ProxyOptions>;
    static auto system() -> Result<ProxyOptions>;
    static auto system(ProxyEnvironment environment) -> Result<ProxyOptions>;
    auto        clone() const noexcept(noexcept(state_.clone())) -> ProxyOptions {
        return ProxyOptions(state_.clone());
    }
    auto mode() const noexcept(! rstd::panic_::can_unwind) -> ProxyMode { return state_->mode; }
    auto enabled() const noexcept(! rstd::panic_::can_unwind) -> bool {
        return state_->http.is_some() || state_->https.is_some() || state_->all.is_some();
    }
    auto explicit_endpoint() const noexcept(! rstd::panic_::can_unwind) -> Option<ProxyEndpoint> {
        return state_->mode == ProxyMode::Explicit ? Some(state_->all->clone())
                                                   : None<ProxyEndpoint>();
    }
    auto validate(ProxyCapabilities supported) const -> Result<empty>;
    auto select(const lihttpto::Url& target) const -> Result<Option<ProxyEndpoint>>;
};
} // namespace lifetchto::http
export namespace rstd
{
template<>
struct Impl<fmt::Display, lifetchto::http::ProxyConnectFailure>
    : ImplBase<lifetchto::http::ProxyConnectFailure> {
    auto fmt(fmt::Formatter& f) const -> bool {
        return f.write_fmt(fmt::Arguments::make("proxy CONNECT returned {}",
                                                this->self().response.status.value()));
    }
};
template<>
struct Impl<fmt::Debug, lifetchto::http::ProxyConnectFailure>
    : Impl<fmt::Display, lifetchto::http::ProxyConnectFailure> {};
template<>
struct Impl<error::Error, lifetchto::http::ProxyConnectFailure>
    : ImplBase<lifetchto::http::ProxyConnectFailure> {
    auto source() const noexcept -> Option<error::ErrorRef> {
        if (this->self().transport.is_some())
            return Some(dyn<error::Error>::from_ref(*this->self().transport));
        if (this->self().framing.is_some())
            return Some(dyn<error::Error>::from_ref(*this->self().framing));
        return None();
    }
};
} // namespace rstd
