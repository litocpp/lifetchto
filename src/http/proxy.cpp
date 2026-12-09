module lifetchto.http;
import :proxy;
import :route;
using namespace rstd::prelude;
using namespace rstd::literals;
namespace lifetchto::http
{
auto ProxyEndpoint::credentials(ref<str> value) -> Vec<u8> {
    Vec<u8> result;
    for (usize i {}; i < value.len(); ++i) {
        auto byte = value.as_bytes()[i];
        if (byte == u8('%') && i + usize(2) < value.len()) {
            auto high = rstd::ascii::digit_value(value.as_bytes()[i + usize(1)], u8(16));
            auto low  = rstd::ascii::digit_value(value.as_bytes()[i + usize(2)], u8(16));
            if (high.is_some() && low.is_some()) {
                result.push(u8(high->to_primitive() * 16 + low->to_primitive()));
                i += usize(2);
                continue;
            }
        }
        result.push(u8(byte));
    }
    return result;
}

auto ProxyEndpoint::make(lihttpto::Url url) -> Result<ProxyEndpoint> {
    if (url.host().is_none() || url.host()->is_empty() || url.query().is_some() ||
        url.fragment().is_some() || (! url.path().is_empty() && url.path() != "/"_str))
        return Err(Error::InvalidOptions(
            "proxy requires an origin without path, query or fragment"_Str));
    auto scheme = url.scheme();
    if (scheme.is_none()) return Err(Error::InvalidOptions("proxy scheme is required"_Str));
    ProxyType type;
    if (*scheme == "http"_str)
        type = ProxyType::Http;
    else if (*scheme == "https"_str)
        type = ProxyType::Https;
    else if (*scheme == "socks4"_str)
        type = ProxyType::Socks4;
    else if (*scheme == "socks4a"_str)
        type = ProxyType::Socks4a;
    else if (*scheme == "socks5"_str)
        type = ProxyType::Socks5;
    else if (*scheme == "socks5h"_str)
        type = ProxyType::Socks5h;
    else
        return Err(Error::Unsupported("unsupported proxy scheme"_Str));
    auto port = url.effective_port();
    if (port.is_none() && url.port().is_some()) {
        auto parsed = rstd::Impl<rstd::str_::FromStr, u16>::from_str(*url.port());
        if (parsed.is_err()) return Err(Error::InvalidOptions("invalid proxy port"_Str));
        port = Some(parsed.unwrap());
    }
    if (port.is_none()) port = Some(u16(1080));
    if (*port == u16()) return Err(Error::InvalidOptions("proxy port must be positive"_Str));
    Option<Vec<u8>> username;
    Vec<u8>         password;
    if (url.userinfo().is_some()) {
        username = Some(credentials(url.username()));
        password = credentials(url.password());
        if ((type == ProxyType::Socks5 || type == ProxyType::Socks5h) &&
            (username->len() > usize(255) || password.len() > usize(255)))
            return Err(Error::InvalidOptions("invalid SOCKS5 credential length"_Str));
    }
    auto origin = rstd::format("{}://{}", *scheme, *url.host());
    if (url.port().is_some()) {
        origin.push_ascii(':');
        origin.push_str(*url.port());
    }
    origin.push_str(url.path());
    auto sanitized = lihttpto::Url::parse(origin.as_str());
    if (sanitized.is_err()) return Err(Error::InvalidOptions("invalid proxy origin"_Str));
    return Ok(ProxyEndpoint(Arc<State>::make(
        rstd::move(*sanitized), type, *port, rstd::move(username), rstd::move(password))));
}

auto ProxyEndpoint::authorization() const -> Option<String> {
    if (state_->username.is_none()) return None();
    Vec<u8> input;
    input.extend_from_slice(state_->username->as_slice());
    input.push(u8(':'));
    input.extend_from_slice(state_->password.as_slice());
    constexpr char alphabet_storage[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const auto alphabet = slice<char>::from_array(alphabet_storage);
    String     result   = "Basic "_Str;
    auto       bytes    = input.as_slice();
    for (usize i {}; i < input.len(); i += usize(3)) {
        auto first  = bytes[i].to_primitive();
        auto second = i + usize(1) < input.len() ? bytes[i + usize(1)].to_primitive() : 0;
        auto third  = i + usize(2) < input.len() ? bytes[i + usize(2)].to_primitive() : 0;
        result.push_ascii(alphabet[usize(first >> 2)]);
        result.push_ascii(alphabet[usize(((first & 3) << 4) | (second >> 4))]);
        result.push_ascii(i + usize(1) < input.len()
                              ? alphabet[usize(((second & 15) << 2) | (third >> 6))]
                              : '=');
        result.push_ascii(i + usize(2) < input.len() ? alphabet[usize(third & 63)] : '=');
    }
    return Some(rstd::move(result));
}

auto ProxyEnvironment::capture() -> Result<ProxyEnvironment> {
    auto read = [](ref<str> lower, ref<str> upper) -> Result<Option<String>> {
        for (auto name : array<ref<str>, 2> { lower, upper }) {
            auto value = rstd::env::var(name);
            if (value.is_ok()) return Ok(Some(rstd::move(value).unwrap()));
            if (value.as_ref().unwrap_err().kind != rstd::env::VarError::Kind::NotPresent)
                return Err(Error::InvalidOptions("proxy environment must contain Unicode"_Str));
        }
        return Ok(None<String>());
    };
    auto http = read("http_proxy"_str, "HTTP_PROXY"_str);
    if (http.is_err()) return Err(rstd::move(http).unwrap_err());
    auto https = read("https_proxy"_str, "HTTPS_PROXY"_str);
    if (https.is_err()) return Err(rstd::move(https).unwrap_err());
    auto all = read("all_proxy"_str, "ALL_PROXY"_str);
    if (all.is_err()) return Err(rstd::move(all).unwrap_err());
    auto no = read("no_proxy"_str, "NO_PROXY"_str);
    if (no.is_err()) return Err(rstd::move(no).unwrap_err());
    return Ok(ProxyEnvironment { rstd::move(http).unwrap(),
                                 rstd::move(https).unwrap(),
                                 rstd::move(all).unwrap(),
                                 rstd::move(no).unwrap() });
}

auto ProxyOptions::explicit_proxy(lihttpto::Url url) -> Result<ProxyOptions> {
    auto endpoint = ProxyEndpoint::make(rstd::move(url));
    if (endpoint.is_err()) return Err(rstd::move(endpoint).unwrap_err());
    State state { .mode = ProxyMode::Explicit, .all = Some(rstd::move(endpoint).unwrap()) };
    return Ok(ProxyOptions(Arc<State>::make(rstd::move(state))));
}

auto ProxyOptions::system() -> Result<ProxyOptions> {
    auto environment = ProxyEnvironment::capture();
    if (environment.is_err()) return Err(rstd::move(environment).unwrap_err());
    return system(rstd::move(environment).unwrap());
}

auto ProxyOptions::system(ProxyEnvironment environment) -> Result<ProxyOptions> {
    auto parse = [](Option<String> value) -> Result<Option<ProxyEndpoint>> {
        if (value.is_none() || value->is_empty()) return Ok(None<ProxyEndpoint>());
        auto url = lihttpto::Url::parse(value->as_str());
        if (url.is_err())
            return Err(Error::InvalidOptions("invalid proxy URL in environment snapshot"_Str));
        auto endpoint = ProxyEndpoint::make(rstd::move(url).unwrap());
        if (endpoint.is_err()) return Err(rstd::move(endpoint).unwrap_err());
        return Ok(Some(rstd::move(endpoint).unwrap()));
    };
    auto http = parse(rstd::move(environment.http));
    if (http.is_err()) return Err(rstd::move(http).unwrap_err());
    auto https = parse(rstd::move(environment.https));
    if (https.is_err()) return Err(rstd::move(https).unwrap_err());
    auto all = parse(rstd::move(environment.all));
    if (all.is_err()) return Err(rstd::move(all).unwrap_err());
    State state { .mode  = ProxyMode::System,
                  .http  = rstd::move(http).unwrap(),
                  .https = rstd::move(https).unwrap(),
                  .all   = rstd::move(all).unwrap() };
    if (environment.no_proxy.is_some()) {
        auto input = environment.no_proxy->as_str();
        if (input.len() > usize(65536)) return Err(Error::TooLarge());
        usize begin;
        for (usize end; end <= input.len(); ++end) {
            if (end != input.len() && input.as_bytes()[end] != u8(',')) continue;
            auto token = input.get(begin, end).unwrap().trim_ascii();
            begin      = end + usize(1);
            if (token.is_empty()) continue;
            if (token == "*"_str) {
                state.bypass.push(Bypass { {}, {}, false, true });
                continue;
            }
            if (token.starts_with("."_str)) token = token.get(usize(1), token.len()).unwrap();
            if (token.find("*"_str).is_some())
                return Err(Error::InvalidOptions(
                    "NO_PROXY supports only a complete wildcard or host suffix"_Str));
            auto authority = lihttpto::parse_authority(token.as_bytes());
            auto canonical =
                lihttpto::Url::parse_http(rstd::format("http://{}", token).as_str());
            if (authority.is_err() || canonical.is_err() ||
                authority->kind == lihttpto::HostKind::Future)
                return Err(Error::InvalidOptions(
                    "NO_PROXY requires a host with an optional port; CIDR is unsupported"_Str));
            state.bypass.push(Bypass { String::make(*canonical->host()),
                                       authority->port,
                                       authority->kind == lihttpto::HostKind::Name,
                                       false });
        }
    }
    return Ok(ProxyOptions(Arc<State>::make(rstd::move(state))));
}

auto ProxyOptions::validate(ProxyCapabilities supported) const -> Result<empty> {
    if (state_->mode == ProxyMode::System && ! supported.system_snapshot)
        return Err(
            Error::Unsupported("backend does not support a shared system proxy snapshot"_Str));
    for (auto endpoint : array<ref<Option<ProxyEndpoint>>, 3> {
             ref<Option<ProxyEndpoint>>::from_ref(state_->http),
             ref<Option<ProxyEndpoint>>::from_ref(state_->https),
             ref<Option<ProxyEndpoint>>::from_ref(state_->all) }) {
        if (endpoint->is_none()) continue;
        bool accepted;
        switch ((**endpoint).type()) {
        case ProxyType::Http: accepted = supported.http; break;
        case ProxyType::Https: accepted = supported.https; break;
        case ProxyType::Socks4: accepted = supported.socks4; break;
        case ProxyType::Socks4a: accepted = supported.socks4a; break;
        case ProxyType::Socks5: accepted = supported.socks5; break;
        case ProxyType::Socks5h: accepted = supported.socks5h; break;
        }
        if (! accepted)
            return Err(Error::Unsupported("backend does not support this proxy type"_Str));
    }
    return Ok(empty {});
}

auto ProxyOptions::select(const lihttpto::Url& target) const -> Result<Option<ProxyEndpoint>> {
    auto origin = target.http_origin();
    if (origin.is_none())
        return Err(Error::InvalidOptions("proxy selection requires an HTTP origin"_Str));
    for (const auto& rule : state_->bypass) {
        if (rule.port.is_some() && *rule.port != origin->port) continue;
        if (rule.all || rule.host == origin->host ||
            (rule.subdomains &&
             origin->host.as_str().ends_with(rstd::format(".{}", rule.host).as_str())))
            return Ok(None<ProxyEndpoint>());
    }
    const auto& specific = origin->scheme == "https"_str ? state_->https : state_->http;
    const auto& selected = specific.is_some() ? specific : state_->all;
    return Ok(selected.is_some() ? Some(selected->clone()) : None<ProxyEndpoint>());
}
} // namespace lifetchto::http
