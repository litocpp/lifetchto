module;
#include <rstd/macro.hpp>
export module lifetchto.http:disk_format;
import :cache;
using namespace rstd::prelude;
using namespace rstd::literals;
using rstd::alloc::ArcAllocator;
using rstd::bytes::BytesMut;
using rstd::string::SmallStr;

export namespace lifetchto::http::disk_format
{
inline constexpr auto initial_checksum = u64(14695981039346656037ULL);

auto checksum_bytes(u64 value, slice<u8> bytes) -> u64 {
    for (auto byte : bytes)
        value = (value ^ u64(byte.to_primitive())).wrapping_mul(u64(1099511628211ULL));
    return value;
}

struct Record {
    SmallStr      key;
    CacheMetadata metadata;
    u64           body;
    u64           length;
    u64           checksum;
};
} // namespace lifetchto::http::disk_format

namespace lifetchto::http::disk_format
{
namespace
{
constexpr auto magic = "lifetchto-disk-cache-1"_str;

auto corrupt() -> Error {
    return Error::BodySource("invalid disk cache metadata"_Str);
}

auto region(slice<u8> bytes, usize start, usize length) -> slice<u8> {
    return bytes.subslice(start, length);
}

struct Writer {
    BytesMut bytes;
    bool     failed {};

    void append(slice<u8> value) {
        if (failed) return;
        if (bytes.try_reserve(value.len()).is_err()) {
            failed = true;
            return;
        }
        bytes.put_slice(value);
    }

    template<class Integer>
    void number(Integer value) {
        auto encoded = value.to_le_bytes();
        append(encoded.as_slice());
    }

    void byte(u8 value) {
        const rstd::array<u8, 1> encoded { value };
        append(encoded.as_slice());
    }

    void field(slice<u8> value) {
        number(u64(value.len().to_primitive()));
        append(value);
    }

    void headers(const lihttpto::Headers& value) {
        number(u64(value.as_slice().len().to_primitive()));
        for (const auto& header : value.as_slice()) {
            field(header.name.as_str().as_bytes());
            field(header.value.as_slice());
        }
    }
};

struct Reader {
    slice<u8>           remaining;
    const ArcAllocator& allocator;

    auto take(usize size) -> Result<slice<u8>> {
        if (size > remaining.len()) return Err(corrupt());
        auto field = region(remaining, usize(), size);
        remaining  = region(remaining, size, remaining.len() - size);
        return Ok(field);
    }

    template<class Integer>
    auto number() -> Result<Integer> {
        auto                             field = rstd_try(take(usize(sizeof(Integer))));
        rstd::array<u8, sizeof(Integer)> encoded {};
        for (usize i; i < field.len(); ++i) encoded[i] = field[i];
        return Ok(Integer::from_le_bytes(encoded));
    }

    auto flag() -> Result<bool> {
        auto value = rstd_try(byte());
        if (value > u8(1)) return Err(corrupt());
        return Ok(value == u8(1));
    }

    auto byte() -> Result<u8> {
        auto value = rstd_try(take(usize(1)));
        return Ok(u8(value[usize()]));
    }

    auto field() -> Result<slice<u8>> {
        auto size = rstd_try(number<u64>());
        if (size > u64(remaining.len().to_primitive())) return Err(corrupt());
        return take(usize(size.to_primitive()));
    }

    auto text() -> Result<ref<str>> {
        auto bytes = rstd_try(field());
        return rstd::str_::from_utf8(bytes).map_err([](auto) {
            return corrupt();
        });
    }

    auto headers() -> Result<lihttpto::Headers> {
        auto count = rstd_try(number<u64>());
        if (count > u64(remaining.len().to_primitive() / (2 * sizeof(u64)))) return Err(corrupt());
        auto result = lihttpto::Headers::make_in(allocator.clone());
        for (u64 i; i < count; ++i) {
            auto name  = rstd_try(text());
            auto value = rstd_try(field());
            auto entry =
                rstd_try(lihttpto::Header::make_in(name, value, allocator), Err(corrupt()));
            result.push(rstd::move(entry));
        }
        return Ok(rstd::move(result));
    }
};
} // namespace
} // namespace lifetchto::http::disk_format

export namespace lifetchto::http::disk_format
{
auto own_metadata(CacheMetadata metadata, const ArcAllocator& allocator) -> CacheMetadata {
    metadata.request.url     = metadata.request.url.clone_in(allocator);
    metadata.request.headers = metadata.request.headers.clone_in(allocator);
    metadata.policy.fields   = metadata.policy.fields.clone_in(allocator);
    metadata.head.headers    = metadata.head.headers.clone_in(allocator);
    if (metadata.head.reason)
        metadata.head.reason = Some(metadata.head.reason->clone_in(allocator));
    metadata.trailers = metadata.trailers.clone_in(allocator);
    if (! metadata.variant.is_empty())
        metadata.variant =
            Bytes::copy_from_slice_in(metadata.variant.as_slice(), allocator.clone());
    return metadata;
}

auto encode(const Record& record, const ArcAllocator& allocator) -> Result<Bytes> {
    const auto& metadata = record.metadata;
    Writer      writer { BytesMut::make_in(allocator.clone()) };
    writer.append(magic.as_bytes());
    writer.number(record.body);
    writer.number(record.length);
    writer.number(record.checksum);
    writer.field(record.key.as_str().as_bytes());
    writer.field(metadata.request.url.as_ref().as_bytes());
    writer.field(metadata.request.method.as_ref().as_bytes());
    writer.headers(metadata.request.headers);
    writer.number(metadata.head.status.value());
    writer.byte(u8(metadata.head.version.is_some()));
    if (metadata.head.version.is_some()) {
        writer.byte(metadata.head.version->major());
        writer.byte(metadata.head.version->minor());
    }
    writer.byte(u8(metadata.head.reason.is_some()));
    if (metadata.head.reason.is_some()) writer.field(metadata.head.reason->as_slice());
    writer.headers(metadata.head.headers);
    writer.headers(metadata.trailers);
    writer.number(metadata.policy.request_time);
    writer.number(metadata.policy.response_time);
    writer.number(metadata.policy.date_anchor);
    writer.field(metadata.variant.as_slice());
    writer.number(checksum_bytes(initial_checksum, writer.bytes.as_slice()));
    if (writer.failed) return Err(Error::Capacity());
    return Ok(rstd::move(writer.bytes).freeze());
}

auto decode(slice<u8> bytes, const ArcAllocator& allocator) -> Result<Record> {
    constexpr auto footer_size = usize(sizeof(u64));
    if (bytes.len() < magic.as_bytes().len() + footer_size) return Err(corrupt());
    auto   size = bytes.len() - footer_size;
    Reader reader { region(bytes, usize(), size), allocator };
    Reader footer { region(bytes, size, footer_size), allocator };
    auto   checksum = rstd_try(footer.number<u64>());
    if (checksum != checksum_bytes(initial_checksum, reader.remaining)) return Err(corrupt());
    auto header = rstd_try(reader.take(magic.as_bytes().len()));
    if (header != magic.as_bytes()) return Err(corrupt());

    auto body          = rstd_try(reader.number<u64>());
    auto length        = rstd_try(reader.number<u64>());
    auto body_checksum = rstd_try(reader.number<u64>());
    auto key           = rstd_try(reader.text());
    auto url_text      = rstd_try(reader.text());
    auto method_text   = rstd_try(reader.text());
    auto url    = rstd_try(lihttpto::Url::parse_http_in(url_text, allocator), Err(corrupt()));
    auto method = rstd_try(lihttpto::Method::parse(method_text), Err(corrupt()));
    auto request_fields = rstd_try(reader.headers());
    auto status_value   = rstd_try(reader.number<u16>());
    auto status         = rstd_try(lihttpto::StatusCode::make(status_value), Err(corrupt()));

    Option<lihttpto::MessageVersion> version;
    if (rstd_try(reader.flag())) {
        auto major = rstd_try(reader.byte());
        auto minor = rstd_try(reader.byte());
        version    = Some(lihttpto::MessageVersion(major, minor));
    }
    Option<lihttpto::HeaderValue> reason;
    if (rstd_try(reader.flag())) {
        auto value = rstd_try(reader.field());
        reason = Some(rstd_try(lihttpto::HeaderValue::make_in(value, allocator), Err(corrupt())));
    }
    auto response_fields = rstd_try(reader.headers());
    auto trailers        = rstd_try(reader.headers());
    auto request_time    = rstd_try(reader.number<i64>());
    auto response_time   = rstd_try(reader.number<i64>());
    auto date_anchor     = rstd_try(reader.number<i64>());
    auto variant         = rstd_try(reader.field());
    if (! reader.remaining.is_empty()) return Err(corrupt());

    auto policy = lihttpto::CachePolicy::make_in(
        response_fields, allocator, request_time, response_time, Some(date_anchor));
    return Ok(Record {
        SmallStr::make_in(key, allocator.clone()),
        { { rstd::move(url), rstd::move(method), rstd::move(request_fields) },
          { status, rstd::move(response_fields), version, rstd::move(reason) },
          rstd::move(trailers),
          rstd::move(policy),
          variant.is_empty() ? Bytes {} : Bytes::copy_from_slice_in(variant, allocator.clone()) },
        body,
        length,
        body_checksum });
}
} // namespace lifetchto::http::disk_format
