#pragma once
#include <algorithm>
#include <array>
#include <consensus/types.h>
#include <journal/codec.h>
#include <stdexcept>
#include <string>

namespace kronuz::consensus::transport {
// A hello this build does not speak, refused by name (docs/mechanisms/hello.md, "Refusals"): a
// longer one, a reserved flag bit, or wire versions that share none. Another hello version is
// kronuz::journal::Unsupported, which names the magic found and the one this build reads.
struct HelloRefused : std::invalid_argument {
	using std::invalid_argument::invalid_argument;
};
// The magic alone, once its 8 bytes have arrived: another version, whatever its size, is refused
// by name without waiting for a size this build does not know. Fewer bytes judge nothing.
inline void judge_hello_magic(std::string_view bytes, const kronuz::journal::Format &format, const char *what) {
	if (bytes.size() >= 8 && !kronuz::journal::judge(format, bytes.substr(0, 8)))
		throw kronuz::journal::Corruption(std::string(what) + ": not " + format.magic(format.newest));
}
// A hello's magic, its family and version read apart, then its size: another version may have
// another size, so the version is judged first. Bytes that are no hello of the family, or a shorter
// one, are Corruption.
inline void judge_hello(std::string_view bytes, const kronuz::journal::Format &format, std::size_t size,
						const char *what) {
	if (!kronuz::journal::judge(format, bytes))
		throw kronuz::journal::Corruption(std::string(what) + ": not " + format.magic(format.newest));
	if (bytes.size() > size)
		throw HelloRefused(std::string(what) + ": " + std::to_string(bytes.size()) + " bytes, " +
						   format.magic(format.newest) + " is " + std::to_string(size));
	if (bytes.size() < size)
		throw kronuz::journal::Corruption(std::string(what) + ": truncated");
}
using Fingerprint = std::array<unsigned char, 32>;
enum class Lane : std::uint64_t { Control = 1, Bulk = 2 };
struct Hello {
	kronuz::consensus::Identity cluster{}, group{}, epoch{}, connection{};
	kronuz::consensus::NodeId node = 0;
	Lane lane = Lane::Control;
	Fingerprint profile{};
};
inline constexpr std::size_t hello_size = 120;
inline constexpr kronuz::journal::Format hello_format{"DTHL", 4, 1, 1};  // Peers' DTHL0001, permanent for the major
inline std::string encode_hello(const Hello &hello) {
	using namespace kronuz::consensus;
	if (!hello.node || hello.cluster == Identity{} || hello.group == Identity{} ||
		hello.epoch == Identity{} || hello.connection == Identity{} ||
		(hello.lane != Lane::Control && hello.lane != Lane::Bulk))
		throw std::invalid_argument("invalid peer hello");
	std::string bytes("DTHL0001", 8);
	kronuz::journal::put64(bytes, hello.node);
	kronuz::journal::put64(bytes, static_cast<std::uint64_t>(hello.lane));
	for (auto id : {hello.cluster, hello.group, hello.epoch, hello.connection})
		bytes.append(id.data(), id.size());
	bytes.append(reinterpret_cast<const char *>(hello.profile.data()), hello.profile.size());
	return bytes;
}
inline Hello decode_hello(std::string_view bytes) {
	judge_hello(bytes, hello_format, hello_size, "peer hello");
	bytes.remove_prefix(8);
	Hello result;
	result.node = kronuz::journal::get64(bytes);
	result.lane = static_cast<Lane>(kronuz::journal::get64(bytes));
	for (auto *id : {&result.cluster, &result.group, &result.epoch, &result.connection}) {
		std::copy_n(bytes.begin(), id->size(), id->begin());
		bytes.remove_prefix(id->size());
	}
	std::copy_n(bytes.begin(), result.profile.size(), result.profile.begin());
	(void)encode_hello(result);
	return result;
}
// Certificate admission must have established authenticated_node independently.
inline void validate_hello(const Hello &remote, const Hello &local,
						   kronuz::consensus::NodeId authenticated_node, Lane lane) {
	if (remote.node != authenticated_node || remote.node == local.node || remote.lane != lane ||
		remote.cluster != local.cluster || remote.group != local.group || remote.epoch != local.epoch ||
		remote.profile != local.profile || remote.connection == local.connection)
		throw std::invalid_argument("incompatible authenticated peer hello");
}
} // namespace kronuz::consensus::transport
