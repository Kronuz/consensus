// DTHL0003, the host connection's hello: its bytes, each malformed field refused, another
// version, a longer hello and a reserved flag bit each refused by name (as Peers' DTHL0001 is), the
// checks against this end's hello, T1's RPC and the wire negotiation, and the floor.
#include "consensus/transport/node_hello.h"
#include <cassert>
#include <cstdio>
#include <functional>

using namespace kronuz::consensus::transport;
using kronuz::journal::Corruption;
using kronuz::journal::Unsupported;

namespace {
kronuz::consensus::Identity id(char c) {
	kronuz::consensus::Identity result{};
	result.fill(c);
	return result;
}
NodeHello sample() { return {0x0102030405060708, LinkLane::Bulk, false, id('K'), id('c'), 1, 3}; }

void put32(std::string &bytes, std::size_t at, std::uint32_t v) {
	for (int i = 0; i != 4; ++i)
		bytes[at + i] = char(v >> (8 * i));
}
void put64(std::string &bytes, std::size_t at, std::uint64_t v) {
	for (int i = 0; i != 8; ++i)
		bytes[at + i] = char(v >> (8 * i));
}
template <class E> void refused(std::function<void()> f, std::string_view expect) {
	try {
		f();
	} catch (const E &error) {
		const std::string what = error.what();
		if (what.find(expect) == std::string::npos) {
			std::fprintf(stderr, "expected '%.*s', got '%s'\n", int(expect.size()), expect.data(), what.c_str());
			assert(false);
		}
		return;
	}
	std::fprintf(stderr, "not refused: %.*s\n", int(expect.size()), expect.data());
	assert(false);
}
void decode_refuses(std::string bytes, std::string_view expect) {
	refused<Corruption>([&] { (void)decode_node_hello(bytes); }, expect);
}
} // namespace

int main() {
	// The bytes, field by field.
	const auto bytes = encode_node_hello(sample());
	std::string expect = "DTHL0003";
	expect += std::string("\x08\x07\x06\x05\x04\x03\x02\x01", 8);
	expect += std::string("\x02\0\0\0", 4) + std::string(4, '\0');
	expect += std::string(16, 'K') + std::string(16, 'c');
	expect += std::string(16, '\0') + std::string(8, '\0') + std::string(4, '\0');  // no boot, directory 0, no reason
	expect += std::string("\x01\0\0\0\x03\0\0\0", 8);
	expect += std::string("\x01\0\0\0\x01\0\0\0", 8);  // wire versions 1-1; the default limits follow
	kronuz::consensus::Limits limits;
	for (auto *field : limit_fields(limits))
		kronuz::journal::put64(expect, *field);
	assert(bytes == expect && bytes.size() == node_hello_size);
	assert(decode_node_hello(bytes) == sample());
	auto refusal = sample();
	refusal.refused = true;
	assert(encode_node_hello(refusal)[20] == 1 && decode_node_hello(encode_node_hello(refusal)) == refusal);
	auto booted = sample();
	booted.boot = id('b');
	booted.directory = 0x1122334455667788;
	const auto booted_bytes = encode_node_hello(booted);
	assert(booted_bytes.substr(56, 16) == std::string(16, 'b') && booted_bytes[72] == '\x88' && booted_bytes[79] == '\x11');
	assert(decode_node_hello(booted_bytes) == booted);
	auto boot_refusal = booted;
	boot_refusal.refused = true;
	boot_refusal.reason = 7;
	assert(encode_node_hello(boot_refusal)[80] == 7 && decode_node_hello(encode_node_hello(boot_refusal)) == boot_refusal);

	// Not a hello, or a short one: Corruption.
	decode_refuses(bytes.substr(0, 63), "node hello: truncated");
	decode_refuses({}, "node hello: not DTHL0003");
	decode_refuses("DTHL", "node hello: not DTHL0003");
	decode_refuses(std::string("DTHX0003") + bytes.substr(8), "node hello: not DTHL0003");
	decode_refuses(std::string("DTHL00x3") + bytes.substr(8), "node hello: not DTHL0003");
	// Another version, a longer hello and a reserved flag bit: each refused by name, never Corruption.
	auto version = [&](const char *magic) { return std::string(magic, 8) + bytes.substr(8); };
	refused<Unsupported>([&] { (void)decode_node_hello(version("DTHL0004")); }, "unsupported DTHL0004: this build reads DTHL0003 through DTHL0003");
	refused<Unsupported>([&] { (void)decode_node_hello(version("DTHL0004") + "longer"); }, "unsupported DTHL0004");  // its size is its own
	refused<Unsupported>([&] { (void)decode_node_hello(version("DTHL0002")); }, "unsupported DTHL0002: this build reads DTHL0003");
	refused<Unsupported>([&] { (void)decode_node_hello(version("DTHL0001").substr(0, hello_size)); }, "unsupported DTHL0001");  // Peers' hello
	// The magic alone refuses a later major's hello of any size, before its size is known.
	judge_hello_magic(std::string_view("DTHL000", 7), node_hello_format, "node hello");  // fewer than 8 bytes judge nothing
	judge_hello_magic(std::string_view(bytes).substr(0, 8), node_hello_format, "node hello");
	refused<Unsupported>([&] { judge_hello_magic(std::string_view("DTHL0004", 8), node_hello_format, "node hello"); },
						 "unsupported DTHL0004: this build reads DTHL0003 through DTHL0003");
	refused<Unsupported>([&] { judge_hello_magic(std::string_view(version("DTHL0002")).substr(0, 100), hello_format, "peer hello"); },
						 "unsupported DTHL0002: this build reads DTHL0001 through DTHL0001");
	refused<Corruption>([&] { judge_hello_magic(std::string_view("DTHX0003 ", 9), node_hello_format, "node hello"); }, "node hello: not DTHL0003");
	try {
		(void)decode_node_hello(version("DTHL9999"));
		assert(false);
	} catch (const Unsupported &e) {
		assert(e.family() == "DTHL" && e.found() == 9999 && e.oldest() == 3 && e.newest() == 3);
	}
	refused<HelloRefused>([&] { (void)decode_node_hello(bytes + '\0'); }, "node hello: 181 bytes, DTHL0003 is 180");
	refused<HelloRefused>([&] { (void)decode_node_hello(bytes + std::string(64, 'x')); }, "node hello: 244 bytes");
	auto patched = [&](auto patch) {
		auto b = bytes;
		patch(b);
		return b;
	};
	decode_refuses(patched([](auto &b) { put64(b, 8, 0); }), "node 0");
	decode_refuses(patched([](auto &b) { put32(b, 16, 0); }), "unknown lane");
	decode_refuses(patched([](auto &b) { put32(b, 16, 3); }), "unknown lane");
	refused<HelloRefused>([&] { (void)decode_node_hello(patched([](auto &b) { put32(b, 20, 2); })); }, "node hello: reserved flag bits 2");
	refused<HelloRefused>([&] { (void)decode_node_hello(patched([](auto &b) { put32(b, 20, 0x80000001u); })); }, "reserved flag bits 2147483648");
	for (unsigned bit = 1; bit != 32; ++bit)
		refused<HelloRefused>([&] { (void)decode_node_hello(patched([&](auto &b) { put32(b, 20, 1u << bit); })); }, "reserved flag bits");
	decode_refuses(patched([](auto &b) { b.replace(24, 16, std::string(16, '\0')); }), "zero cluster");
	decode_refuses(patched([](auto &b) { b.replace(40, 16, std::string(16, '\0')); }), "zero connection");
	decode_refuses(patched([](auto &b) { put32(b, 80, 3); }), "a reason without a refusal");
	decode_refuses(patched([](auto &b) { put32(b, 84, 0); }), "invalid RPC version range");
	decode_refuses(patched([](auto &b) { put32(b, 84, 4); }), "invalid RPC version range");  // min 4 > max 3
	decode_refuses(patched([](auto &b) { put32(b, 88, 10000); }), "invalid RPC version range");
	assert(decode_node_hello(patched([](auto &b) { put32(b, 88, 9999); })).rpc_max == 9999);
	auto bad = sample();
	bad.node = 0;
	refused<std::invalid_argument>([&] { (void)encode_node_hello(bad); }, "node 0");

	// Against this end's hello: node 2 dialed node 1's host.
	NodeHello local{1, LinkLane::Bulk, false, id('K'), id('a'), 1, 1};
	NodeHello remote{2, LinkLane::Bulk, false, id('K'), id('b'), 1, 1};
	check_node_hello(remote, local, 2, false);
	refused<std::invalid_argument>([&] { check_node_hello(remote, local, 3, false); }, "not the authenticated node");
	auto self = remote;
	self.node = 1;
	refused<std::invalid_argument>([&] { check_node_hello(self, local, 1, false); }, "from this node");
	auto lane = remote;
	lane.lane = LinkLane::Control;
	refused<std::invalid_argument>([&] { check_node_hello(lane, local, 2, false); }, "another lane");
	auto cluster = remote;
	cluster.cluster = id('X');
	refused<std::invalid_argument>([&] { check_node_hello(cluster, local, 2, false); }, "another cluster");
	auto echo = remote;
	echo.connection = local.connection;
	refused<std::invalid_argument>([&] { check_node_hello(echo, local, 2, false); }, "connection id");
	auto refusing = remote;
	refusing.refused = true;
	refused<std::invalid_argument>([&] { check_node_hello(refusing, local, 2, false); }, "a dialer refused");
	check_node_hello(refusing, local, 2, true);

	// Peers' DTHL0001, the same rule: another version names the magic found and its own, a longer
	// hello is refused by name, a short one or another family is Corruption.
	Hello peer{id('K'), id('g'), id('e'), id('c'), 2, Lane::Control, {}};
	const auto peer_bytes = encode_hello(peer);
	assert(peer_bytes.size() == hello_size && peer_bytes.starts_with("DTHL0001"));
	auto peer_version = [&](const char *magic) { return std::string(magic, 8) + peer_bytes.substr(8); };
	refused<Unsupported>([&] { (void)decode_hello(peer_version("DTHL0002")); }, "unsupported DTHL0002: this build reads DTHL0001 through DTHL0001");
	refused<Unsupported>([&] { (void)decode_hello(peer_version("DTHL0004")); }, "unsupported DTHL0004: this build reads DTHL0001 through DTHL0001");
	refused<Unsupported>([&] { (void)decode_hello(bytes.substr(0, hello_size)); }, "unsupported DTHL0003: this build reads DTHL0001");
	refused<HelloRefused>([&] { (void)decode_hello(peer_bytes + '\0'); }, "peer hello: 121 bytes, DTHL0001 is 120");
	refused<Corruption>([&] { (void)decode_hello(peer_bytes.substr(0, 119)); }, "peer hello: truncated");
	refused<Corruption>([&] { (void)decode_hello(std::string("XTHL0001") + peer_bytes.substr(8)); }, "peer hello: not DTHL0001");

	// T1: min(max_a, max_b) when it is at least max(min_a, min_b); otherwise 0, the lane off.
	auto range = [](std::uint32_t lo, std::uint32_t hi) { return NodeHello{1, LinkLane::Bulk, false, id('K'), id('a'), lo, hi}; };
	assert(negotiate_rpc(range(1, 3), range(2, 5)) == 3);
	assert(negotiate_rpc(range(2, 5), range(1, 3)) == 3);
	assert(negotiate_rpc(range(1, 1), range(1, 1)) == 1);
	assert(negotiate_rpc(range(1, 1), range(2, 2)) == 0);
	assert(negotiate_rpc(range(2, 4), range(1, 2)) == 2);
	assert(negotiate_rpc(range(5, 9), range(1, 4)) == 0);
	// The wire, by the same rule, its result on Link: a 1.0 node (1-1) and a peer of 1-2 speak 1.
	auto wire = [](std::uint32_t lo, std::uint32_t hi) {
		NodeHello h{2, LinkLane::Bulk, false, id('K'), id('b'), 1, 1};
		h.wire_min = lo;
		h.wire_max = hi;
		return h;
	};
	assert(negotiate_wire(wire(1, 1), wire(1, 2)) == 1 && negotiate_wire(wire(1, 2), wire(1, 1)) == 1);
	assert(negotiate_wire(wire(1, 3), wire(2, 5)) == 3 && negotiate_wire(wire(2, 2), wire(1, 1)) == 0);
	assert(negotiate_wire(wire(1, 1), wire(2, 3)) == 0 && negotiate_wire(wire(3, 4), wire(1, 2)) == 0);
	check_node_hello(wire(1, 2), local, 2, false);  // local speaks 1-1
	refused<WireVersionRefused>([&] { check_node_hello(wire(2, 3), local, 2, false); }, "wire versions 2-3 share none with 1-1");
	{
		// An acceptor's refusing reply of a range sharing none: the dialer names it by value.
		auto reply = wire(2, 3);
		reply.refused = true;
		refused<WireVersionRefused>([&] { check_node_hello(reply, local, 2, true); }, "node hello: wire versions 2-3 share none with 1-1");
	}
	refused<HelloRefused>([&] { check_node_hello(wire(2, 2), local, 2, false); }, "share none");  // a WireVersionRefused
	// The floor: release 1's lowest versions, never raised within the major.
	static_assert(wire_floor == 1 && rpc_floor == 1 && wire_version >= wire_floor);
	static_assert(node_hello_size == 180 && hello_size == 120);
	assert(NodeHello{}.wire_min == wire_floor && NodeHello{}.rpc_min == rpc_floor && NodeHello{}.wire_max == wire_version);
	std::printf("node_hello: DTHL0003 bytes, malformed inputs refused, another version, a longer hello and 31 reserved flag bits refused by name, Peers' DTHL0001 the same, 7 checks, RPC and wire negotiation, the floor: passed\n");
	return 0;
}
