/*
 * Copyright (c) 2026 Germán Méndez Bravo (Kronuz)
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

// Track C, T1: stores written at consensus b7073bb (Detent's pin) recover unchanged. The
// fixtures in test/fixtures/b7073bb come from that commit's encoders
// (fixtures/b7073bb/old_writer.cc.txt). With --write DIR, writes the formats Track C added,
// which tools/compat.sh feeds to b7073bb's reader, expecting each refused.
// Release compatibility (Xapiand's R2): a membership at the host's write version decodes to the
// same value, and a store holding an unknown record version is refused as unsupported before
// recovery changes a byte (docs/mechanisms/hello.md).
#include "consensus/checkpoint.h"
#include "consensus/membership.h"
#include "consensus/snapshot.h"
#include "consensus/storage.h"
#include "consensus/transport/codec.h"
#include "consensus/worker.h"
#include "completion/posix.h"
#include "journal/journal.h"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <string>
#include <string_view>
#include <unistd.h>

using namespace kronuz::consensus;

namespace {

int checks = 0, failures = 0;
void check(bool value, const char* what) {
	++checks;
	if (!value) { ++failures; std::fprintf(stderr, "FAIL: %s\n", what); }
}
std::string read(const std::string& path) {
	std::ifstream in(path, std::ios::binary);
	return {std::istreambuf_iterator<char>(in), {}};
}
void write(const std::string& path, const std::string& bytes) { std::ofstream(path, std::ios::binary) << bytes; }
FixedConfiguration fixture_config() {
	FixedConfiguration c; c.cluster[0] = 'T'; c.cluster[1] = '1'; c.configuration[0] = 'O'; c.local = 1; c.voters = {1, 2, 3};
	return c;
}

void old_stores(const std::string& dir) {
	const auto c = fixture_config();
	Recovery recovery(c);
	recovery.replay(1, read(dir + "/init"));
	recovery.replay(2, read(dir + "/batch-2"));
	recovery.replay(3, read(dir + "/batch-3"));
	recovery.replay(4, read(dir + "/batch-4"));
	auto state = recovery.finish(4);
	check(state.hard == HardState{2, 2, 2} && state.entries.size() == 3 && state.entries[1].payload == "alpha" && state.entries[2].payload == std::string("b\0c", 3) &&
		!state.membership, "a b7073bb store recovers its hard state and log, with the fixed voters");
	check(read(dir + "/init") == encode_initialization(c), "an all-voter founding still writes b7073bb's initialization record byte for byte");
	kronuz::journal::ArtifactDescriptor application{{'A', 'P'}, 5, kronuz::journal::crc32c("image")};
	for (const char* name : {"/checkpoint-v1", "/checkpoint-v2"}) {
		auto bundle = decode_checkpoint(read(dir + name), c, 4, application);
		check(bundle.state.base_index == 2 && bundle.state.entries.size() == 1 && !bundle.state.membership, "a b7073bb checkpoint bundle decodes");
	}
	check(read(dir + "/checkpoint-v2") == encode_checkpoint(decode_checkpoint(read(dir + "/checkpoint-v2"), c, 4, application), {}), "a fixed group's bundle re-encodes to b7073bb's bytes");
	SnapshotPolicy policy{c.cluster, c.configuration, 7, 1 << 20};
	auto snapshot = decode_snapshot(read(dir + "/snapshot-v1"), policy);
	check(snapshot.through == 2 && !snapshot.membership && encode_snapshot(snapshot, policy) == read(dir + "/snapshot-v1"), "a b7073bb snapshot descriptor decodes and re-encodes unchanged");
}

void write_new(const std::string& dir) {
	const auto c = fixture_config();
	Membership witness{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Witness}}, 4, 0};
	write(dir + "/init-v2", encode_initialization(c, witness));
	FixedConfiguration j = c; j.local = 7; j.voters.clear();
	write(dir + "/join", encode_join(j));
	Membership with4 = fixed_membership(c); with4.members.push_back({4, 4, MemberRole::Learner}); with4.next_incarnation = 5;
	write(dir + "/batch-configuration", encode_storage_batch(StorageBatch{std::nullopt, LogMutation{1, {{1, 1, EntryKind::Configuration, encode_membership(with4)}}}}));
	RecoveredState state; state.configuration = c; state.hard = HardState{2, 2, 3}; state.base_index = 2; state.base_term = 1; state.applied_index = 2;
	state.entries = {{3, 2, EntryKind::Command, "x"}}; state.membership = with4;
	kronuz::journal::ArtifactDescriptor application{{'A', 'P'}, 5, kronuz::journal::crc32c("image")};
	write(dir + "/checkpoint-v3", encode_checkpoint(state, 4, application));
	SnapshotPolicy policy{c.cluster, c.configuration, 7, 1 << 20};
	write(dir + "/frame-timeoutnow", transport::encode(TimeoutNow{7, 11, 21}));
	write(dir + "/snapshot-v2", encode_snapshot(SnapshotDescriptor{c.cluster, c.configuration, 7, 2, 1, 5, kronuz::journal::crc32c("image"), with4}, policy));
}

template <class E, class F> bool refuses(F f, std::string_view expect) {
	try { f(); } catch (const E& error) {
		if (std::string_view(error.what()).find(expect) != std::string_view::npos) { return true; }
		std::fprintf(stderr, "expected '%.*s', got '%s'\n", int(expect.size()), expect.data(), error.what());
		return false;
	} catch (const std::exception& error) {
		std::fprintf(stderr, "expected '%.*s', got another error: '%s'\n", int(expect.size()), expect.data(), error.what());
		return false;
	}
	std::fprintf(stderr, "not refused: %.*s\n", int(expect.size()), expect.data());
	return false;
}

// The write-version knob (R2 item 5): a Configuration entry's membership at the host's version
// decodes to the value written; a version that cannot carry it is refused before any byte.
void write_version() {
	Membership plain{{{1, 1, MemberRole::Voter}, {2, 2, MemberRole::Voter}, {3, 3, MemberRole::Learner}}, 4, 0};
	Membership limited = plain; limited.limits = Limits{}; limited.limits->command_bytes = 4096;
	const auto old = encode_membership(plain, 1);
	check(old.substr(0, 4) == "RFTM" && old.substr(4, 8) == std::string("\x01\0\0\0\0\0\0\0", 8), "a membership written at version 1 is RFTM version 1");
	check(decode_membership(old) == plain && encode_membership(plain) == old, "version 1 and the current version write a limitless membership alike, and it decodes to the value");
	const auto current = encode_membership(limited);
	check(current.substr(4, 8) == std::string("\x02\0\0\0\0\0\0\0", 8) && decode_membership(current) == limited, "limits need version 2, which decodes to the value");
	check(refuses<std::invalid_argument>([&] { (void)encode_membership(limited, 1); }, "limits need version 2, the host writes 1"), "a host at version 1 cannot write limits");
	check(refuses<std::invalid_argument>([&] { (void)encode_membership(plain, 0); }, "unknown write version 0"), "write version 0 refused");
	check(refuses<std::invalid_argument>([&] { (void)encode_membership(plain, membership_version + 1); }, "unknown write version 3"), "a write version past this build's refused");
	// A Configuration entry at version 1, in a batch: recovery reads it back by value.
	const auto c = fixture_config();
	Recovery recovery(c);
	recovery.replay(1, encode_initialization(c));
	recovery.replay(2, encode_storage_batch(StorageBatch{HardState{1, std::nullopt, 0}, LogMutation{1, {{1, 1, EntryKind::Configuration, old}}}}));
	auto state = recovery.finish(2);
	check(state.entries.size() == 1 && decode_membership(state.entries[0].payload) == plain, "a Configuration entry written at version 1 recovers to the membership written");
}

// Every regular file under `dir`, by name, with its bytes.
std::map<std::string, std::string> snapshot_of(const std::filesystem::path& dir) {
	std::map<std::string, std::string> files;
	for (const auto& entry : std::filesystem::recursive_directory_iterator(dir)) {
		if (entry.is_regular_file()) { files[std::filesystem::relative(entry.path(), dir).string()] = read(entry.path().string()); }
	}
	return files;
}

// R2 item 6: a store whose record names an unknown version of a known family is refused as
// unsupported, naming the version found and the window read, with the directory byte-identical.
void unknown_storage_versions() {
	FixedConfiguration c; c.local = 1; c.voters = {1}; c.cluster[0] = 'C'; c.configuration[0] = 'V';
	Limits limits; limits.command_bytes = 1024; limits.rpc_bytes = 2048; limits.log_bytes = 4096; limits.log_entries = 32; limits.control_entries = 4; limits.rpc_entries = 4;
	const kronuz::journal::AdmissionLimits admission{{4000, 100}, {2000, 3}, {1000, 4}, 5, 3};
	const kronuz::journal::PosixIOOptions full{kronuz::journal::FlushMode::full};
	const auto known_batch = encode_storage_batch(StorageBatch{HardState{1, 1, 0}, std::nullopt});
	auto renamed = [](std::string bytes, const char* magic) { bytes.replace(0, 8, magic, 8); return bytes; };
	struct Case { const char* name; std::vector<std::string> records; const char* expect; };
	const std::vector<Case> cases{
		{"known", {encode_initialization(c), known_batch}, nullptr},
		{"RFTBTCH3", {encode_initialization(c), known_batch, renamed(known_batch, "RFTBTCH3")}, "unsupported RFTBTCH3: this build reads RFTBTCH1 through RFTBTCH2"},
		{"RFTBTCH0", {encode_initialization(c), renamed(known_batch, "RFTBTCH0") + "longer"}, "unsupported RFTBTCH0: this build reads RFTBTCH1 through RFTBTCH2"},
		{"RFTINIT3", {renamed(encode_initialization(c), "RFTINIT3") + std::string(64, 'x')}, "unsupported RFTINIT3: this build reads RFTINIT1 through RFTINIT2"},
		{"RFTJOIN2", {renamed(encode_initialization(c), "RFTJOIN2")}, "unsupported RFTJOIN2: this build reads RFTJOIN1 through RFTJOIN1"},
	};
	for (const auto& test : cases) {
		auto directory = std::filesystem::current_path() / ".scratch" / ("compat-" + std::string(test.name) + "-" + std::to_string(::getpid()));
		std::filesystem::remove_all(directory); std::filesystem::create_directories(directory);
		struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
		{
			kronuz::journal::PosixIO io(directory, full); kronuz::journal::Journal journal(io, 1024 * 1024);
			kronuz::journal::Identity identity{}; identity[0] = 'U'; journal.create(identity);
			for (const auto& record : test.records) { journal.append_batch(record); }
		}
		const auto before = snapshot_of(directory);
		auto io = std::make_shared<kronuz::journal::PosixIO>(directory, full);
		bool recovered = false;
		std::string refused;
		try {
			Worker worker(io, c, admission, limits);
			worker.recover([](auto&) {});
			for (unsigned turn = 0; !worker.ready() && turn < 100; ++turn) { worker.run_one({turn, 100}); }
			recovered = worker.ready();
			worker.close();
			for (unsigned turn = 0; !worker.drained() && turn < 100; ++turn) { worker.run_one({turn, 100}); }
		} catch (const kronuz::journal::Unsupported& error) {
			refused = error.what();
		} catch (const std::exception& error) {
			refused = std::string("not Unsupported: ") + error.what();
		}
		const std::string name = test.name;
		if (!test.expect) {
			check(recovered && refused.empty(), ("a store of known versions recovers: " + refused).c_str());
			continue;
		}
		check(!recovered && refused == test.expect, (name + " refused as unsupported by name, got: " + refused).c_str());
		check(snapshot_of(directory) == before, (name + ": the directory is byte-identical after the refusal").c_str());
	}
	// The closed hard state a shared group's close writes, by the same rule.
	const auto closed = encode_closed_hard(HardState{2, 1, 1}, c);
	check(decode_closed_hard(closed, c) == HardState{2, 1, 1}, "RFTHARD2 decodes");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_closed_hard(renamed(closed, "RFTHARD3") + "longer", c); }, "unsupported RFTHARD3: this build reads RFTHARD2 through RFTHARD2"), "RFTHARD3 refused as unsupported");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_closed_hard(renamed(closed, "RFTHARD1"), c); }, "unsupported RFTHARD1"), "RFTHARD1, never written, refused as unsupported");
	check(refuses<kronuz::journal::Corruption>([&] { (void)decode_closed_hard(renamed(closed, "XFTHARD2"), c); }, "closed hard state"), "another family is Corruption");
}

}  // namespace

int main(int argc, char** argv) {
	if (argc == 3 && std::string_view(argv[1]) == "--write") { write_new(argv[2]); return 0; }
	const std::string dir = argc > 1 ? argv[1] : "test/fixtures/b7073bb";
	try { old_stores(dir); } catch (const std::exception& error) { check(false, error.what()); }
	try { write_version(); } catch (const std::exception& error) { check(false, error.what()); }
	try { unknown_storage_versions(); } catch (const std::exception& error) { check(false, error.what()); }
	std::printf("%d compatibility checks, %d failures\n", checks, failures);
	return failures ? 1 : 0;
}
