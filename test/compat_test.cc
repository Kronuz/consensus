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

// One voter's Core, its Persists and commits answered at once.
struct Solo {
	static RecoveredState founding(const FixedConfiguration& c) { RecoveredState s; s.configuration = c; return s; }
	Core core;
	std::uint64_t now = 100;
	RequestId request = 0;
	std::vector<Entry> configured;  // each Configuration entry the Core persisted
	std::optional<Reject> rejected;
	explicit Solo(const FixedConfiguration& c) : core(c, founding(c), Limits{}, Timing{20, 40, 100, 200, 60000}) {
		consume(core.step(Tick{now, 100})); consume(core.step(Start{}));
		for (unsigned turn = 0; turn < 100 && core.role() != Role::Leader; ++turn) { tick(); }
	}
	void tick() { now += 10; consume(core.step(Tick{now, 100})); }
	void consume(Actions actions) {
		for (auto& a : actions) {
			if (auto p = std::get_if<Persist>(&a)) {
				if (p->batch.log) { for (const auto& e : p->batch.log->entries) { if (e.kind == EntryKind::Configuration) { configured.push_back(e); } } }
				consume(core.step(Persisted{p->token}));
			} else if (auto c = std::get_if<Committed>(&a)) {
				consume(core.step(Applied{c->entries.back().index}));
			} else if (auto r = std::get_if<Reject>(&a)) {
				rejected = *r;
			}
		}
	}
	// Proposes `next` once the leader may change, and runs until it commits; the refusal, if any.
	std::optional<RejectReason> change(const Membership& next) {
		for (unsigned turn = 0; turn < 100; ++turn) {
			rejected.reset();
			consume(core.step(ChangeMembership{++request, next}));
			if (rejected && (rejected->reason == RejectReason::NotReady || rejected->reason == RejectReason::Busy)) { tick(); continue; }
			if (rejected) { return rejected->reason; }
			for (unsigned more = 0; more < 100 && core.committed_membership() != next; ++more) { tick(); }
			return std::nullopt;
		}
		return RejectReason::NotReady;
	}
};
bool rftm_version(const Entry& entry, char version) {
	return entry.payload.substr(0, 4) == "RFTM" && entry.payload.substr(4, 8) == std::string(1, version) + std::string(7, '\0');
}

// R2 item 5 through the Core: each Configuration entry it writes is at most the host's write
// version, raised only to the committed configuration's own, and applies to the membership
// proposed; one the knob cannot carry is refused before any byte.
void core_write_version() {
	FixedConfiguration c; c.local = 1; c.voters = {1}; c.cluster[0] = 'K'; c.configuration[0] = 'W';
	Solo solo(c);
	auto& core = solo.core;
	check(core.role() == Role::Leader && core.write_version() == membership_version, "a solo voter leads, its knob at the current version by default");
	core.write_version(1);
	check(refuses<std::invalid_argument>([&] { core.write_version(0); }, "unknown write version 0") &&
		refuses<std::invalid_argument>([&] { core.write_version(membership_version + 1); }, "unknown write version 3") && core.write_version() == 1,
		"the Core refuses a write version this build does not write, keeping its own");
	Membership learner = core.membership(); learner.members.push_back({learner.next_incarnation, 9, MemberRole::Learner}); ++learner.next_incarnation;
	check(!solo.change(learner) && !solo.configured.empty() && rftm_version(solo.configured.back(), 1), "at knob 1 the Core writes the learner's Configuration entry as RFTM version 1");
	check(decode_membership(solo.configured.back().payload) == learner && core.committed_membership() == learner, "the version 1 entry applies to the membership proposed");
	const auto written = solo.configured.size();
	Membership limited = core.membership(); limited.limits = Limits{};
	const auto refused = solo.change(limited);
	check(refused == RejectReason::InvalidMembership && solo.configured.size() == written && core.membership() == learner,
		"at knob 1 a membership carrying limits is refused as invalid, nothing written");
	core.write_version(2);
	check(!solo.change(limited) && solo.configured.size() == written + 1 && rftm_version(solo.configured.back(), 2) &&
		decode_membership(solo.configured.back().payload) == limited && core.committed_membership() == limited,
		"at knob 2 the limits are written as RFTM version 2 and apply");
	core.write_version(1);
	Membership again = core.membership(); again.members.push_back({again.next_incarnation, 10, MemberRole::Learner}); ++again.next_incarnation;
	check(!solo.change(again) && rftm_version(solo.configured.back(), 2) && core.committed_membership() == again,
		"a knob below the committed configuration's version writes at that version, which every member holding it reads");
}

// R2 item 6 for the closed state and the checkpoint bundle: another version is refused as
// unsupported, by name, before anything else is read.
void stored_versions() {
	const auto c = fixture_config();
	auto renamed = [](std::string bytes, const char* magic) { bytes.replace(0, 8, magic, 8); return bytes; };
	ClosedIdentity id{c.cluster, c.configuration, 5, 6, c.local};
	ClosedState closed; closed.hard = HardState{3, 1, 2}; closed.last = {2, 3}; closed.membership = fixed_membership(c); closed.membership_index = 1; closed.leader = 1;
	const auto closed_bytes = encode_closed_state(closed, id);
	check(decode_closed_state(closed_bytes, id) == closed, "RFTCLOS1 decodes");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_closed_state(renamed(closed_bytes, "RFTCLOS2"), id); }, "unsupported RFTCLOS2: this build reads RFTCLOS1 through RFTCLOS1"), "RFTCLOS2 refused as unsupported");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_closed_state(renamed(closed_bytes, "RFTCLOS0").substr(0, 12), id); }, "unsupported RFTCLOS0"), "RFTCLOS0, shorter than any closed state, refused as unsupported");
	check(refuses<kronuz::journal::Corruption>([&] { (void)decode_closed_state(renamed(closed_bytes, "XFTCLOS1"), id); }, "closed state magic"), "another family is Corruption");
	RecoveredState state; state.configuration = c; state.hard = HardState{2, 2, 3}; state.base_index = 2; state.base_term = 1; state.applied_index = 2;
	state.entries = {{3, 2, EntryKind::Command, "x"}}; state.membership = fixed_membership(c);
	kronuz::journal::ArtifactDescriptor application{{'A', 'P'}, 5, kronuz::journal::crc32c("image")};
	const auto bundle = encode_checkpoint(state, 4, application);
	check(bundle.substr(0, 8) == "RFTBCKP3" && decode_checkpoint(bundle, c, 4, application).state.entries.size() == 1, "RFTBCKP3 decodes");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_checkpoint(renamed(bundle, "RFTBCKP4"), c, 4, application); }, "unsupported RFTBCKP4: this build reads RFTBCKP1 through RFTBCKP3"), "RFTBCKP4 refused as unsupported");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_checkpoint(renamed(bundle, "RFTBCKP9") + std::string(1 << 20, 'x'), c, 4, application); }, "unsupported RFTBCKP9"), "RFTBCKP9, past any bundle's bound, refused as unsupported before its size");
	check(refuses<kronuz::journal::Corruption>([&] { (void)decode_checkpoint(renamed(bundle, "XFTBCKP3"), c, 4, application); }, "unsupported or oversized checkpoint bundle"), "another family is Corruption");
	// RFTM's version is a 64-bit word after its family: each one that fits 32 bits is named.
	const auto membership = fixed_membership(c);
	const auto rftm = encode_membership(membership);
	auto versioned = [&](std::uint64_t version) { auto bytes = rftm; for (unsigned i = 0; i < 8; ++i) { bytes[4 + i] = static_cast<char>(version >> (i * 8)); } return bytes; };
	check(decode_membership(versioned(1)) == membership, "RFTM version 1 decodes");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_membership(versioned(3)); }, "unsupported RFTM3: this build reads RFTM1 through RFTM2"), "RFTM version 3 refused as unsupported");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_membership(versioned(0)); }, "unsupported RFTM0: this build reads RFTM1 through RFTM2"), "RFTM version 0 refused as unsupported");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_membership(versioned(12)); }, "unsupported RFTM12: this build reads RFTM01 through RFTM02"), "RFTM version 12 refused as unsupported, in two digits");
	check(refuses<kronuz::journal::Unsupported>([&] { (void)decode_membership(versioned(0xffffffffull)); }, "unsupported RFTM4294967295"), "the largest 32-bit RFTM version refused as unsupported");
	check(refuses<kronuz::journal::Corruption>([&] { (void)decode_membership(versioned(0x100000000ull)); }, "membership version"), "an RFTM version word past 32 bits is Corruption");
	check(refuses<kronuz::journal::Corruption>([&] { (void)decode_membership("XFTM" + rftm.substr(4)); }, "membership magic"), "another family is Corruption");
}

// A received Configuration entry at an unknown RFTM version is a refused frame: the follower
// persists nothing and throws nothing; the same entry at version 1 persists.
void received_membership_versions() {
	FixedConfiguration c; c.local = 2; c.voters = {1, 2}; c.cluster[0] = 'R'; c.configuration[0] = 'M';
	Membership learner = fixed_membership(c); learner.members.push_back({learner.next_incarnation, 9, MemberRole::Learner}); ++learner.next_incarnation;
	const auto known = encode_membership(learner, 1);
	auto unknown = known; unknown[4] = 3;
	// One follower receives each payload in turn; each outcome is "persisted", "refused" (the frame
	// dropped, the Core live) or "fenced: <reason>".
	auto received = [&](const std::vector<std::string>& payloads) {
		Core core(c, Solo::founding(c), Limits{}, Timing{20, 40, 100, 200, 60000});
		core.step(Tick{100, 100}); core.step(Start{});
		std::vector<std::string> outcomes;
		for (const auto& payload : payloads) {
			std::string outcome = "refused";
			try {
				for (const auto& a : core.step(Receive{1, AppendRequest{1, 50, 0, 0, 0, 0, {Entry{1, 1, EntryKind::Configuration, payload}}}})) {
					if (auto p = std::get_if<Persist>(&a); p && p->batch.log && p->batch.log->entries.size() == 1 && p->batch.log->entries[0].payload == payload) { outcome = "persisted"; }
					if (auto f = std::get_if<Fenced>(&a)) { outcome = "fenced: " + f->reason; }
				}
			} catch (const std::exception& error) { outcome = std::string("threw: ") + error.what(); }
			if (core.role() == Role::Fenced && outcome.rfind("fenced", 0) != 0) { outcome = "fenced"; }
			outcomes.push_back(outcome);
		}
		return outcomes;
	};
	check(received({known}) == std::vector<std::string>{"persisted"}, "a received Configuration entry at RFTM version 1 persists");
	const auto outcomes = received({unknown, known});
	check(outcomes.at(0) == "refused", ("a received Configuration entry at RFTM version 3 is a refused frame, got: " + outcomes.at(0)).c_str());
	check(outcomes.at(1) == "persisted", ("the follower that refused it persists the next frame, got: " + outcomes.at(1)).c_str());
	// The transport's codec refuses that frame whole, naming the version.
	const auto frame = [](const std::string& payload) { return transport::encode(AppendRequest{1, 50, 0, 0, 0, 0, {Entry{1, 1, EntryKind::Configuration, payload}}}); };
	check(std::get<AppendRequest>(transport::decode(frame(known))).entries.at(0).payload == known, "a frame carrying RFTM version 1 decodes");
	check(refuses<kronuz::journal::Corruption>([&] { (void)transport::decode(frame(unknown)); }, "control entry: unsupported RFTM3: this build reads RFTM1 through RFTM2"),
		"a frame carrying RFTM version 3 is refused as Corruption naming it");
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
	auto rftm3 = encode_membership(fixed_membership(c)); rftm3[4] = 3;
	const auto rftm3_batch = encode_storage_batch(StorageBatch{HardState{1, 1, 0}, LogMutation{1, {{1, 1, EntryKind::Configuration, rftm3}}}});
	auto renamed = [](std::string bytes, const char* magic) { bytes.replace(0, 8, magic, 8); return bytes; };
	struct Case { const char* name; std::vector<std::string> records; const char* expect; };
	const std::vector<Case> cases{
		{"known", {encode_initialization(c), known_batch}, nullptr},
		{"RFTBTCH3", {encode_initialization(c), known_batch, renamed(known_batch, "RFTBTCH3")}, "unsupported RFTBTCH3: this build reads RFTBTCH1 through RFTBTCH2"},
		{"RFTBTCH0", {encode_initialization(c), renamed(known_batch, "RFTBTCH0") + "longer"}, "unsupported RFTBTCH0: this build reads RFTBTCH1 through RFTBTCH2"},
		{"RFTINIT3", {renamed(encode_initialization(c), "RFTINIT3") + std::string(64, 'x')}, "unsupported RFTINIT3: this build reads RFTINIT1 through RFTINIT2"},
		{"RFTJOIN2", {renamed(encode_initialization(c), "RFTJOIN2")}, "unsupported RFTJOIN2: this build reads RFTJOIN1 through RFTJOIN1"},
		{"RFTM3", {encode_initialization(c), rftm3_batch}, "unsupported RFTM3: this build reads RFTM1 through RFTM2"},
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
		std::uint32_t knob = 0;
		std::string refused;
		try {
			Worker worker(io, c, admission, limits);
			worker.write_version(1);  // the host's knob, set before the Core opens
			worker.recover([](auto&) {});
			for (unsigned turn = 0; !worker.ready() && turn < 100; ++turn) { worker.run_one({turn, 100}); }
			recovered = worker.ready();
			knob = worker.write_version();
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
			check(knob == 1, "the Core the Worker opens takes the knob the host set before");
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
	try { core_write_version(); } catch (const std::exception& error) { check(false, error.what()); }
	try { stored_versions(); } catch (const std::exception& error) { check(false, error.what()); }
	try { received_membership_versions(); } catch (const std::exception& error) { check(false, error.what()); }
	std::printf("%d compatibility checks, %d failures\n", checks, failures);
	return failures ? 1 : 0;
}
