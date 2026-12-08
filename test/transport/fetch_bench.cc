// Fetch replies beside Bulk uploads, for before/after measurements (docs/mechanisms/host-transport.md,
// Bulk loops). It uses only what rpc_hosts.h offers on both sides of the bulk loops, so the same
// file builds at a commit before them (fetch_bench.cmake). Two hosts of 2 group loops; host 1
// fetches from host 2.
//   fetch_bench FIXTURE gap RUNS     host 2 sends a heartbeat every 10 ms and 256 MiB of 1 MiB data
//            frames on Bulk (4 groups, at most 16 MiB undelivered, under each group's 8 MiB
//            data_queue) while host 1 fetches 16 MiB: the heartbeats' gaps at host 1 (p50, p99,
//            max), the fetch's time and the uploads' rate, per run
//   fetch_bench FIXTURE rate MIB RUNS   host 1 fetches MIB MiB RUNS times, alone: MB/s per run
// It reports; it exits 1 only when a fetch did not arrive exact.
#include "rpc_hosts.h"

#include <algorithm>
#include <cmath>
#include <csignal>
#include <vector>

namespace {

constexpr std::uint32_t L = 2;

struct Pair {
	Host one{1, L}, two{2, L};
	std::string reply;
	Pair(std::size_t bytes) : reply(bytes, 'f') {
		HostTransportOptions client, server;
		client.rpc.fetch_bytes = std::max<std::size_t>(client.rpc.fetch_bytes, bytes);
		server.rpc.reader = bytes_reader([this](std::string_view) -> std::optional<std::string> { return reply; });
		one.open(addresses({&two}), client);
		two.open(addresses({&one}), server);
	}
	// Host 1's fetch; its time in ms, or a negative value when it failed or was not exact.
	double fetch() {
		std::atomic<bool> done{false};
		bool exact = false;
		const auto start = steady::now();
		steady::time_point end;
		one.at(2, [&] {
			one.transport->fetch(2, "f", [&](std::error_code e, std::optional<std::string> b) {
				exact = !e && b && *b == reply;
				end = steady::now();
				done = true;
			});
			return 0;
		});
		if (!until([&] { return done.load(); }, 60s) || !exact)
			return -1;
		return std::chrono::duration<double, std::milli>(end - start).count();
	}
};

double percentile(std::vector<double> v, double p) {
	if (v.empty())
		return 0;
	std::sort(v.begin(), v.end());
	return v[std::min(v.size() - 1, std::size_t(std::ceil(p * double(v.size())) - 1))];
}

bool gap(int runs) {
	bool ok = true;
	for (int run = 0; run != runs; ++run) {
		Pair p(16 << 20);
		const GroupId beat = groups_on(L, 0, 1)[0];
		const auto uploads = groups_on(L, 1, 4);
		for (auto *h : {&p.one, &p.two}) {
			h->stores({beat});
			h->stores(uploads);
		}
		std::mutex mutex;
		std::vector<steady::time_point> beats;
		std::atomic<std::uint64_t> uploaded{0};
		for (std::uint32_t k = 0; k != L; ++k)
			p.one.transport->on_deliver(k, [&](const Received &r) {
				if (r.route.group == beat) {
					std::lock_guard hold(mutex);
					beats.push_back(steady::now());
				} else {
					uploaded += r.payload.size();
				}
				return true;
			});
		p.one.start();
		p.two.start();
		const auto hb = p.two.transport->loop_of_group(beat), up = p.two.transport->loop_of_group(uploads[0]);
		auto heartbeat = [&] { p.two.post(hb, [&] { p.two.transport->send(hb, LinkLane::Control, FrameKind::control, {beat, 2, 1}, 1, "beat"); }); };
		auto heard = [&] {
			std::lock_guard hold(mutex);
			return !beats.empty();
		};
		if (!until([&] { heartbeat(); return heard(); }, 10s))
			return false;
		// Uploads keep at most 16 MiB sent and not delivered, so no group's queue drops a frame;
		// heartbeats every 10 ms throughout.
		constexpr std::uint64_t total = std::uint64_t(256) << 20, frame = 1 << 20;
		std::atomic<bool> stop{false};
		std::thread beater([&] {
			for (auto at = steady::now(); !stop; at += 10ms) {
				heartbeat();
				std::this_thread::sleep_until(at + 10ms);
			}
		});
		{
			std::lock_guard hold(mutex);
			beats.clear();
		}
		const auto start = steady::now();
		std::uint64_t sent = 0;
		double fetched = 0;
		std::thread fetcher;
		for (; sent != total;) {
			if (sent - uploaded.load() >= (16 << 20)) {
				std::this_thread::sleep_for(1ms);
				continue;
			}
			const auto i = (sent / frame) % uploads.size();
			p.two.post(up, [&, i] { p.two.transport->send(up, LinkLane::Bulk, FrameKind::data, {uploads[i], 2, 1}, 1, std::string(frame, 'u')); });
			sent += frame;
			if (sent == (16 << 20))
				fetcher = std::thread([&] { fetched = p.fetch(); });
		}
		until([&] { return uploaded.load() == total; }, 60s);  // the uploads end, or the report shows what arrived
		const auto upload_ms = ms_since(start);
		fetcher.join();
		stop = true;
		beater.join();
		std::vector<double> gaps;
		{
			std::lock_guard hold(mutex);
			for (std::size_t i = 1; i < beats.size(); ++i)
				gaps.push_back(std::chrono::duration<double, std::milli>(beats[i] - beats[i - 1]).count());
		}
		ok &= fetched > 0;
		std::printf("gap run %d: heartbeats %zu, gap p50 %.1f ms, p99 %.1f ms, max %.1f ms; 16 MiB fetch %.0f ms (%.0f MB/s); "
					"%llu of 256 MiB uploaded in %llu ms (%.0f MB/s), %llu frames dropped%s\n",
					run, gaps.size() + 1, percentile(gaps, 0.5), percentile(gaps, 0.99), percentile(gaps, 1.0), fetched,
					fetched > 0 ? (16 << 20) / fetched / 1000 : 0.0, (unsigned long long)(uploaded.load() >> 20),
					(unsigned long long)upload_ms, double(uploaded.load()) / double(std::max<std::uint64_t>(upload_ms, 1)) / 1000,
					(unsigned long long)p.two.total(&HostTransportStats::dropped), fetched > 0 ? "" : "; the fetch FAILED");
		std::fflush(stdout);
	}
	return ok;
}

bool rate(std::size_t mib, int runs) {
	Pair p(mib << 20);
	p.one.start();
	p.two.start();
	bool ok = p.fetch() > 0;  // the link up and the reply's pages touched once
	std::vector<double> rates;
	for (int run = 0; run != runs; ++run) {
		const auto ms = p.fetch();
		ok &= ms > 0;
		rates.push_back(ms > 0 ? double(mib << 20) / ms / 1000 : 0);
		std::printf("rate run %d: %zu MiB in %.1f ms, %.0f MB/s\n", run, mib, ms, rates.back());
	}
	std::printf("rate %zu MiB: median %.0f MB/s, min %.0f, max %.0f over %d runs%s\n", mib, percentile(rates, 0.5),
				percentile(rates, 0.0001), percentile(rates, 1.0), runs, ok ? "" : " FAILED");
	return ok;
}

}  // namespace

int main(int argc, char **argv) {
	if (argc < 4) {
		std::fprintf(stderr, "usage: %s FIXTURE gap RUNS | FIXTURE rate MIB RUNS\n", argv[0]);
		return 2;
	}
#ifndef SO_NOSIGPIPE
	std::signal(SIGPIPE, SIG_IGN);
#endif
	fixture = argv[1];
	const std::string which = argv[2];
	if (which == "gap")
		return gap(std::atoi(argv[3])) ? 0 : 1;
	if (which == "rate" && argc == 5)
		return rate(std::size_t(std::atoi(argv[3])), std::atoi(argv[4])) ? 0 : 1;
	return 2;
}
