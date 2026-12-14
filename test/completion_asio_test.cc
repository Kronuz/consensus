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

#include "consensus/worker.h"
#include "journal/mutation.h"
#include "completion/asio_completion.h"
#include "journal/journal.h"
#include "completion/native_completion.h"
#include <asio/ip/udp.hpp>
#include <filesystem>
#include <iostream>

using namespace kronuz::journal;
using Clock = std::chrono::steady_clock;
namespace {
// Linux and FreeBSD submit natively; macOS runs every primitive on the queue's worker thread.
#if defined(__linux__) || defined(__FreeBSD__)
constexpr bool native_platform = true;
#else
constexpr bool native_platform = false;
#endif
// The platform's own path: native submissions where native exists, else the worker's.
std::uint64_t submitted_here(const CompletionStats &stats) {
	return native_platform ? stats.native_submitted : stats.fallback_submitted;
}
std::uint64_t completed_here(const CompletionStats &stats) {
	return native_platform ? stats.native_completed : stats.fallback_completed;
}
} // namespace
namespace {
constexpr kronuz::journal::PosixIOOptions full_flush{kronuz::journal::FlushMode::full};
task::task<void> wait(asio::steady_timer &timer) {
	auto error = co_await task::await_asio<void(asio::error_code)>(
		[&](auto handler) { timer.async_wait(std::move(handler)); });
	if (error) {
		throw std::system_error(error);
	}
}
task::task<void> send_to(asio::ip::udp::socket &socket, const char *data, asio::ip::udp::endpoint endpoint) {
	auto [error, sent] = co_await task::await_asio<void(asio::error_code, std::size_t)>(
		[&](auto handler) { socket.async_send_to(asio::buffer(data, 1), endpoint, std::move(handler)); });
	if (error || sent != 1) {
		throw std::runtime_error("reactor socket send failed");
	}
}
task::task<void> receive(asio::ip::udp::socket &socket, char *data) {
	auto [error, received] = co_await task::await_asio<void(asio::error_code, std::size_t)>(
		[&](auto handler) { socket.async_receive(asio::buffer(data, 1), std::move(handler)); });
	if (error || received != 1) {
		throw std::runtime_error("reactor socket receive failed");
	}
}
// Hold the first reaped primitive for 100 ms to prove executor progress and
// delayed frontier settlement independently of local drive flush latency.
class DelayedQueue {
  public:
	int notification_descriptor() const noexcept { return queue_.notification_descriptor(); }
	bool submit(const std::shared_ptr<IOOperation> &operation) { return !held_ && queue_.submit(operation); }
	std::optional<OwnedCompletion> poll() {
		if (held_) {
			if (Clock::now() < release_) {
				return std::nullopt;
			}
			auto result = std::move(held_);
			held_.reset();
			return result;
		}
		auto result = queue_.poll();
		if (result && delay_) {
			delay_ = false;
			held_ = std::move(result);
			release_ = Clock::now() + std::chrono::milliseconds(100);
			return std::nullopt;
		}
		return result;
	}
	void delay_next() { delay_ = true; }
	CompletionStats stats() const { return queue_.stats(); }

  private:
	NativeCompletionQueue queue_;
	bool delay_ = true;
	std::optional<OwnedCompletion> held_;
	Clock::time_point release_;
};
task::task<void> exercise(Journal &journal,
						  const std::shared_ptr<AsioCompletionDriver<DelayedQueue>> &driver, bool &done,
						  std::size_t &ticks, task::cancel_token cancellation) {
	auto operation = journal.begin_append("native coroutine append");
	// run() takes no cancel token: the request below cannot reach the drive, which completes;
	// this only checks the request arrived while it ran (completion's review CR1).
	co_await driver->run(operation);
	if (!cancellation.requested()) {
		throw std::runtime_error("the cancel request did not arrive during the drive");
	}
	if (ticks < 20 || journal.frontier().sequence != 0) {
		throw std::runtime_error("owner executor stalled or acknowledged early");
	}
	if (journal.finish_append(operation).sequence != 1) {
		throw std::runtime_error("completed frontier mismatch");
	}
	done = true;
}
task::task<void> observe(task::asio_scheduler &scheduler, Journal &journal, bool &done, std::size_t &ticks) {
	auto executor = scheduler.executor();
	asio::steady_timer timer(executor);
	asio::ip::udp::socket socket(executor, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
	const char ping = 'p';
	char reply = 0;
	auto endpoint = socket.local_endpoint();
	while (!done) {
		co_await send_to(socket, &ping, endpoint);
		co_await receive(socket, &reply);
		if (reply != ping) {
			throw std::runtime_error("reactor socket progress failed");
		}
		timer.expires_after(std::chrono::milliseconds(1));
		co_await wait(timer);
		++ticks;
		if (ticks == 20 && journal.frontier().sequence != 0) {
			throw std::runtime_error("delayed completion published early");
		}
	}
}
task::task<void> worker_exercise(task::asio_scheduler &scheduler, kronuz::consensus::Worker &worker,
								 const std::shared_ptr<AsioCompletionDriver<DelayedQueue>> &driver,
								 const std::shared_ptr<DelayedQueue> &queue) {
	using namespace kronuz::consensus;
	auto executor = scheduler.executor();
	asio::steady_timer timer(executor);
	asio::ip::udp::socket socket(executor, asio::ip::udp::endpoint(asio::ip::address_v4::loopback(), 0));
	std::optional<CheckpointId> capture;
	bool started = false, delayed = false, final_accepted = false, noop_requested = false;
	unsigned pending_ticks = 0, published = 0;
	std::exception_ptr io_error, failure;
	bool active = false;
	try {
		for (unsigned turn = 0; turn < 3000 && !published; ++turn) {
			worker.run_one({100, 100});
			if (auto job = worker.take_io_operation()) {
				if (active) {
					throw std::logic_error("Worker dispatched overlapping native jobs");
				}
				if (capture && !delayed && std::dynamic_pointer_cast<StoreArtifactOperation>(job)) {
					queue->delay_next();
					delayed = true;
				}
				active = true;
				task::spawn(task::scheduler_ref::of(scheduler), driver->run(job),
							[&, job](std::exception_ptr error) {
								if (error) {
									io_error = error;
									worker.storage_operation_failed(job, "native Worker driver failed");
								}
								active = false;
							});
			}
			for (const auto &action : worker.take_actions()) {
				if (auto batch = std::get_if<Committed>(&action)) {
					worker.applied({batch->entries.back().index});
				}
				published += std::holds_alternative<CheckpointPublished>(action);
			}
			if (io_error) {
				std::rethrow_exception(io_error);
			}
			if (worker.fenced()) {
				throw std::runtime_error("native completion Worker fenced");
			}
			if (worker.ready() && !started) {
				worker.try_submit(Start{});
				started = true;
			}
			// A lone voter elects itself lazily (docs/mechanisms/lazy-noop.md): the checkpoint
			// covers its term's no-op, which the fixture requests.
			if (started && !noop_requested && worker.role() == Role::Leader) {
				noop_requested = worker.try_submit(AppendNoOp{91}) == SubmitResult::Accepted;
			}
			if (!capture && worker.applied_index() == 1) {
				capture = worker.reserve_checkpoint(65553);
				if (capture) {
					worker.attach_capture(*capture, {90, 1, worker.term()});
					worker.offer_application_chunk(*capture, std::string(65536, 'a'));
				}
			}
			if (capture && !final_accepted && worker.checkpoint_active(*capture)) {
				final_accepted = worker.offer_application_chunk(*capture, std::string(17, 'b'), true) ==
								 SubmitResult::Accepted;
			}
			if (delayed && active && pending_ticks < 20) {
				const char sent = 'w';
				char received = 0;
				co_await send_to(socket, &sent, socket.local_endpoint());
				co_await receive(socket, &received);
				if (received != sent || worker.base_index() != 0) {
					throw std::runtime_error("held Worker IO stalled sockets or published early");
				}
				++pending_ticks;
			}
			timer.expires_after(std::chrono::milliseconds(1));
			co_await wait(timer);
		}
	} catch (...) {
		failure = std::current_exception();
	}
	while (active) {
		timer.expires_after(std::chrono::milliseconds(1));
		co_await wait(timer);
	}
	if (failure) {
		std::rethrow_exception(failure);
	}
	if (io_error) {
		std::rethrow_exception(io_error);
	}
	if (pending_ticks < 20 || published != 1 || worker.base_index() != 1 ||
		!submitted_here(queue->stats())) {
		std::cerr << "Worker native state: ready=" << worker.ready() << " role=" << int(worker.role())
				  << " applied=" << worker.applied_index() << " base=" << worker.base_index()
				  << " capture=" << bool(capture) << " delayed=" << delayed << " ticks=" << pending_ticks
				  << " published=" << published << " submitted=" << submitted_here(queue->stats()) << "\n";
		throw std::runtime_error("native Worker checkpoint did not reach exact durable publication");
	}
}
void native_worker(const std::filesystem::path &directory) {
	std::filesystem::create_directory(directory);
	::chmod(directory.c_str(), 0700);
	auto io = std::make_shared<PosixIO>(directory, full_flush);
	kronuz::consensus::FixedConfiguration fixed;
	fixed.local = 1;
	fixed.voters = {1};
	fixed.cluster[0] = 'W';
	fixed.configuration[0] = 'V';
	kronuz::consensus::Limits limits;
	limits.command_bytes = 1024;
	limits.rpc_bytes = 2048;
	limits.log_bytes = 4096;
	limits.log_entries = 32;
	limits.control_entries = 4;
	limits.rpc_entries = 4;
	kronuz::consensus::Worker worker(io, fixed, {{1024 * 1024, 1024}, {65536, 3}, {512 * 1024, 4}, 8, 3},
									  limits, kronuz::consensus::Timing{20, 40, 100, 200, 60000}, {16, 128, false, true});  // compact test timing
	Identity identity{};
	identity[0] = 'W';
	worker.create(identity);
	asio::io_context context;
	task::asio_scheduler scheduler(context.get_executor());
	auto queue = std::make_shared<DelayedQueue>();
	auto driver = std::make_shared<AsioCompletionDriver<DelayedQueue>>(scheduler, queue, true);
	std::exception_ptr error;
	task::spawn(task::scheduler_ref::of(scheduler), worker_exercise(scheduler, worker, driver, queue),
				[&](std::exception_ptr e) { error = e; });
	context.run();
	if (error) {
		std::rethrow_exception(error);
	}
}
} // namespace
int main() {
	auto directory =
		std::filesystem::current_path() / ".scratch" / ("completion-asio-test-" + std::to_string(::getpid()));
	int failed = 0;
	try {
#ifdef __linux__
		LinuxCompletionQueue qualification(LinuxCompletionPolicy::RequireNative);
#endif
		std::filesystem::create_directories(directory.parent_path());
		if (!std::filesystem::create_directory(directory)) {
			throw std::runtime_error("completion test directory already exists");
		}
		::chmod(directory.c_str(), 0700);
		native_worker(directory / "worker");
		auto io = std::make_shared<PosixIO>(directory, full_flush);
		Journal journal(io, 1024);
		Identity id{};
		id[0] = 'c';
		journal.create(id);
		asio::io_context context;
		task::asio_scheduler scheduler(context.get_executor());
		auto queue = std::make_shared<DelayedQueue>();
		auto driver = std::make_shared<AsioCompletionDriver<DelayedQueue>>(scheduler, queue, true);
		bool done = false;
		std::size_t ticks = 0;
		std::exception_ptr error;
		// A request 10 ms into the 100 ms held drive must not end it.
		task::cancel_source cancellation;
		asio::steady_timer cancel(context, std::chrono::milliseconds(10));
		cancel.async_wait([&](asio::error_code) { cancellation.request(); });
		task::spawn(task::scheduler_ref::of(scheduler),
					exercise(journal, driver, done, ticks, cancellation.token()),
					[&](std::exception_ptr failure) {
						error = failure;
						if (failure) {
							done = true;
						}
					});
		task::spawn(task::scheduler_ref::of(scheduler), observe(scheduler, journal, done, ticks),
					[&](std::exception_ptr failure) {
						if (failure) {
							error = failure;
							done = true;
						}
					});
		context.run();
		if (error) {
			std::rethrow_exception(error);
		}
		if (!done || completed_here(queue->stats()) < 3) {
			throw std::runtime_error("native backend did not complete");
		}
		auto timings = driver->stats();
		std::uint64_t reaped = 0;
		for (const auto &primitive : timings.submitted_to_reaped) {
			reaped += primitive.count;
		}
		// Additive kinds (the manifest's OrderFiles) are timed in their own histograms.
		for (const auto &primitive : timings.extension_submitted_to_reaped) {
			reaped += primitive.count;
		}
		if (timings.original_drive.count != 1 || timings.original_drive.maximum_ns < 100000000 ||
			reaped != queue->stats().native_completed + queue->stats().fallback_completed) {
			throw std::runtime_error("original completion timing omitted ownership or held observation");
		}
		std::cout << "owner_timer_ticks=" << ticks << " native=" << queue->stats().native_completed << '\n';
	} catch (const std::exception &error) {
		std::cerr << error.what() << '\n';
		failed = 1;
	}
	std::filesystem::remove_all(directory);
	return failed;
}
