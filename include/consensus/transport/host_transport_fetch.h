// HostTransport's fetch (method 1, D8): a fetch across its calls and its end, and the server's reply
#pragma once

#include "host_transport.h"

namespace kronuz::consensus::transport {

inline void HostTransport::fetch(kronuz::consensus::NodeId node, std::string name, FetchDone done) {
	if (!done || name.empty() || name.size() > rpc::chunk_bytes)
		throw std::invalid_argument("host transport: fetch");
	const auto k = bulk_loop_of_node(node);
	auto state = std::make_shared<Fetch>();
	state->node = node;
	state->name = std::move(name);
	state->deadline = rpc::Clock::now() + options_.rpc.fetch_deadline;
	state->done = std::move(done);
	auto &peer = loops_[k].rpc[node];
	if (peer.fetching >= options_.rpc.fetches)
		return fetched(k, *state, std::make_error_code(std::errc::resource_unavailable_try_again), std::nullopt);
	++peer.fetching;
	ask(k, state);
}

inline void HostTransport::ask(std::uint32_t k, const std::shared_ptr<Fetch> &state) {
	rpc::Events events;
	events.body = [this, state](std::string_view bytes, bool) {
		if (state->over)
			return;
		if (state->bytes.size() + bytes.size() > options_.rpc.fetch_bytes) {
			state->over = true;
			return stop(state->call, rpc::Code::message_size);
		}
		state->bytes.append(bytes);
		consume(state->call, bytes.size());
	};
	events.done = [this, k, state](const rpc::Status &status) {
		if (!ended_under(status))
			return end(k, *state, status);
		if (state->asked_again || rpc::Clock::now() >= state->deadline)
			return end(k, *state, {rpc::Outcome::connection_aborted});
		state->asked_again = true;  // a read is safe to ask again: the next connection serves it
		state->bytes.clear();
		on(k, [this, k, state] {
			auto &here = loops_[k];
			if (here.stopping || here.draining || !here.links->routed(state->node))
				return end(k, *state, {rpc::Outcome::connection_aborted});
			++here.lane_stats.fetches_asked_again;
			ask(k, state);
		});
	};
	const auto size = state->name.size();
	state->call = place(state->node, fetch_method, {.deadline = state->deadline, .total = size}, state->name,
						std::move(events), state->asked_again);
}

inline void HostTransport::end(std::uint32_t k, Fetch &state, const rpc::Status &status) {
	using std::errc;
	auto &here = loops_[k];
	if (auto it = here.rpc.find(state.node); it != here.rpc.end() && it->second.fetching)
		--it->second.fetching;
	switch (status.outcome) {
	case rpc::Outcome::ok:
		return fetched(k, state, {}, std::move(state.bytes));
	case rpc::Outcome::error:
		if (status.code == std::uint32_t(fetch_missing))
			return fetched(k, state, {}, std::nullopt);
		if (status.code == std::uint32_t(rpc::Code::overloaded))
			return fetched(k, state, std::make_error_code(errc::resource_unavailable_try_again), std::nullopt);
		return fetched(k, state, std::make_error_code(errc::io_error), std::nullopt);
	case rpc::Outcome::cancel:  // this end's stop: past fetch_bytes, or the deadline after the Call left
		if (status.code == std::uint32_t(rpc::Code::deadline_exceeded))
			return fetched(k, state, std::make_error_code(errc::timed_out), std::nullopt);
		return fetched(k, state, std::make_error_code(state.over ? errc::message_size : errc::io_error), std::nullopt);
	case rpc::Outcome::timed_out:
		return fetched(k, state, std::make_error_code(errc::timed_out), std::nullopt);
	case rpc::Outcome::not_processed:
		return fetched(k, state, std::make_error_code(errc::resource_unavailable_try_again), std::nullopt);
	case rpc::Outcome::connection_aborted:
		return fetched(k, state, std::make_error_code(errc::connection_aborted), std::nullopt);
	default:
		return fetched(k, state, std::make_error_code(errc::not_connected), std::nullopt);
	}
}

inline void HostTransport::fetched(std::uint32_t k, Fetch &state, std::error_code e, std::optional<std::string> bytes) {
	on(k, [done = std::move(state.done), e, bytes = std::move(bytes)]() mutable { done(e, std::move(bytes)); });
}

inline std::optional<rpc::Events> HostTransport::serve_fetch(RpcCall c, const rpc::Incoming &in) {
	if (in.total > rpc::chunk_bytes)
		return std::nullopt;
	struct State {
		std::string name, bytes;
		rpc::Charge held;
		std::size_t sent = 0;
		bool replying = false;
	};
	auto state = std::make_shared<State>();
	auto pump = [this, c, state] {
		while (state->replying && state->sent < state->bytes.size()) {
			const auto n = std::min(sendable(c), state->bytes.size() - state->sent);
			if (!n)
				return;
			write(c, state->bytes.substr(state->sent, n), state->sent + n == state->bytes.size());
			state->sent += n;
		}
	};
	rpc::Events events;
	events.credit = pump;
	events.body = [this, c, state, pump](std::string_view bytes, bool end) {
		state->name.append(bytes);
		consume(c, bytes.size());
		if (!end)
			return;
		std::optional<FetchFile> file;
		try {
			file = options_.rpc.reader(state->name);
		} catch (...) {
			return stop(c, rpc::Code::handler_failed);
		}
		if (!file)
			return stop(c, fetch_missing);
		if (file->size > options_.rpc.fetch_bytes)
			return stop(c, rpc::Code::message_size);
		if (file->size) {
			const auto n = std::size_t(file->size);
			if (!serving_.try_acquire(n, n))
				return stop(c, rpc::Code::overloaded);
			state->held = rpc::Charge(serving_, n);
			try {
				state->bytes = file->read();
			} catch (...) {
				return stop(c, rpc::Code::handler_failed);
			}
			if (state->bytes.size() != file->size)
				return stop(c, rpc::Code::handler_failed);
		}
		total(c, file->size);
		if (!file->size)
			return write(c, {}, true);
		state->replying = true;
		pump();
	};
	events.done = [state](const rpc::Status &) {
		std::string().swap(state->bytes);
		state->held = {};
	};
	return events;
}

}  // namespace kronuz::consensus::transport
