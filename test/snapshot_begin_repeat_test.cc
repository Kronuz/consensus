/*
 * Copyright (c) 2027 Germán Méndez Bravo (Kronuz)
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

// A repeated Begin at the receiver (docs/mechanisms/snapshot-channel.md, Begin resend). The sender
// resends its Begin until Accepted, so a repeat can follow a lost Accepted, a Cancel or the
// transfer's Result: each gets the answer the first Begin's state gives, on one reservation.
#include "worker_test_support.h"

using namespace worker_test_detail;

int main() {
	{
		SnapshotFixture fixture("begin-repeat"); auto& worker = fixture.worker; SnapshotChannel channel(worker);
		Identity local{}, remote{}; local[0] = 'l'; remote[0] = 'r'; const TrustedSession session{2, local, remote}; channel.register_session(session);
		const auto fixed = worker.configuration(); const TransferEnvelope envelope{fixed.cluster, fixed.configuration, remote, local, 2, 1, {1, 17, {1, 1}}};
		const auto begin = encode_transfer(TransferKind::Begin, envelope, encode_snapshot(fixture.context("data").descriptor, *worker.snapshot_policy()));
		const auto cancel = encode_transfer(TransferKind::Cancel, envelope, {});
		auto send = [&](const std::string& bytes) { return channel.receive(session, std::span<const char>(bytes.data(), bytes.size())).result; };
		// The channel's next output, written whole: its kind, or none.
		auto answer = [&]() -> std::optional<TransferKind> {
			auto output = channel.outbound(); if (!output) { return std::nullopt; }
			auto kind = decode_transfer(std::string_view(output->bytes.data(), output->bytes.size())).kind; channel.consume_output(output->token, output->bytes.size()); return kind;
		};

		check(send(begin) == TransferReceive::Accepted && answer() == TransferKind::Accepted && channel.incoming_snapshot(), "the Begin reserves and is answered Accepted");
		const auto id = channel.incoming_snapshot(); const auto reserved = worker.accounting()->outstanding;
		check(send(begin) == TransferReceive::Accepted && answer() == TransferKind::Accepted && channel.incoming_snapshot() == id && worker.accounting()->outstanding == reserved,
			"a repeat, its first Accepted lost, is answered Accepted again on the one reservation");

		check(send(cancel) == TransferReceive::Accepted && !answer(), "the Cancel is taken, unanswered");
		check(send(begin) == TransferReceive::Accepted && !answer() && channel.incoming_snapshot() == id, "a repeat behind the Cancel is taken unanswered while its transfer cancels");
		std::optional<TransferKind> result;
		for (unsigned turn = 0; turn < 100 && !result; ++turn) { fixture.pump(); channel.run_one({0, 100}); result = answer(); }
		check(result == TransferKind::Result && !channel.incoming_snapshot(), "the canceled transfer answers its Result");

		const auto settled = worker.accounting()->outstanding;
		check(send(begin) == TransferReceive::Accepted && answer() == TransferKind::Result && !channel.incoming_snapshot() && worker.accounting()->outstanding == settled,
			"a repeat after the Result is answered with the Result again and reserves nothing");
		check(!worker.fenced(), "the receiver never fences");
		channel.session_closed(session);
		for (unsigned turn = 0; turn < 100 && !(channel.drained() && !worker.pending_snapshot_result()); ++turn) { fixture.pump(); channel.run_one({0, 100}); }
		check(channel.drained(), "the channel drains");
	}
	std::cout << checks << " Begin repeat checks, " << failures << " failures\n";
	return failures ? 1 : 0;
}
