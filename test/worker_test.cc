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

#include "worker_test_support.h"

using namespace worker_test_detail;

int main(int argc, char** argv) {
	try {
		if (argc == 2 && std::string_view(argv[1]) == "--lease-cover") { lease_cover(); std::cout << checks << " lease-cover checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-slot") { lease_slot(); std::cout << checks << " lease-slot checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-install") { lease_install(); std::cout << checks << " lease-install checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--lease-held") { follower_batch_lease_guard(false); follower_batch_lease_guard(true); held_chain_capture(); std::cout << checks << " lease-held checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--committed-membership") { committed_membership_install(); std::cout << checks << " committed membership checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--continuation-pack") { continuation_pack_size(); std::cout << checks << " continuation pack checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--turn-room") { batch_turn_room(); std::cout << checks << " turn room checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--retained-regressions") { founding_and_join_records(); retained_checkpoint_funding(); std::cout << checks << " retained Worker checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--terminal-regressions") { terminal_original_settlement(); terminal_checkpoint_originals(); terminal_output_and_dispatch_failure(); terminal_snapshot_readback(); terminal_published_activation(); terminal_reclamation_original(); std::cout << checks << " terminal checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		terminal_original_settlement(); terminal_checkpoint_originals(); terminal_output_and_dispatch_failure(); terminal_snapshot_readback(); terminal_published_activation(); terminal_reclamation_original(); founding_and_join_records(); retained_checkpoint_funding(); snapshot_senders(); worker_rejoin_by_install();
		if (argc == 2 && std::string_view(argv[1]) == "--retained-admission-benchmark") { admission_benchmark = true; real_worker(); return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--install-position") { install_position(false); install_position(true); std::cout << checks << " install-position checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--verify-progress") { source_verification_progress(false); source_verification_progress(true); std::cout << checks << " verify-progress checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--source-regressions") { owned_snapshot_sources(); std::cout << checks << " source checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--completion-regressions") { completion_appends(); completion_storage(); completion_channel_cancellation(); completion_snapshot_readback(); retired_completion_worker(); for (unsigned mode : {0u, 1u, 3u}) { binary_transfer_integration(65553, mode, false, true); } std::cout << checks << " completion checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--review-regressions") { channel_dispatch_and_unstarted_result(); binary_transfer_integration(65553); binary_transfer_integration(65553, 5); owned_snapshot_sources(); std::cout << checks << " review checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		if (argc == 2 && std::string_view(argv[1]) == "--transfer-benchmark") { std::ofstream(std::filesystem::current_path() / ".scratch" / "snapshot-transfer-benchmark.csv") << "image_bytes,wall_s,cpu_s,wire_bytes,retained_frame_bytes,payload_buffer_capacity,process_maxrss_native,sender_payload_reads,receiver_payload_reads\n"; binary_transfer_integration(1048576, 0, true); binary_transfer_integration(67108864, 0, true); std::cout << checks << " benchmark checks, " << failures << " failures\n"; return failures ? 1 : 0; }
		batch_turn_room(); follower_batching(); follower_batch_lease_guard(false); follower_batch_lease_guard(true); held_chain_capture(); lease_cover(); lease_slot(); lease_install();
		completion_appends(); completion_storage(); completion_channel_cancellation(); completion_snapshot_readback(); retired_completion_worker(); for (unsigned mode : {0u, 1u, 3u}) { binary_transfer_integration(65553, mode, false, true); } checkpoint_format_recovery(); legacy_source_export_rejection(); binary_channel_validation(); hostile_transfer_frames(); receiving_protocol(); worker_api_guards(); continuation_pack_size(); channel_dispatch_and_unstarted_result(); binary_transfer_codec(); for (std::size_t length : {std::size_t{0}, std::size_t{9}, std::size_t{65553}, std::size_t{1048576}}) { binary_transfer_integration(length); }
		for (unsigned mode : {1u, 2u, 3u, 5u}) { binary_transfer_integration(65553, mode); }
		windowed_snapshot_transfer();
		owned_snapshot_sources(); snapshot_reception_and_validation(); snapshot_policy_and_rejection(); snapshot_cancellation_phases(); snapshot_read_faults(); snapshot_restart_cleanup(); snapshot_protocol_progress(); snapshot_installation(); snapshot_rejection_branches(); snapshot_old_application(); snapshot_install_reopening(); committed_membership_install(); snapshot_install_admission(); snapshot_publication_faults(); maintenance_preserves_protocol_timers(); real_worker(); partial_control_pack(); failures_and_multi_action_output(); interrupted_initialization(); checkpoint_crash_and_progress(); preparation_preserves_protocol_timers(); checkpoint_cancellation_and_completion(); checkpoint_faults(); worker_repair(); } catch (const std::exception& error) { check(false, error.what()); }
	std::cout << checks << " worker checks, " << failures << " failures\n"; return failures ? 1 : 0;
}
