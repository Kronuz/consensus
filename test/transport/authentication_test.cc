#include "consensus/transport/tls.h"
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <string>
#include <string_view>
#include <openssl/pem.h>

using namespace kronuz::consensus::transport;
using Ssl = std::unique_ptr<SSL, decltype(&SSL_free)>;

using Certificate = std::unique_ptr<X509, decltype(&X509_free)>;

Certificate certificate(const std::filesystem::path &path) {
	std::unique_ptr<BIO, decltype(&BIO_free)> input(BIO_new_file(path.c_str(), "r"), BIO_free);
	assert(input);
	Certificate leaf(PEM_read_bio_X509(input.get(), nullptr, nullptr, nullptr), X509_free);
	assert(leaf);
	return leaf;
}
std::string der(X509 *leaf) {
	unsigned char *bytes = nullptr;
	const int n = i2d_X509(leaf, &bytes);
	assert(n > 0);
	std::string result(reinterpret_cast<char *>(bytes), std::size_t(n));
	OPENSSL_free(bytes);
	return result;
}
// The SHA-256 of the certificate's DER SubjectPublicKeyInfo, read apart from key_pin's path.
Fingerprint spki_digest(X509 *leaf) {
	unsigned char *bytes = nullptr;
	const int n = i2d_X509_PUBKEY(X509_get_X509_PUBKEY(leaf), &bytes);
	assert(n > 0);
	Fingerprint result{};
	unsigned size = 0;
	assert(EVP_Digest(bytes, std::size_t(n), result.data(), &size, EVP_sha256(), nullptr) == 1 && size == result.size());
	OPENSSL_free(bytes);
	return result;
}
Fingerprint certificate_pin(const std::filesystem::path &path) { return key_pin(certificate(path).get()); }

// Real TLS records over an OpenSSL BIO pair. This verifies cryptographic
// admission without requiring an operating-system networking permission.
bool handshake(SSL *server, SSL *client) {
	BIO *first = nullptr, *second = nullptr;
	assert(BIO_new_bio_pair(&first, 0, &second, 0) == 1);
	SSL_set_bio(server, first, first);
	SSL_set_bio(client, second, second);
	SSL_set_accept_state(server);
	SSL_set_connect_state(client);
	for (unsigned turn = 0; turn != 100; ++turn) {
		for (auto *ssl : {client, server}) {
			if (SSL_is_init_finished(ssl))
				continue;
			auto result = SSL_do_handshake(ssl);
			if (result != 1) {
				auto error = SSL_get_error(ssl, result);
				if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
					char reason[256];
					ERR_error_string_n(ERR_peek_last_error(), reason, sizeof reason);
					std::fprintf(stderr, "handshake stopped (%s side): %s\n", ssl == server ? "server" : "client", reason);
					ERR_clear_error();
					return false;
				}
			}
		}
		if (SSL_is_init_finished(server) && SSL_is_init_finished(client))
			return true;
	}
	assert(false && "TLS handshake failed to make progress");
	return false;
}

int failures = 0;
void check(bool ok, const char *what) {
	if (!ok) {
		++failures;
		std::fprintf(stderr, "FAIL: %s\n", what);
	}
}
template <class F> bool refused(F &&f) {
	try {
		f();
		return false;
	} catch (const std::invalid_argument &) {
		return true;
	}
}

// Voters pin keys: one-renewed (another certificate for one's key) is voter 1, at the peer that
// authenticates it and in its own context; one-rekeyed (the CA signed another key as one) is not.
template <class Options>
int key_pins(const std::filesystem::path &directory, Options options,
			 const std::map<kronuz::consensus::NodeId, Fingerprint> &pins) {
	auto one = certificate(directory / "one.pem"), renewed = certificate(directory / "one-renewed.pem"),
		 rekeyed = certificate(directory / "one-rekeyed.pem");
	check(key_pin(one.get()) == spki_digest(one.get()), "key_pin is the SHA-256 of the DER SubjectPublicKeyInfo");
	check(der(renewed.get()) != der(one.get()) && spki_digest(renewed.get()) == spki_digest(one.get()),
		  "fixture: one-renewed is another certificate for one's key");
	check(spki_digest(rekeyed.get()) != spki_digest(one.get()) &&
			  X509_NAME_cmp(X509_get_subject_name(rekeyed.get()), X509_get_subject_name(one.get())) == 0,
		  "fixture: one-rekeyed is another key under one's name");
	kronuz::consensus::FixedConfiguration configuration;
	configuration.local = 1;
	configuration.voters = {1, 2};
	for (const char *name : {"one-renewed", "one-rekeyed"}) {
		const bool same_key = name == std::string_view("one-renewed");
		asio::ssl::context server_context(asio::ssl::context::tls), client_context(asio::ssl::context::tls);
		// one-renewed is a certificate for one's key: it serves with one.key.
		reactor::tls::configure(server_context, options(name, "ca", same_key ? "one" : name), reactor::tls::Role::Peer);
		reactor::tls::configure(client_context, options("two"), reactor::tls::Role::Peer);
		Ssl server(SSL_new(server_context.native_handle()), SSL_free);
		Ssl client(SSL_new(client_context.native_handle()), SSL_free);
		assert(server && client);
		check(handshake(server.get(), client.get()), "a CA-signed certificate completes the handshake");
		kronuz::consensus::NodeId voter = 0;
		const bool voter_refused = refused([&] { voter = authenticated_voter(client.get(), pins); });
		const bool local_refused = refused([&] { validate_peer_identity(server_context, configuration, pins); });
		if (same_key) {
			check(!voter_refused && voter == 1, "a renewed certificate for voter 1's key authenticates as voter 1");
			check(!local_refused, "a renewed certificate for the local voter's key is its own");
		} else {
			check(voter_refused, "a CA-signed certificate for another key under voter 1's name is refused");
			check(local_refused, "a context whose certificate is another key is not the local voter's");
		}
	}
	return failures;
}

int main(int argc, char **argv) {
	assert(argc == 2);
	const std::filesystem::path directory(argv[1]);
	// A node's certificate and CA; its key is the node's own unless `key` names another's.
	auto options = [&](std::string node, std::string ca = "ca", std::string key = {}) {
		return reactor::tls::Options{(directory / (node + ".pem")).string(),
						  (directory / ((key.empty() ? node : key) + ".key")).string(),
						  (directory / (ca + ".pem")).string()};
	};
	std::map<kronuz::consensus::NodeId, Fingerprint> pins{{1, certificate_pin(directory / "one.pem")},
														   {2, certificate_pin(directory / "two.pem")}};
	if (const auto failures = key_pins(directory, options, pins))
		return failures;
	for (unsigned mode = 0; mode != 5; ++mode) {
		asio::ssl::context server_context(asio::ssl::context::tls), client_context(asio::ssl::context::tls);
		reactor::tls::configure(server_context, options("one"), mode >= 3 ? reactor::tls::Role::Server : reactor::tls::Role::Peer);
		if (mode == 2 || mode >= 3) {
			reactor::tls::configure(client_context, {"", "", (directory / "ca.pem").string()},
						  reactor::tls::Role::Client);
		} else {
			reactor::tls::configure(client_context, options("two", mode == 1 ? "rogue" : "ca"), reactor::tls::Role::Peer);
		}
		Ssl server(SSL_new(server_context.native_handle()), SSL_free);
		Ssl client(SSL_new(client_context.native_handle()), SSL_free);
		assert(server && client);
		if (mode >= 3)
			reactor::tls::bind_hostname(client.get(), mode == 3 ? "localhost" : "wrong.invalid");
		const bool accepted = handshake(server.get(), client.get());
		assert(accepted == (mode == 0 || mode == 3));
		if (mode == 0) {
			kronuz::consensus::FixedConfiguration configuration;
			configuration.local = 1;
			configuration.voters = {1, 2};
			validate_peer_identity(server_context, configuration, pins);
			auto repeated = pins;
			repeated.at(2) = repeated.at(1);
			try {
				validate_peer_identity(server_context, configuration, repeated);
				assert(false);
			} catch (const std::invalid_argument &) {
			}
			configuration.local = 2;
			try {
				validate_peer_identity(server_context, configuration, pins);
				assert(false);
			} catch (const std::invalid_argument &) {
			}
			assert(authenticated_voter(server.get(), pins) == 2);
			assert(authenticated_voter(client.get(), pins) == 1);
			auto unknown = pins;
			unknown.erase(2);
			try {
				(void)authenticated_voter(server.get(), unknown);
				assert(false);
			} catch (const std::invalid_argument &) {
			}
			auto duplicate = pins;
			duplicate.emplace(3, pins.at(2));
			try {
				(void)authenticated_voter(server.get(), duplicate);
				assert(false);
			} catch (const std::invalid_argument &) {
			}
		}
		assert(SSL_CTX_get_max_early_data(server_context.native_handle()) == 0);
		assert(SSL_CTX_get_options(server_context.native_handle()) & SSL_OP_NO_RENEGOTIATION);
	}
	std::cout << "TLS BIO: mutual authentication, unknown CA, missing certificate, voter pins, key pins and HTTPS "
				 "hostname passed\n";
}
