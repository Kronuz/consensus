#pragma once
#include "admission_join.h"
#include <algorithm>
#include <chrono>
#include <ctime>
#include <openssl/rand.h>
#include <openssl/x509v3.h>
#include <stdexcept>
#include <string>
#include <string_view>

// Founding (docs/mechanisms/founding.md): a cluster of one made where no member exists to join
// through. A fresh cluster id, a self-signed P-256 CA, and node 1's key and certificate, signed as
// the Issuer signs a join's; the files are saved with Joined::save or publish, through an IO bound
// to their directory.
namespace kronuz::consensus::transport {

// A fresh cluster id: 16 random bytes, never the zero id.
inline kronuz::consensus::Identity fresh_identity() {
	kronuz::consensus::Identity id{};
	if (RAND_bytes(reinterpret_cast<unsigned char *>(id.data()), int(id.size())) != 1)
		throw std::runtime_error("founding: the cluster id");
	id[0] |= 1;
	return id;
}

// `id` as 32 lowercase hex digits.
inline std::string identity_hex(const kronuz::consensus::Identity &id) {
	static constexpr char digits[] = "0123456789abcdef";
	std::string out;
	for (const char c : id) {
		out += digits[static_cast<unsigned char>(c) >> 4];
		out += digits[static_cast<unsigned char>(c) & 15];
	}
	return out;
}

// The URI prefix by which `application`'s certificates name a node of `cluster`, the Issuer's and
// ClusterCa's: spiffe://<32 hex digits>/<application>/node/. Throws std::invalid_argument when
// `application` is not one SPIFFE path segment (letters, digits, '.', '-', '_').
inline std::string node_prefix(const kronuz::consensus::Identity &cluster, std::string_view application) {
	const auto segment_char = [](char c) {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_';
	};
	if (application.empty() || application == "." || application == ".." ||
		!std::all_of(application.begin(), application.end(), segment_char))
		throw std::invalid_argument("founding: application \"" + std::string(application) + "\" is not a SPIFFE path segment");
	return "spiffe://" + identity_hex(cluster) + "/" + std::string(application) + "/node/";
}

inline std::string certificate_pem(X509 *certificate) {
	return join_detail::pem([&](BIO *b) { return PEM_write_bio_X509(b, certificate); });
}
inline std::string key_pem(EVP_PKEY *key) {
	return join_detail::pem([&](BIO *b) { return PEM_write_bio_PrivateKey(b, key, nullptr, nullptr, 0, nullptr, nullptr); });
}

// When `certificate` stops being valid. Throws std::invalid_argument when it holds no notAfter.
inline std::chrono::system_clock::time_point not_after(const X509 *certificate) {
	std::unique_ptr<ASN1_TIME, join_detail::Freer<ASN1_TIME, ASN1_TIME_free>> epoch(ASN1_TIME_set(nullptr, 0));
	const ASN1_TIME *end = certificate ? X509_get0_notAfter(certificate) : nullptr;
	int days = 0, seconds = 0;
	if (!epoch || !end || ASN1_TIME_diff(&days, &seconds, epoch.get(), end) != 1)
		throw std::invalid_argument("founding: a certificate without a notAfter");
	return std::chrono::system_clock::time_point{} + std::chrono::hours(24) * days + std::chrono::seconds(seconds);
}

// A founded CA: its certificate and its key.
struct FoundedCa {
	join_detail::Certificate certificate;
	join_detail::Key key;
};

// Whether `common_name` can name a CA: 1-31 printable ASCII characters, so the CN, with a space
// and 32 hex digits, fits X.520's 64 and reads as given.
inline bool ca_name(std::string_view common_name) {
	return !common_name.empty() && common_name.size() <= 31 &&
		   std::all_of(common_name.begin(), common_name.end(), [](char c) { return c >= ' ' && c < 0x7f; });
}

// A self-signed P-256 CA named `<common_name> <cluster as hex>`, valid for `valid` from
// min(1 h, valid / 12) before now: CA:TRUE and keyCertSign, cRLSign, both critical, and a subject
// key id. Throws std::invalid_argument when `common_name` is not ca_name's or `valid` is not positive.
inline FoundedCa found_ca(const kronuz::consensus::Identity &cluster, std::string_view common_name, std::chrono::seconds valid) {
	if (!ca_name(common_name))
		throw std::invalid_argument("founding: the CA's common name \"" + std::string(common_name) + "\"");
	if (valid.count() <= 0)
		throw std::invalid_argument("founding: the CA's validity");
	FoundedCa ca{join_detail::Certificate(X509_new()), join_detail::Key(EVP_EC_gen("P-256"))};
	unsigned char serial[16];
	if (!ca.certificate || !ca.key || RAND_bytes(serial, sizeof serial) != 1)
		throw std::runtime_error("founding: the CA certificate");
	serial[0] &= 0x7f;  // a positive serial
	X509 *c = ca.certificate.get();
	std::unique_ptr<BIGNUM, decltype(&BN_free)> number(BN_bin2bn(serial, sizeof serial, nullptr), BN_free);
	std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> subject(X509_NAME_new(), X509_NAME_free);
	const auto name = std::string(common_name) + " " + identity_hex(cluster);
	bool ok = number && subject && X509_set_version(c, 2) == 1 && BN_to_ASN1_INTEGER(number.get(), X509_get_serialNumber(c)) &&
			  X509_gmtime_adj(X509_getm_notBefore(c), -long(std::min(std::chrono::seconds(3600), valid / 12).count())) &&
			  X509_gmtime_adj(X509_getm_notAfter(c), long(valid.count())) && X509_set_pubkey(c, ca.key.get()) == 1 &&
			  X509_NAME_add_entry_by_txt(subject.get(), "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>(name.c_str()), -1, -1,
										 0) == 1 &&
			  X509_set_subject_name(c, subject.get()) == 1 && X509_set_issuer_name(c, subject.get()) == 1;
	for (const auto &[nid, value] : {std::pair{NID_basic_constraints, "critical,CA:TRUE"},
									 {NID_key_usage, "critical,keyCertSign,cRLSign"},
									 {NID_subject_key_identifier, "hash"}}) {
		X509V3_CTX v3;
		X509V3_set_ctx(&v3, c, c, nullptr, nullptr, 0);
		X509_EXTENSION *extension = ok ? X509V3_EXT_conf_nid(nullptr, &v3, nid, value) : nullptr;
		ok = extension && X509_add_ext(c, extension, -1) == 1;
		X509_EXTENSION_free(extension);
	}
	if (!ok || X509_sign(c, ca.key.get(), EVP_sha256()) <= 0)
		throw std::runtime_error("founding: signing the CA certificate");
	return ca;
}

// Node `node`'s fresh P-256 key and its certificate, which `ca` signs as the Issuer signs a join's,
// naming `prefix<node>` and then `names`, valid until `until` (not_after(ca) for a leaf that
// expires with its CA; a later `until` outlives the chain) from min(1 h, its life / 12) before
// now; with `ca`'s certificate, as PEM. Throws std::invalid_argument when the key is not the CA's,
// the prefix is empty or not URI text (printable ASCII, no space), the node is 0, a name is no
// host name or IP address, or `until` is not after now.
inline Joined found_node(X509 *ca, EVP_PKEY *ca_key, std::string_view prefix, kronuz::consensus::NodeId node,
						 const SubjectAltNames &names, std::chrono::system_clock::time_point until) {
	const auto now = std::time(nullptr), end = std::chrono::system_clock::to_time_t(until);
	if (!ca || !ca_key || X509_check_private_key(ca, ca_key) != 1 || !join_detail::uri_text(prefix) || !node || end <= now)
		throw std::invalid_argument("founding: CA key, prefix, node or validity");
	const auto leaf_names = join_detail::leaf_names(names);
	Joined joined{node, fresh_join_key(), {}, certificate_pem(ca)};
	const auto key = join_detail::key_of(joined.key);
	joined.certificate = certificate_pem(join_detail::sign_leaf(ca, ca_key, prefix, node, key.get(), leaf_names, now, end).get());
	return joined;
}

} // namespace kronuz::consensus::transport
