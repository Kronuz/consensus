// Founding (founding.h, docs/mechanisms/founding.md): a founded CA and leaf verify, name what
// they are given, backdate as the Issuer does, and a leaf given the CA's notAfter expires with it;
// the Issuer names its optional DNS and IP addresses, and without them its URI-only extension is
// the one it always made.
#include "consensus/transport/founding.h"
#include <asio/io_context.hpp>
#include <completion/posix.h>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>

using namespace kronuz::consensus::transport;
using kronuz::consensus::Identity;
using kronuz::consensus::NodeId;
using std::chrono::system_clock;
namespace jd = kronuz::consensus::transport::join_detail;

namespace {

bool ok = true;
void check(bool value, const std::string &what) {
	std::printf("%s: %s\n", value ? "ok" : "FAIL", what.c_str());
	std::fflush(stdout);
	ok &= value;
}

template <class F> bool throws_invalid(F f) {
	try {
		f();
	} catch (const std::invalid_argument &) {
		return true;
	}
	return false;
}

jd::Certificate certificate_of_pem(const std::string &pem) {
	std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new_mem_buf(pem.data(), int(pem.size())), BIO_free);
	return jd::Certificate(bio ? PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr) : nullptr);
}

// Whether `leaf` verifies against `ca` alone, for TLS's server and client purposes.
bool verifies(X509 *leaf, X509 *ca, int purpose) {
	std::unique_ptr<X509_STORE, decltype(&X509_STORE_free)> store(X509_STORE_new(), X509_STORE_free);
	std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> context(X509_STORE_CTX_new(), X509_STORE_CTX_free);
	return store && context && X509_STORE_add_cert(store.get(), ca) == 1 && X509_STORE_CTX_init(context.get(), store.get(), leaf, nullptr) == 1 &&
		   X509_STORE_CTX_set_purpose(context.get(), purpose) == 1 && X509_verify_cert(context.get()) == 1;
}

// The certificate's subjectAltName entries, as `URI:`, `DNS:` and `IP:` (octets as hex) strings, in order.
std::vector<std::string> alt_names_of(X509 *c) {
	std::vector<std::string> out;
	auto *names = static_cast<GENERAL_NAMES *>(X509_get_ext_d2i(c, NID_subject_alt_name, nullptr, nullptr));
	for (int i = 0; names && i < sk_GENERAL_NAME_num(names); ++i) {
		const GENERAL_NAME *n = sk_GENERAL_NAME_value(names, i);
		const ASN1_STRING *value = n->type == GEN_URI ? n->d.uniformResourceIdentifier : n->type == GEN_DNS ? n->d.dNSName : n->d.iPAddress;
#if OPENSSL_VERSION_NUMBER >= 0x40100000L
		const std::size_t length = ASN1_STRING_get_length(value);
#else
		const std::size_t length = std::size_t(ASN1_STRING_length(value));
#endif
		const std::string bytes(reinterpret_cast<const char *>(ASN1_STRING_get0_data(value)), length);
		if (n->type == GEN_IPADD) {
			std::string hex;
			for (const unsigned char b : bytes) {
				char two[3];
				std::snprintf(two, sizeof two, "%02x", b);
				hex += two;
			}
			out.push_back("IP:" + hex);
		} else
			out.push_back((n->type == GEN_URI ? "URI:" : n->type == GEN_DNS ? "DNS:" : "?:") + bytes);
	}
	GENERAL_NAMES_free(names);
	return out;
}

std::string extension_der(X509 *c, int nid) {
	const int at = X509_get_ext_by_NID(c, nid, -1);
	auto *e = at < 0 ? nullptr : const_cast<X509_EXTENSION *>(X509_get_ext(c, at));
	return e ? jd::der(e, [](X509_EXTENSION *x, unsigned char **out) { return i2d_X509_EXTENSION(x, out); }) : std::string();
}

std::string common_name(X509 *c) {
	const X509_NAME *subject = X509_get_subject_name(c);
	const int at = X509_NAME_get_index_by_NID(subject, NID_commonName, -1);
	const X509_NAME_ENTRY *entry = at < 0 ? nullptr : X509_NAME_get_entry(subject, at);
	unsigned char *text = nullptr;
	const int n = entry ? ASN1_STRING_to_UTF8(&text, X509_NAME_ENTRY_get_data(entry)) : -1;
	std::string cn = n < 0 ? std::string() : std::string(reinterpret_cast<char *>(text), std::size_t(n));
	OPENSSL_free(text);
	return cn;
}

long seconds(system_clock::duration d) { return long(std::chrono::duration_cast<std::chrono::seconds>(d).count()); }

system_clock::time_point not_before(X509 *c) {
	std::unique_ptr<ASN1_TIME, decltype(&ASN1_TIME_free)> epoch(ASN1_TIME_set(nullptr, 0), ASN1_TIME_free);
	int days = 0, secs = 0;
	ASN1_TIME_diff(&days, &secs, epoch.get(), X509_get0_notBefore(c));
	return system_clock::time_point{} + std::chrono::hours(24) * days + std::chrono::seconds(secs);
}

bool is_p256(EVP_PKEY *key) {
	char group[32];
	std::size_t n = 0;
	return key && EVP_PKEY_get_base_id(key) == EVP_PKEY_EC && EVP_PKEY_get_group_name(key, group, sizeof group, &n) == 1 &&
		   std::string_view(group, n) == "prime256v1";
}

// Runs `t` to its end on a loop of its own.
template <class T> T run(task::task<T> t) {
	asio::io_context io;
	task::asio_scheduler scheduler{io.get_executor()};
	std::optional<T> value;
	std::exception_ptr error;
	asio::post(io, [&] {
		task::spawn(task::scheduler_ref::of(scheduler), std::move(t), [&](std::exception_ptr e, std::optional<T> v) {
			error = e;
			value = std::move(v);
		});
	});
	io.run();
	if (error)
		std::rethrow_exception(error);
	return std::move(*value);
}

std::string csr_der(EVP_PKEY *key) {
	jd::Request csr(X509_REQ_new());
	X509_REQ_set_pubkey(csr.get(), key);
	X509_REQ_sign(csr.get(), key, EVP_sha256());
	return jd::der(csr.get());
}

// What a certificate is less its key, serial, signature and validity: version, names, signature
// algorithm, key type, and each extension (the subject key id, a hash of the key, by name).
std::string shape(X509 *c) {
	std::string out = std::to_string(X509_get_version(c));
	out += "|" + jd::der(const_cast<X509_NAME *>(X509_get_subject_name(c)), [](X509_NAME *x, unsigned char **o) { return i2d_X509_NAME(x, o); });
	out += "|" + jd::der(const_cast<X509_NAME *>(X509_get_issuer_name(c)), [](X509_NAME *x, unsigned char **o) { return i2d_X509_NAME(x, o); });
	out += "|" + std::to_string(X509_get_signature_nid(c)) + "|" + std::to_string(is_p256(X509_get0_pubkey(c)));
	for (int i = 0; i < X509_get_ext_count(c); ++i) {
		auto *e = const_cast<X509_EXTENSION *>(X509_get_ext(c, i));
		const int nid = OBJ_obj2nid(X509_EXTENSION_get_object(e));
		out += "|" + std::to_string(nid) + (X509_EXTENSION_get_critical(e) ? "!" : "");
		if (nid != NID_subject_key_identifier)
			out += jd::der(e, [](X509_EXTENSION *x, unsigned char **o) { return i2d_X509_EXTENSION(x, o); });
	}
	return out;
}

// Xapiand's CA as src/cluster/identity.cc made it (Xapiand:7cb0c52e8, make_ca), the reference
// found_ca keeps.
jd::Certificate xapiand_make_ca(EVP_PKEY *key, const Identity &cluster) {
	jd::Certificate c(X509_new());
	unsigned char serial[16];
	if (!c || RAND_bytes(serial, sizeof serial) != 1)
		throw std::runtime_error("cluster: the CA certificate");
	serial[0] &= 0x7f;
	std::unique_ptr<BIGNUM, decltype(&BN_free)> bn(BN_bin2bn(serial, sizeof serial, nullptr), BN_free);
	X509_set_version(c.get(), 2);
	BN_to_ASN1_INTEGER(bn.get(), X509_get_serialNumber(c.get()));
	X509_gmtime_adj(X509_getm_notBefore(c.get()), -3600);
	X509_gmtime_adj(X509_getm_notAfter(c.get()), 10L * 365 * 24 * 3600);
	X509_set_pubkey(c.get(), key);
	std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> subject(X509_NAME_new(), X509_NAME_free);
	const auto cn = "Xapiand cluster " + identity_hex(cluster);
	X509_NAME_add_entry_by_txt(subject.get(), "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>(cn.c_str()), -1, -1, 0);
	X509_set_subject_name(c.get(), subject.get());
	X509_set_issuer_name(c.get(), subject.get());
	for (auto [nid, value] : {std::pair{NID_basic_constraints, "critical,CA:TRUE"}, {NID_key_usage, "critical,keyCertSign,cRLSign"},
							  {NID_subject_key_identifier, "hash"}}) {
		X509V3_CTX ctx;
		X509V3_set_ctx(&ctx, c.get(), c.get(), nullptr, nullptr, 0);
		X509_EXTENSION *ext = X509V3_EXT_conf_nid(nullptr, &ctx, nid, value);
		const bool added = ext && X509_add_ext(c.get(), ext, -1);
		X509_EXTENSION_free(ext);
		if (!added)
			throw std::runtime_error("cluster: the CA certificate's extensions");
	}
	if (!X509_sign(c.get(), key, EVP_sha256()))
		throw std::runtime_error("cluster: signing the CA certificate");
	return c;
}

const Identity cluster = [] {
	Identity id{};
	for (std::size_t i = 0; i != id.size(); ++i)
		id[i] = char(0xa0 + i);
	return id;
}();
constexpr auto ten_years = std::chrono::seconds(10L * 365 * 24 * 3600);

// The longest host names a leaf takes: a 63-character label, and 253 characters in all.
const std::string label63(63, 'a'), name253 = label63 + "." + label63 + "." + label63 + "." + std::string(61, 'b');
// Host names a leaf refuses: empty labels, a '-' at a label's end, a label of 64 or 69, 254 in all.
const std::vector<std::string> bad_hosts{".",
										 "-",
										 "a..b",
										 ".a",
										 "a.",
										 "-a.example",
										 "a-.example",
										 std::string(64, 'a'),
										 std::string(69, 'a'),
										 name253 + "b",
										 "",
										 "a,DNS:b",
										 "a b",
										 "a_b"};
// Node prefixes a leaf refuses as its URI's start: empty, a space, a tab, a NUL, non-ASCII.
const std::vector<std::string> bad_prefixes{"", "spiffe://x/node /", "spiffe://x/\tnode/", std::string("spiffe://x/\0/node/", 18),
											"spiffe://x/\xc3\xa9/node/"};

// `text` with each byte outside printable ASCII as \xNN.
std::string printable(const std::string &text) {
	std::string out;
	for (const char c : text) {
		char hex[5];
		std::snprintf(hex, sizeof hex, "\\x%02x", static_cast<unsigned char>(c));
		out += c >= ' ' && c < 0x7f ? std::string(1, c) : std::string(hex);
	}
	return out;
}

// Each of `inputs` that `make` takes without std::invalid_argument, quoted; empty when it refuses all.
template <class F> std::string taken(const std::vector<std::string> &inputs, F make) {
	std::string out;
	for (const auto &input : inputs) {
		try {
			make(input);
			out += " \"" + printable(input) + "\"";
		} catch (const std::invalid_argument &) {
		} catch (const std::exception &e) {
			out += " \"" + printable(input) + "\" (" + e.what() + ")";
		}
	}
	return out;
}
std::string took(const std::string &inputs) { return inputs.empty() ? std::string() : "; took" + inputs; }

void prefix() {
	check(identity_hex(cluster) == "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf", "identity_hex: 32 lowercase digits, byte by byte");
	check(node_prefix(cluster, "xapiand") == "spiffe://a0a1a2a3a4a5a6a7a8a9aaabacadaeaf/xapiand/node/",
		  "node_prefix: spiffe://<cluster>/xapiand/node/, Xapiand's");
	check(node_prefix(cluster, "detent") == "spiffe://a0a1a2a3a4a5a6a7a8a9aaabacadaeaf/detent/node/", "node_prefix: Detent's");
	bool refused = true;
	for (const char *bad : {"", ".", "..", "a/b", "a b", "a%2f", "node\n"})
		refused &= throws_invalid([&] { node_prefix(cluster, bad); });
	check(refused, "node_prefix: refuses an application that is not one path segment");
	bool nonzero = true;
	for (int i = 0; i != 64; ++i)
		nonzero &= fresh_identity() != Identity{};
	check(nonzero && fresh_identity() != fresh_identity(), "fresh_identity: random, never the zero id");
}

void ca() {
	const auto before = system_clock::now();
	auto founded = found_ca(cluster, "Xapiand cluster", ten_years);
	X509 *c = founded.certificate.get();
	check(common_name(c) == "Xapiand cluster " + identity_hex(cluster), "found_ca: CN is the name and the cluster's hex");
	check(X509_check_private_key(c, founded.key.get()) == 1 && is_p256(founded.key.get()), "found_ca: its key is the certificate's, P-256");
	check(X509_get_version(c) == 2 && X509_NAME_cmp(X509_get_subject_name(c), X509_get_issuer_name(c)) == 0 &&
			  X509_verify(c, founded.key.get()) == 1,
		  "found_ca: version 3, self-signed");
	check(verifies(c, c, X509_PURPOSE_ANY) && X509_check_ca(c) == 1, "found_ca: verifies as a trust anchor and is a CA");
	const auto usage = X509_get_key_usage(c);
	check(usage == (KU_KEY_CERT_SIGN | KU_CRL_SIGN), "found_ca: keyCertSign and cRLSign alone");
	check(X509_get_ext_count(c) == 3 && X509_get0_subject_key_id(c) != nullptr, "found_ca: three extensions, a subject key id");
	const auto start = not_before(c), end = not_after(c);
	check(seconds(before - start) >= 3600 - 2 && seconds(before - start) <= 3600 + 2, "found_ca: starts 1 h before now (10 years: min(1 h, L/12))");
	check(seconds(end - before) >= ten_years.count() - 2 && seconds(end - before) <= ten_years.count() + 2, "found_ca: ends `valid` after now");
	auto short_ca = found_ca(cluster, "Detent authority", std::chrono::seconds(1200));
	const auto short_back = seconds(not_after(short_ca.certificate.get()) - not_before(short_ca.certificate.get()));
	check(short_back == 1200 + 100, "found_ca: a 20-minute CA starts L/12 = 100 s back");
	check(throws_invalid([] { found_ca(cluster, "x", std::chrono::seconds(0)); }), "found_ca: refuses a validity that is not positive");
	const std::string name31(31, 'n');
	auto longest = found_ca(cluster, name31, std::chrono::hours(1));
	check(common_name(longest.certificate.get()) == name31 + " " + identity_hex(cluster), "found_ca: a 31-character name, its CN 64 characters");
	const auto names = taken({"", std::string(32, 'n'), "Xapiand\ncluster", std::string("a\0b", 3), "caf\xc3\xa9", "\x7f"},
							 [](const std::string &name) { found_ca(cluster, name, std::chrono::hours(1)); });
	check(names.empty(), "found_ca: refuses an empty name, one of 32, a control, a NUL, non-ASCII" + took(names));
}

void node() {
	auto founded = found_ca(cluster, "Detent authority", ten_years);
	X509 *ca = founded.certificate.get();
	const auto prefix = node_prefix(cluster, "detent");
	const SubjectAltNames names{{"localhost"}, {"127.0.0.1", "::1"}};
	const auto before = system_clock::now();
	const auto joined = found_node(ca, founded.key.get(), prefix, 1, names, not_after(ca));
	auto leaf = certificate_of_pem(joined.certificate);
	check(leaf != nullptr && joined.node == 1, "found_node: node 1's certificate, as PEM");
	check(joined.ca == certificate_pem(ca), "found_node: the CA's certificate, as PEM");
	const auto key = jd::key_of(joined.key);
	check(X509_check_private_key(leaf.get(), key.get()) == 1 && is_p256(key.get()), "found_node: a fresh P-256 key, the leaf's");
	check(verifies(leaf.get(), ca, X509_PURPOSE_SSL_SERVER) && verifies(leaf.get(), ca, X509_PURPOSE_SSL_CLIENT),
		  "found_node: the leaf verifies against the CA, as server and as client");
	const auto alt = alt_names_of(leaf.get());
	const std::vector<std::string> expected{"URI:" + prefix + "1", "DNS:localhost", "IP:7f000001", "IP:00000000000000000000000000000001"};
	check(alt == expected, "found_node: URI, then DNS localhost, then IP 127.0.0.1 and ::1, in order");
	check(X509_get_extended_key_usage(leaf.get()) == (XKU_SSL_SERVER | XKU_SSL_CLIENT), "found_node: EKU serverAuth and clientAuth");
	check(X509_check_ca(leaf.get()) == 0 && common_name(leaf.get()) == "node 1", "found_node: not a CA, CN node 1");
	check(ClusterCa(ca, prefix)(leaf.get(), nullptr).node == 1, "found_node: the CA policy admits the leaf as node 1");
	check(not_after(leaf.get()) == not_after(ca), "found_node: given the CA's notAfter, the leaf's notAfter is the same");
	check(ASN1_TIME_compare(X509_get0_notAfter(leaf.get()), X509_get0_notAfter(ca)) == 0, "found_node: the two notAfter fields compare equal");
	const auto back = seconds(before - not_before(leaf.get()));
	check(back >= 3600 - 2 && back <= 3600 + 2, "found_node: a ten-year leaf starts 1 h before now");
	const auto brief = found_node(ca, founded.key.get(), prefix, 7, {}, before + std::chrono::seconds(600));
	auto brief_leaf = certificate_of_pem(brief.certificate);
	check(seconds(not_after(brief_leaf.get()) - not_before(brief_leaf.get())) == 600 + 50, "found_node: a 10-minute leaf starts L/12 = 50 s back");
	check(alt_names_of(brief_leaf.get()) == std::vector<std::string>{"URI:" + prefix + "7"}, "found_node: no names given, the URI alone");

	auto other = found_ca(cluster, "Detent authority", ten_years);
	bool refused = throws_invalid([&] { found_node(ca, other.key.get(), prefix, 1, {}, not_after(ca)); });
	refused &= throws_invalid([&] { found_node(ca, founded.key.get(), "", 1, {}, not_after(ca)); });
	refused &= throws_invalid([&] { found_node(ca, founded.key.get(), prefix, 0, {}, not_after(ca)); });
	refused &= throws_invalid([&] { found_node(ca, founded.key.get(), prefix, 1, {}, system_clock::now() - std::chrono::seconds(1)); });
	check(refused, "found_node: refuses another CA's key, an empty prefix, node 0 and a past notAfter");
	refused = true;
	for (const SubjectAltNames &bad : {SubjectAltNames{{""}, {}}, SubjectAltNames{{"a,DNS:b"}, {}}, SubjectAltNames{{"a b"}, {}},
									   SubjectAltNames{{}, {"300.0.0.1"}}, SubjectAltNames{{}, {"localhost"}},
									   SubjectAltNames{{}, {std::string("127.0.0.1\0", 10)}}})
		refused &= throws_invalid([&] { found_node(ca, founded.key.get(), prefix, 1, bad, not_after(ca)); });
	check(refused, "found_node: refuses an empty or non-DNS name, a malformed IP address, one with a NUL");
	const auto hosts = taken(bad_hosts, [&](const std::string &name) { found_node(ca, founded.key.get(), prefix, 1, {{name}, {}}, not_after(ca)); });
	check(hosts.empty(), "found_node: refuses each malformed host name" + took(hosts));
	const auto prefixes = taken(bad_prefixes, [&](const std::string &p) { found_node(ca, founded.key.get(), p, 1, {}, not_after(ca)); });
	check(prefixes.empty(), "found_node: refuses a prefix that is not URI text" + took(prefixes));
	const auto longest = found_node(ca, founded.key.get(), prefix, 2, {{label63 + ".example", name253, "a-b.0.example"}, {}}, not_after(ca));
	auto longest_leaf = certificate_of_pem(longest.certificate);
	check(longest_leaf && alt_names_of(longest_leaf.get()) ==
							  std::vector<std::string>{"URI:" + prefix + "2", "DNS:" + label63 + ".example", "DNS:" + name253, "DNS:a-b.0.example"},
		  "found_node: takes a 63-character label and a 253-character name, each as given");

	// Saved as a joiner's identity, through an IO bound to the directory, and loaded as a Peer.
	const std::filesystem::path dir = "founding-test";
	std::filesystem::remove_all(dir);
	std::filesystem::create_directories(dir);
	kronuz::journal::PosixIO io(dir, {kronuz::journal::FlushMode::full});
	joined.save(io);
	asio::ssl::context context(asio::ssl::context::tls);
	bool loaded = true;
	try {
		reactor::tls::configure(context, joined_files(dir), reactor::tls::Role::Peer);
	} catch (const std::exception &e) {
		std::printf("  configure: %s\n", e.what());
		loaded = false;
	}
	check(loaded && ClusterCa(context.native_handle(), 1).prefix() == prefix,
		  "found_node: Joined::save's files load as a Peer context whose CA policy has the founded prefix");
	std::filesystem::remove_all(dir);
}

void issuer() {
	auto founded = found_ca(cluster, "Xapiand cluster", ten_years);
	X509 *ca = founded.certificate.get();
	const auto prefix = node_prefix(cluster, "xapiand");
	const auto assign = [](const JoinRequest &) -> task::task<Issuer::Assignment> { co_return Issuer::Assignment{3}; };
	const auto key_pem = fresh_join_key();
	const auto key = jd::key_of(key_pem);
	const JoinRequest request{cluster, {}, 0, {}, csr_der(key.get()), {}};

	Issuer plain(ca, founded.key.get(), prefix, assign);
	const auto answer = run(plain.issue(request));
	auto leaf = jd::certificate_of(answer.certificate);
	check(!answer.fault && leaf && answer.node == 3, "Issuer: issues node 3");
	check(alt_names_of(leaf.get()) == std::vector<std::string>{"URI:" + prefix + "3"}, "Issuer: no names given, the URI alone");
	X509V3_CTX v3;
	X509V3_set_ctx(&v3, ca, leaf.get(), nullptr, nullptr, 0);
	const std::string conf = "URI:" + prefix + "3";
	X509_EXTENSION *configured = X509V3_EXT_conf_nid(nullptr, &v3, NID_subject_alt_name, conf.c_str());
	const auto conf_der = jd::der(configured, [](X509_EXTENSION *x, unsigned char **out) { return i2d_X509_EXTENSION(x, out); });
	X509_EXTENSION_free(configured);
	check(extension_der(leaf.get(), NID_subject_alt_name) == conf_der, "Issuer: the URI-only extension is byte for byte the configured one");
	std::vector<int> order;
	for (int i = 0; i < X509_get_ext_count(leaf.get()); ++i)
		order.push_back(OBJ_obj2nid(X509_EXTENSION_get_object(X509_get_ext(leaf.get(), i))));
	check(order == std::vector<int>{NID_basic_constraints, NID_key_usage, NID_ext_key_usage, NID_subject_alt_name, NID_subject_key_identifier,
									NID_authority_key_identifier},
		  "Issuer: its six extensions in their order");
	check(seconds(not_after(leaf.get()) - not_before(leaf.get())) == 365L * 24 * 3600 + 3600, "Issuer: a year's leaf, 1 h back");

	Issuer named(ca, founded.key.get(), prefix, assign, std::chrono::hours(24), std::chrono::minutes(10),
				 SubjectAltNames{{"localhost", "node3.example"}, {"::1"}});
	const auto with = run(named.issue(request));
	auto named_leaf = jd::certificate_of(with.certificate);
	check(named_leaf && alt_names_of(named_leaf.get()) ==
							std::vector<std::string>{"URI:" + prefix + "3", "DNS:localhost", "DNS:node3.example", "IP:00000000000000000000000000000001"},
		  "Issuer: given names, the URI then each DNS name then each IP address");
	check(named_leaf && verifies(named_leaf.get(), ca, X509_PURPOSE_SSL_SERVER) && ClusterCa(ca, prefix)(named_leaf.get(), nullptr).node == 3,
		  "Issuer: the named leaf verifies and is admitted as node 3");
	check(throws_invalid([&] { Issuer(ca, founded.key.get(), prefix, assign, std::chrono::hours(1), std::chrono::minutes(1), {{"a,b"}, {}}); }) &&
			  throws_invalid([&] { Issuer(ca, founded.key.get(), prefix, assign, std::chrono::hours(1), std::chrono::minutes(1), {{}, {"1.2.3"}}); }),
		  "Issuer: refuses a bad DNS name and a bad IP address at construction");
	const auto issuer_of = [&](const std::string &p, const SubjectAltNames &n) {
		return Issuer(ca, founded.key.get(), p, assign, std::chrono::hours(1), std::chrono::minutes(1), n);
	};
	const auto hosts = taken(bad_hosts, [&](const std::string &name) { issuer_of(prefix, {{name}, {}}); });
	check(hosts.empty(), "Issuer: refuses each malformed host name at construction" + took(hosts));
	const auto prefixes = taken(bad_prefixes, [&](const std::string &p) { issuer_of(p, {}); });
	check(prefixes.empty(), "Issuer: refuses a prefix that is not URI text at construction" + took(prefixes));
	auto longest = issuer_of(prefix, {{name253, label63}, {}});
	auto longest_leaf = jd::certificate_of(run(longest.issue(request)).certificate);
	check(longest_leaf && alt_names_of(longest_leaf.get()) == std::vector<std::string>{"URI:" + prefix + "3", "DNS:" + name253, "DNS:" + label63},
		  "Issuer: takes a 253-character name and a 63-character label, each as given");
}

void published() {
	const std::filesystem::path dir = "founding-publish";
	std::filesystem::remove_all(dir);
	std::filesystem::create_directories(dir);
	kronuz::journal::PosixIO io(dir, {kronuz::journal::FlushMode::full});
	const IdentityFile files[] = {{"ca.key", "secret\n", true}, {"ca.pem", "public\n", false}};
	publish(io, files);
	std::ifstream in(dir / "ca.key");
	const std::string text((std::istreambuf_iterator<char>(in)), {});
	const auto mode = std::filesystem::status(dir / "ca.key").permissions();
	check(text == "secret\n" && (mode & (std::filesystem::perms::group_all | std::filesystem::perms::others_all)) == std::filesystem::perms::none &&
			  std::filesystem::exists(dir / "ca.pem") && !std::filesystem::exists(dir / "ca.key.new"),
		  "publish: public, its files whole and the secret owner-only");
	check(static_cast<void (*)(kronuz::journal::IO &, std::span<const IdentityFile>)>(&jd::publish) == &publish,
		  "publish: join_detail's spelling is the same function");
	std::filesystem::remove_all(dir);
}

// publish refuses a list or name it cannot write by std::system_error, and writes nothing.
void publish_refuses() {
	const std::filesystem::path dir = "founding-publish-refused";
	std::filesystem::remove_all(dir);
	std::filesystem::create_directories(dir);
	kronuz::journal::PosixIO io(dir, {kronuz::journal::FlushMode::full});
	const auto untouched = [&] { return std::filesystem::is_empty(dir); };
	const auto refused = [&](std::span<const IdentityFile> files) {
		try {
			publish(io, files);
		} catch (const std::system_error &) {
			return untouched();
		} catch (...) {
		}
		return false;
	};
	check(refused({}), "publish: an empty list is a std::system_error and writes nothing");
	for (const char *name : {"", ".", "..", "a/b", "/x", "../x", "x/", "\0y"}) {
		const IdentityFile files[] = {{"ok", "fine", false}, {name, "bad", false}};
		const IdentityFile first[] = {{name, "bad", false}};
		check(refused(first) && refused(files), std::string("publish: the name \"") + name + "\" is a std::system_error and writes nothing");
	}
	const IdentityFile null_name[] = {{"ok", "fine", false}, {nullptr, "bad", false}};
	check(refused(null_name), "publish: a null name is a std::system_error and writes nothing");
	const IdentityFile twice[] = {{"a", "1", false}, {"b", "2", false}, {"a", "3", false}};
	check(refused(twice), "publish: a name twice is a std::system_error and writes nothing");
	std::filesystem::remove_all(dir);
}

// Xapiand's founding (identity.cc found_cluster) made by these calls: the CA and node 1's leaf,
// each the same as Xapiand's own CA and the Issuer's leaf in all but key, serial and signature.
void xapiand() {
	auto founded = found_ca(cluster, "Xapiand cluster", ten_years);
	jd::Key reference_key(EVP_EC_gen("P-256"));
	auto reference = xapiand_make_ca(reference_key.get(), cluster);
	const auto life = [](X509 *c) { return seconds(not_after(c) - not_before(c)); };
	check(shape(founded.certificate.get()) == shape(reference.get()) && life(founded.certificate.get()) == life(reference.get()),
		  "Xapiand: found_ca(cluster, \"Xapiand cluster\", 10 years) is make_ca's CA");
	X509 *ca = founded.certificate.get();
	const auto prefix = node_prefix(cluster, "xapiand");
	const auto joined = found_node(ca, founded.key.get(), prefix, 1, {}, system_clock::now() + std::chrono::hours(24 * 365));
	auto leaf = certificate_of_pem(joined.certificate);
	Issuer issuer(ca, founded.key.get(), prefix, [](const JoinRequest &) -> task::task<Issuer::Assignment> { co_return Issuer::Assignment{1}; });
	const auto key = jd::key_of(fresh_join_key());
	const auto answer = run(issuer.issue({cluster, {}, 1, {}, csr_der(key.get()), {}}));
	auto issued = jd::certificate_of(answer.certificate);
	check(leaf && issued && shape(leaf.get()) == shape(issued.get()) && std::labs(life(leaf.get()) - life(issued.get())) <= 1,
		  "Xapiand: found_node(..., 1, {}, now + 1 year) is the Issuer's node 1 leaf (its life within the clock's second)");
}

} // namespace

int main() {
	prefix();
	ca();
	node();
	issuer();
	published();
	publish_refuses();
	xapiand();
	std::printf("%s\n", ok ? "founding: all passed" : "FAIL: founding");
	return ok ? 0 : 1;
}
