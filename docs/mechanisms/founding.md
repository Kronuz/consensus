# Founding: a cluster of one, with no member to join through

A node that finds no identity and no token founds its cluster: a fresh cluster id, a self-signed
CA, and node 1's key and certificate, which the CA signs as the `Issuer` signs a join's
([admission.md](admission.md), Joining with a token). Founding is
`include/consensus/transport/founding.h`; it makes certificates and writes nothing on its own.
The caller saves the files through an IO bound to their directory, with `Joined::save` or
`publish`, so founding and joining write one way.

## The API

| Call | What it makes |
|---|---|
| `fresh_identity()` | 16 bytes from `RAND_bytes`, the first with its low bit set: never the zero id |
| `identity_hex(id)` | the id as 32 lowercase hex digits |
| `node_prefix(cluster, application)` | `spiffe://<32 hex digits>/<application>/node/`, the `Issuer`'s and `ClusterCa`'s prefix; `application` one SPIFFE path segment |
| `found_ca(cluster, common_name, valid)` | `FoundedCa{certificate, key}`: P-256, self-signed, CN `<common_name> <cluster hex>`, `valid` long; `common_name` 1-31 printable ASCII characters (`ca_name`) |
| `found_node(ca, ca_key, prefix, node, names, until)` | `Joined{node, key, certificate, ca}` as PEM: a fresh P-256 key and its leaf, valid to `until` |
| `not_after(certificate)` | its notAfter as a `system_clock::time_point` |
| `certificate_pem(x509)`, `key_pem(key)` | PEM, the key as PKCS#8 |
| `publish(io, files)` | each `IdentityFile` crash-whole in `io`'s directory (admission.md, the save) |

## Names

Every name signed into a certificate is what the caller gave, well formed, or the call throws
`std::invalid_argument` before any signing, from `found_ca`, `found_node` and the `Issuer`'s
constructor alike:

| Input | Becomes | Rule |
|---|---|---|
| `SubjectAltNames::dns` | a dNSName | a host name in RFC 1123's preferred syntax (`join_detail::host_name`): labels of 1-63 letters, digits and `-`, none starting or ending with `-`, joined by single dots, 253 characters in all; no empty label, so `.`, `a..b`, `.a` and a final dot (`a.`) are refused, and no wildcard |
| `SubjectAltNames::ip` | an iPAddress | text OpenSSL's `a2i_IPADDRESS` reads, IPv4 (4 octets) or IPv6 (16), no NUL |
| `prefix` | the URI `<prefix><node>` | nonempty printable ASCII with no space (`join_detail::uri_text`), as an IA5String holds a URI |
| `found_ca`'s `common_name` | the CA's CN `<common_name> <cluster hex>` | 1-31 printable ASCII characters (`ca_name`), so the CN fits X.520's 64 and reads as given |

The leaf's CN is `node <id>`, a number, and takes no caller text. `SubjectAltNames{dns, ip}` lists
the names a leaf carries after its URI, in that order. Each is built as `X509V3_EXT_conf_nid`
builds it (`a2i_GENERAL_NAME`), but from a list, so no name can split into two the way a comma in
a configuration string would. `::`, `0.0.0.0` and an IPv4-mapped `::ffff:127.0.0.1` are valid
addresses and are taken; the last encodes as 16 octets, which an IPv4 peer address never matches.

## The certificates

The CA: version 3, a positive 16-byte random serial, basicConstraints `CA:TRUE` and keyUsage
`keyCertSign, cRLSign`, both critical, and a subject key id, signed with SHA-256. It starts
min(1 h, valid / 12) before now.

The leaf is the `Issuer`'s, from one function (`join_detail::sign_leaf`): CN `node <id>`, the
CA's subject as issuer, `CA:FALSE` and `digitalSignature, keyEncipherment` critical, EKU
`serverAuth, clientAuth`, the subjectAltName (the URI `<prefix><node>`, then the names), a
subject and an authority key id. It ends at `until` and starts min(1 h, its life / 12) before
now, the `Issuer`'s backdate, so a short-lived leaf is born before its renewal point. Given
`not_after(ca)`, the leaf ends the same second as its CA. The `Issuer` passes now plus its
`valid`, so a join's leaf is what it was. An `until` past the CA's notAfter is taken, and the
leaf then outlives its chain.

## Callers

| Caller | Calls |
|---|---|
| Xapiand, `src/cluster/identity.cc` `found_cluster` (C2, `consensus-founding-adopt`) | `found_ca(cluster, "Xapiand cluster", 10 years)`, `found_node(ca, key, node_prefix(cluster, "xapiand"), 1, {}, now + 1 year)`, `Joined::save`, `publish` of `ca.key` |
| Detent, `src/detent_authority/founding.cc` (C3b, `authority-founding`) | `found_ca(cluster, "Detent authority", 10 years)`, `found_node(ca, key, node_prefix(cluster, "detent"), 1, {{"localhost"}, {"127.0.0.1", "::1"}}, not_after(ca))`, `publish` through a `PosixIO` on the staging directory |
| `Issuer` | `sign_leaf`, with its `SubjectAltNames` |

Xapiand's founding produced, before this header, the CA and leaf these calls produce:
`founding_test`'s `xapiand` case builds Xapiand's own `make_ca` beside `found_ca`, and the
`Issuer`'s node 1 leaf beside `found_node`'s, and compares every field but the key, serial,
signature and start.

## Tests

`test/transport/founding_test.cc` (`consensus_transport_founding`): the prefix and the id; the
CA's names, key, extensions and validity; the leaf's chain for server and client, its names in
order, EKU, admission by `ClusterCa` as its node, its notAfter equal to the CA's, the backdate at
ten years (1 h) and at ten minutes (50 s); refusals of a wrong CA key, an empty prefix, node 0, a
past `until`, each malformed host name, IP address, prefix and CA name, and the longest names
taken (a 63-character label, a 253-character name, a 31-character CA name); `Joined::save`'s files loading as a Peer context; the
`Issuer` with and without names, its URI-only extension byte for byte the configured one, its
extension order; `publish`'s files. Its mutants (`test/transport/admission_mutants.py`):
`alt-names-uri-only`, `founded-leaf-a-year`, `dns-characters-only`, `prefix-any-text`,
`ca-name-unchecked`.
