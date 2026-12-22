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
| `found_ca(cluster, common_name, valid)` | `FoundedCa{certificate, key}`: P-256, self-signed, CN `<common_name> <cluster hex>`, `valid` long |
| `found_node(ca, ca_key, prefix, node, names, until)` | `Joined{node, key, certificate, ca}` as PEM: a fresh P-256 key and its leaf, valid to `until` |
| `not_after(certificate)` | its notAfter as a `system_clock::time_point` |
| `certificate_pem(x509)`, `key_pem(key)` | PEM, the key as PKCS#8 |
| `publish(io, files)` | each `IdentityFile` crash-whole in `io`'s directory (admission.md, the save) |

`SubjectAltNames{dns, ip}` lists the DNS names and IP addresses a leaf names after its URI, in
that order. A DNS name is letters, digits, `-` and `.`; an IP address is one OpenSSL's
`a2i_IPADDRESS` reads, IPv4 or IPv6. Anything else throws `std::invalid_argument` before any
signing, from `found_node` and from the `Issuer`'s constructor alike. Each name is built as
`X509V3_EXT_conf_nid` builds it (`a2i_GENERAL_NAME`), but from a list, so no name can split into
two the way a comma in a configuration string would.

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
`valid`, so a join's leaf is what it was.

## Callers

| Caller | Calls |
|---|---|
| Xapiand, `src/cluster/identity.cc` `found_cluster` (C2, `xapiand-founding-adopt`) | `found_ca(cluster, "Xapiand cluster", 10 years)`, `found_node(ca, key, node_prefix(cluster, "xapiand"), 1, {}, now + 1 year)`, `Joined::save`, `publish` of `ca.key` |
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
past `until` and each malformed name; `Joined::save`'s files loading as a Peer context; the
`Issuer` with and without names, its URI-only extension byte for byte the configured one, its
extension order; `publish`'s files. Its mutants (`test/transport/admission_mutants.py`):
`alt-names-uri-only`, `founded-leaf-a-year`.
