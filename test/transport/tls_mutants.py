#!/usr/bin/env python3
"""Writes a voter-pin mutant (tls.h) with mutant_commit.py's machinery: a commit on top of REF whose
only change is one seeded fault. The plain consensus_transport_authentication test at it, with
`campaign job submit --fails-without --commit SHA`, proves the test catches the fault.

    test/transport/tls_mutants.py REF NAME   prints the mutant commit's sha
    test/transport/tls_mutants.py --list      names every mutant"""
import os
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mutant_commit  # noqa: E402

TLS = "include/consensus/transport/tls.h"
DER = "\tFingerprint {0}{{}};\n\tunsigned length = 0;\n\t(void)X509_digest({1}, EVP_sha256(), {0}.data(), &length);"
mutant_commit.MUTANTS = {
    # A peer's voter is the digest of its whole certificate (a renewed certificate is refused)
    "voter-pin-der": (TLS, "\tconst auto digest = key_pin(certificate.get());", DER.format("digest", "certificate.get()")),
    # The local voter's own certificate is compared by its whole digest (its renewal is refused)
    "local-pin-der": (TLS, "\tconst auto local = key_pin(SSL_CTX_get0_certificate(context.native_handle()));",
                      DER.format("local", "SSL_CTX_get0_certificate(context.native_handle())")),
    # Pins name the certificate's subject, not its key (another key under a voter's name is taken)
    "pin-subject": (TLS, "\treturn key_pin(X509_get0_pubkey(certificate));",
                    "\tFingerprint digest{};\n\tunsigned length = 0;\n"
                    "\t(void)X509_NAME_digest(X509_get_subject_name(certificate), EVP_sha256(), digest.data(), &length);\n"
                    "\treturn digest;"),
}

if __name__ == "__main__":
    sys.exit(mutant_commit.main())
