#!/usr/bin/env python3
"""Compares encrypted Parquet files with those of pyarrow, in both directions, and with those of parquet-testing.

  python3 -I scripts/parquet_encryption.py SITE TOOL DATA

SITE is a directory that holds the packages pyarrow (25 or later) and numpy; TOOL is pkg/parquet_tool, built; DATA is
parquet-testing/data. The tool must print the same from pyarrow's encrypted files as from a file without encryption, and
pyarrow must read the same table from the tool's files. Both use one key for all, and keys for columns, with encrypted
and with signed footers.
"""
import base64
import json
import os
import subprocess
import sys
import tempfile
from datetime import timedelta

sys.path.insert(0, sys.argv[1])
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyarrow.parquet.encryption as pe  # noqa: E402

TOOL = os.path.abspath(sys.argv[2])
DATA = sys.argv[3]
FOOTER = b"0123456789012345"
WIDE = b"0123456789abcdef0123456789abcdef"
COLUMNS = {"n": b"1234567890123450", "s": WIDE}
PREFIX = b"tester"
failed = 0


def table():
    r = np.random.default_rng(5)
    n = 30000
    words = np.array(["w%d" % i for i in range(300)])
    return pa.table({
        "n": pa.array(r.integers(-(2**60), 2**60, n), mask=r.random(n) < 0.2),
        "s": pa.array(words[r.integers(0, 300, n)]),
        "f": pa.array(r.normal(size=n)),
        "b": pa.array(r.random(n) < 0.3),
        "l": pa.array([list(range(i % 4)) if i % 7 else None for i in range(n)], pa.list_(pa.int32())),
    })


def tool(*args):
    return subprocess.run([TOOL, *args], capture_output=True, text=True)


def check(name, ok, why=""):
    global failed
    failed += not ok
    print(f"{'ok' if ok else 'FAILED'}: {name} {'' if ok else why[-300:]}")


def same(path, props, t):
    # The tool makes text views of text.
    return pq.read_table(path, decryption_properties=props).cast(t.schema).equals(t)


class Keys(pe.KmsClient):
    """Hands out the keys of the files instead of wrapping them, and notes those that pyarrow makes."""

    made = {}

    def __init__(self, config):
        pe.KmsClient.__init__(self)

    def wrap_key(self, key, master):
        Keys.made[master] = key
        return base64.b64encode(key)

    def unwrap_key(self, wrapped, master):
        return base64.b64decode(wrapped)


def material(key, master, footer):
    """What pyarrow stores to find a key, with the key itself as the wrapped one."""
    m = {"keyMaterialType": "PKMT1", "internalStorage": True, "isFooterKey": footer, "masterKeyID": master,
         "doubleWrapping": False, "wrappedDEK": base64.b64encode(key).decode()}
    if footer:
        m |= {"kmsInstanceID": "DEFAULT", "kmsInstanceURL": "DEFAULT"}
    return json.dumps(m).encode().hex()


def one_key(d, plain, t, want):
    for key in FOOTER, WIDE:
        for signed in False, True:
            for prefix, stored in (None, False), (PREFIX, True), (PREFIX, False):
                name = f"{len(key) * 8} bits, {'signed' if signed else 'encrypted'} footer, prefix {prefix} stored {stored}"
                path = os.path.join(d, "one")
                extra = {"aad_prefix": prefix, "store_aad_prefix": stored} if prefix else {}
                props = pe.create_encryption_properties(key, plaintext_footer=signed, **extra)
                pq.write_table(t, path, encryption_properties=props, row_group_size=9000, write_page_index=True,
                               data_page_version="2.0" if signed else "1.0", data_page_size=20000)
                keys = [f"read_footer_key={key.hex()}"] + ([f"read_aad_prefix={PREFIX.hex()}"] if prefix and not stored else [])
                got = tool("dump", path, "8192", "1", *keys)
                check(f"read pyarrow's: {name}", got.stdout == want and got.returncode == 0, got.stderr)
                made = tool("copy", plain, path, f"footer_key={key.hex()}", f"plaintext_footer={str(signed).lower()}",
                            f"version_2={str(signed).lower()}", "row_group_rows=9000", "data_page_rows=700",
                            *([f"aad_prefix={PREFIX.hex()}", f"store_aad_prefix={str(stored).lower()}"] if prefix else []))
                try:
                    props = pe.create_decryption_properties(key, aad_prefix=prefix if prefix and not stored else None)
                    ok, why = same(path, props, t), "other values"
                except Exception as e:
                    ok, why = False, made.stderr + str(e)
                check(f"pyarrow reads ours: {name}", ok, why)


def column_keys(d, plain, t, want):
    factory = pe.CryptoFactory(lambda config: Keys(config))
    kms = pe.KmsConnectionConfig()
    for signed in False, True:
        name = "encrypted columns, " + ("signed footer" if signed else "encrypted footer")
        path = os.path.join(d, "columns")
        Keys.made = {}
        config = pe.EncryptionConfiguration(
            footer_key="mf", column_keys={"mn": ["n"], "ms": ["s"], "ml": ["l.list.element"]}, plaintext_footer=signed,
            double_wrapping=False, cache_lifetime=timedelta(minutes=5), data_key_length_bits=128)
        pq.write_table(t, path, encryption_properties=factory.file_encryption_properties(kms, config), row_group_size=9000)
        keys = [f"read_footer_key={Keys.made['mf'].hex()}"]
        for master, column in ("mn", "n"), ("ms", "s"), ("ml", "l.list.element"):
            keys.append(f"read_column_key={column}:{Keys.made[master].hex()}")
        got = tool("dump", path, "8192", "1", *keys)
        check(f"read pyarrow's: {name}", got.stdout == want and got.returncode == 0, got.stderr)
        got = tool("dump", path, "8192", "1", *keys[:-1])
        check(f"a missing key: {name}", got.returncode == 1 and "No column decryption key set" in got.stderr, got.stderr)
        made = tool("copy", plain, path, f"footer_key={FOOTER.hex()}", f"footer_metadata={material(FOOTER, 'mf', True)}",
                    f"plaintext_footer={str(signed).lower()}", "row_group_rows=9000",
                    *[f"column_key={c}:{k.hex()}:{material(k, c, False)}" for c, k in COLUMNS.items()])
        try:
            props = factory.file_decryption_properties(kms, pe.DecryptionConfiguration())
            ok, why = same(path, props, t), "other values"
        except Exception as e:
            ok, why = False, made.stderr + str(e)
        check(f"pyarrow reads ours: {name}", ok, why)


def reference_files():
    keys = [f"read_footer_key={FOOTER.hex()}", f"read_column_key=double_field:{b'1234567890123450'.hex()}",
            f"read_column_key=float_field:{b'1234567890123451'.hex()}"]
    seen = set()
    for name, more in (("columns_and_footer", []), ("columns_and_footer_aad", []), ("columns_plaintext_footer", []),
                       ("columns_and_footer_disable_aad_storage", [f"read_aad_prefix={PREFIX.hex()}"]), ("uniform", [])):
        file = "uniform_encryption" if name == "uniform" else "encrypt_" + name
        got = tool("dump", os.path.join(DATA, file + ".parquet.encrypted"), "100", "1", *keys, *more)
        seen.add(got.stdout)
        check(f"parquet-testing {file}", got.returncode == 0 and len(got.stdout) > 1000 and len(seen) == 1, got.stderr)
    got = tool("dump", os.path.join(DATA, "encrypt_columns_and_footer_ctr.parquet.encrypted"), "100", "1", *keys)
    check("AES_GCM_CTR_V1 is refused", got.returncode == 1 and "AES_GCM_CTR_V1" in got.stderr and not got.stdout, got.stderr)


def main():
    t = table()
    with tempfile.TemporaryDirectory() as d:
        plain = os.path.join(d, "plain")
        pq.write_table(t, plain)
        want = tool("dump", plain).stdout
        one_key(d, plain, t, want)
        column_keys(d, plain, t, want)
        reference_files()
    sys.exit(failed > 0)


main()
