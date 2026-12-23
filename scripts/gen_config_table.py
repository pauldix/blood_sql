#!/usr/bin/env python3
"""Generates pkg/engine/config_table.blood from DataFusion's option definitions.

Usage: scripts/gen_config_table.py [DATAFUSION_DIR]   (default: ~/blood_sql_ref/datafusion)
"""
import os
import re
import sys

root = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/blood_sql_ref/datafusion")
src = open(os.path.join(root, "datafusion/common/src/config.rs")).read()
version = re.search(r'^version = "([^"]+)"', open(os.path.join(root, "Cargo.toml")).read(), re.M).group(1)

# Rust type -> option kind.
KINDS = {
    "String": "Str", "bool": "Bool", "usize": "Usize", "u64": "U64", "u32": "U32", "i32": "I32", "f64": "F64",
    "u8": "Byte", "ConfigNonZeroUsize": "NonZero", "ConfigMinTwoUsize": "MinTwo",
    "ConfigFilterSelectivity": "Percent", "Dialect": "Dialect", "SpillCompression": "SpillCompression",
    "ConfigTimeZone": "TimeZone", "ExplainFormat": "ExplainFormat", "MetricType": "AnalyzeLevel",
    "ExplainAnalyzeCategories": "AnalyzeCategories", "ConfigDurationFormat": "DurationFormat",
    "MaxRowGroupBytes": "RowGroupBytes", "DFParquetCompression": "ParquetCompression",
    "DFParquetEncoding": "ParquetEncoding", "DFParquetStatistics": "ParquetStatistics",
    "DFParquetWriterVersion": "ParquetWriterVersion", "RowGroupRangeAssignment": "RowGroupAssignment",
    "DFTimeUnit": "Int96Unit", "ArrowIpcCompression": "ArrowCompression",
    "CompressionTypeVariant": "FileCompression", "CsvQuoteStyle": "QuoteStyle",
}
ENUM_DEFAULTS = {
    "Dialect::Generic": "generic", "SpillCompression::Uncompressed": "uncompressed", "ExplainFormat::Indent": "indent",
    "MetricType::Dev": "dev", "ExplainAnalyzeCategories::All": "all", "ConfigDurationFormat::Pretty": "pretty",
    "DFParquetCompression::Zstd(3)": "zstd(3)", "DFParquetStatistics::Page": "page",
    "DFParquetWriterVersion::default()": "1.0", "RowGroupRangeAssignment::StartOffset": "start_offset",
    "ArrowIpcCompression::Lz4Frame": "lz4_frame", "CompressionTypeVariant::UNCOMPRESSED": "",
    "CsvQuoteStyle::Necessary": "Necessary", 'HIVE_DEFAULT_PARTITION_NAME.to_string()': "__HIVE_DEFAULT_PARTITION__",
    'concat!("datafusion version ", env!("CARGO_PKG_VERSION")).into()': "datafusion version " + version,
}


def default_text(rust):
    """The default as the option displays it, or None when unset."""
    rust = rust.strip()
    if rust == "None":
        return None
    m = re.fullmatch(r"Some\((.*)\)", rust)
    if m:
        return default_text(m.group(1))
    if rust in ENUM_DEFAULTS:
        return ENUM_DEFAULTS[rust]
    if rust == "get_available_parallelism()":
        return "0"
    m = re.fullmatch(r'"(.*)"\.(to_string|into)\(\)', rust)
    if m:
        return m.group(1)
    if rust in ("true", "false"):
        return rust
    m = re.fullmatch(r"\w+_default\((.*)\)", rust)
    if m:
        rust = m.group(1)
    m = re.fullmatch(r"b'(.)'", rust)
    if m:
        return str(ord(m.group(1)))
    if re.fullmatch(r"[0-9_ *]+", rust):
        return str(eval(rust.replace("_", "")))
    if re.fullmatch(r"[0-9.]+", rust):
        return rust
    raise SystemExit("unknown default: " + rust)


def namespace(name):
    """The fields of one option struct: name, type, default, transform, description."""
    body = re.search(r"config_namespace(?:_with_hashmap)?! \{(?:(?!\nconfig_namespace).)*?pub struct %s \{\n(.*?)\n    \}\n\}" % name, src, re.S).group(1)
    docs, out = [], []
    for line in body.split("\n"):
        line = line.strip()
        if line.startswith("///"):
            docs.append(line[3:])
        elif line.startswith("//") or not line:
            continue
        else:
            m = re.fullmatch(r"pub (\w+): (.+?), (?:warn = \"[^\"]*\", )?(?:transform = ([\w:]+), )?default = (.*?),?", line)
            if not m:
                raise SystemExit("cannot read: " + line)
            out.append((m.group(1), m.group(2), m.group(4), m.group(3), "".join(docs).strip()))
            docs = []
    return out


def quote(s):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$") + '"'


def rows(prefix, struct, group):
    out = []
    for name, ty, default, transform, doc in namespace(struct):
        key = prefix + name
        if ty in ("ParquetOptions", "ParquetCdcOptions"):
            groups.append((key, ty))
            out += rows(key + ".", ty, key)
            continue
        m = re.fullmatch(r"Option<(.*)>", ty)
        kind = KINDS[m.group(1) if m else ty]
        if transform and "normalized_parallelism" in transform:
            kind = "Parallelism"
        elif transform:
            kind = "LowerStr"
        if kind == "Dialect":
            names = re.findall(r'display_name: "([^"]+)"', src)
            doc = "Configure the SQL dialect used by DataFusion's parser; supported values include: " + ", ".join(names) + "."
        d = default_text(default)
        out.append("    OptionSpec { key: %s, kind: .%s, optional: %s, default: %s, description: %s }" % (
            quote(key), kind, "true" if m else "false", ".None" if d is None else ".Some(%s)" % quote(d), quote(doc)))
    return out


def table(const, comment, items):
    return "/// %s\npub const %s: [OptionSpec; %d] = [\n%s\n]\n" % (comment, const, len(items), "\n".join(items))


groups = []
session = []
for section, struct in [("catalog", "CatalogOptions"), ("execution", "ExecutionOptions"), ("optimizer", "OptimizerOptions"),
                        ("explain", "ExplainOptions"), ("sql_parser", "SqlParserOptions"), ("format", "FormatOptions")]:
    groups.append((section, struct))
    session += rows(section + ".", struct, section)
session_groups = list(groups)

out = ["""// Generated by scripts/gen_config_table.py from DataFusion's config.rs. Do not edit.
//
// Descriptions and defaults are copied from Apache DataFusion, licensed under the Apache License 2.0.
namespace engine
"""]
out.append(table("SESSION_OPTIONS", "The `datafusion.*` options without that prefix, in DataFusion's order.", session))
out.append("/// The option groups: key, and the name that error messages use.\npub const SESSION_GROUPS: [(str, str); %d] = [\n%s\n]\n" % (
    len(session_groups), "\n".join("    (%s, %s)" % (quote(k), quote(s)) for k, s in session_groups)))
out.append(table("PARQUET_OPTIONS", "The `format.*` options of Parquet files.", rows("", "ParquetOptions", "")))
out.append(table("PARQUET_COLUMN_OPTIONS", "The `format.name::column` options of Parquet files.", rows("", "ParquetColumnOptions", "")))
out.append(table("CSV_OPTIONS", "The `format.*` options of CSV files.", rows("", "CsvOptions", "")))
out.append(table("JSON_OPTIONS", "The `format.*` options of JSON files.", rows("", "JsonOptions", "")))
out.append(table("ARROW_OPTIONS", "The `format.*` options of Arrow files.", rows("", "ArrowOptions", "")))
path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../pkg/engine/config_table.blood")
open(path, "w").write("\n".join(out))
print(len(session), "session options")
