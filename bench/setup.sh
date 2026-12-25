#!/bin/sh
# Fetches the reference engines, pinned and checked by hash, and unpacks them outside the repo.
#
#   bench/setup.sh [DIR]    (default: $HOME/blood_sql_ref)
#
# DIR/df_site then holds DataFusion, pyarrow and numpy as Python packages, DIR/duckdb_cli/duckdb is DuckDB, and
# DIR/clickhouse/clickhouse is ClickHouse, whose `clickhouse local` needs no server.
# Wheels are for Python 3.10 on Linux aarch64; change the table below for others.
set -eu
dir=${1:-$HOME/blood_sql_ref}
site=$dir/df_site
mkdir -p "$site" "$dir/wheels"

fetch() { # URL SHA256 FILE
    [ -f "$3" ] || curl -sfL -o "$3" "$1"
    echo "$2  $3" | sha256sum -c --quiet
}

while read -r sum url; do
    [ -n "$sum" ] || continue
    file=$dir/wheels/${url##*/}
    [ -f "$file.done" ] && continue
    fetch "$url" "$sum" "$file"
    python3 -I -m zipfile -e "$file" "$site"
    touch "$file.done"
done <<END
013e31f444d3570530dd1a21408262934b23a292ad92531b2d6a7a1e3942d3d2 https://files.pythonhosted.org/packages/c6/51/be6daa0d0fc51adacf5d77f31ab41da666f65a45e7b8d78875e4c21ecdab/datafusion-56.0.0-cp310-abi3-manylinux_2_28_aarch64.whl
bddd0c4f7630c2a3ddf6347c1bdaa79d97bcf6bd445f9e60c816b7d77c85a5ae https://files.pythonhosted.org/packages/42/34/e138b451fd3970a6eda4599f68ae3b2b32b661bc958de3239d54a0bf6575/pyarrow-25.0.1-cp310-cp310-manylinux_2_28_aarch64.whl
9acb47f6afd73f60dc1df93bb801b472f05ff42fa6c84167d25cb206be1fbf4a https://files.pythonhosted.org/packages/88/39/799be3f2f0f38cc727ee3b4f1445fe6d5e4133064ec2e4115069418a5bb6/cloudpickle-3.1.2-py3-none-any.whl
f0fa19c6845758ab08074a0cfa8b7aecb71c999ca73d62883bc25cc018c4e548 https://files.pythonhosted.org/packages/18/67/36e9267722cc04a6b9f15c7f3441c2363321a3ea07da7ae0c0707beb2a9c/typing_extensions-4.15.0-py3-none-any.whl
efd28d4e9cd7d7a8d39074a4d44c63eda73401580c5c76acda2ce969e0a38e83 https://files.pythonhosted.org/packages/eb/17/96a3acd228cec142fcb8723bd3cc39c2a474f7dcf0a5d16731980bcafa95/numpy-2.2.6-cp310-cp310-manylinux_2_17_aarch64.manylinux2014_aarch64.whl
END

if [ ! -x "$dir/duckdb_cli/duckdb" ]; then
    mkdir -p "$dir/duckdb_cli"
    fetch https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-cli-linux-arm64.tar.gz \
        84e37891fcc45c887e30220f51a4914995cd8174139e87f8efd311ac83c956a7 "$dir/duckdb_cli/duckdb.tgz"
    tar xzf "$dir/duckdb_cli/duckdb.tgz" -C "$dir/duckdb_cli" duckdb
fi
if [ ! -x "$dir/clickhouse/clickhouse" ]; then
    mkdir -p "$dir/clickhouse"
    fetch https://github.com/ClickHouse/ClickHouse/releases/download/v26.12.6.9-stable/clickhouse-common-static-26.12.6.9-arm64.tgz \
        9d708ab25c2aadf6af5cafbe5c85f6eee3abc69ed384964463bfd3964ca006dc "$dir/clickhouse/clickhouse.tgz"
    tar xzf "$dir/clickhouse/clickhouse.tgz" -C "$dir/clickhouse" --strip-components=3 --no-same-owner clickhouse-common-static-26.12.6.9/usr/bin/clickhouse
    rm "$dir/clickhouse/clickhouse.tgz"
fi
python3 -I -c "
import sys; sys.path.insert(0, '$site')
import datafusion, pyarrow, numpy
print('DataFusion', datafusion.__version__, '| pyarrow', pyarrow.__version__, '| numpy', numpy.__version__)"
"$dir/duckdb_cli/duckdb" -version 2>/dev/null
"$dir/clickhouse/clickhouse" local --version
