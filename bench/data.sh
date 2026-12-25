#!/bin/sh
# Makes the benchmark data, outside the repo. Files that exist are kept.
#
#   bench/data.sh [SUITE...]    (default: tpch clickbench h2o micro)
#
# hits_10, which is not among them, fetches ten parts of ClickBench, about 10 million rows, for the suite clickbench_10;
# SF=10 bench/data.sh tpch makes the data of tpch_sf10.
#
# BENCH_DATA is the target (default $HOME/blood_sql_ref/bench_data), SF the TPC-H scale factor (default 1),
# THREADS and MEMORY what DuckDB may use (default 2 and 2GB). About 2.5 GB altogether. All of it is deterministic.
set -eu
# One of the heavy jobs of this machine: waits for its turn, and for memory.
[ -n "${BENCH_IN_SLOT:-}" ] || BENCH_IN_SLOT=1 exec "$(dirname "$0")/../scripts/heavy.sh" "$0" "$@"
ref=${BLOOD_SQL_REF:-$HOME/blood_sql_ref}
data=${BENCH_DATA:-$ref/bench_data}
sf=${SF:-1}
n=10000000
mkdir -p "$data"

duck() { AI_AGENT= nice -n 10 "$ref/duckdb_cli/duckdb" -batch -bail -c "set threads=${THREADS:-2}; set memory_limit='${MEMORY:-2GB}'; set temp_directory='$data/tmp'" -c "$1" > /dev/null; }

# parquet FILE QUERY: written under another name first, so that an interrupted run leaves no broken file.
parquet() {
    [ -f "$data/$1" ] && return
    echo "making $1"
    mkdir -p "$(dirname "$data/$1")"
    duck "${3:-} copy ($2) to '$data/$1.part' (format parquet, compression snappy)"
    mv "$data/$1.part" "$data/$1"
}

# A number in 0..K-1 that depends only on the row and the salt.
rnd() { echo "(hash(i, $2) % $1)::BIGINT"; }

tpch() {
    [ -f "$data/tpch_sf$sf/region.parquet" ] && return
    mkdir -p "$data/tpch_sf$sf"
    echo "making TPC-H, scale factor $sf"
    sql="install tpch; load tpch; call dbgen(sf=$sf);"
    for t in lineitem orders customer part partsupp supplier nation region; do
        sql="$sql copy $t to '$data/tpch_sf$sf/$t.parquet' (format parquet, compression snappy);"
    done
    duck "$sql"
}

# One of the 100 parts of ClickBench: about 1 million rows.
clickbench() {
    [ -f "$data/hits.parquet" ] && return
    echo "fetching hits.parquet"
    curl -sfL -o "$data/hits.parquet.part" \
        "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_${HITS_PART:-1}.parquet"
    mv "$data/hits.parquet.part" "$data/hits.parquet"
}

hits_10() {
    mkdir -p "$data/hits_10"
    for i in 0 1 2 3 4 5 6 7 8 9; do
        [ -f "$data/hits_10/hits_$i.parquet" ] && continue
        curl -sfL -o "$data/hits_10/part" "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_$i.parquet"
        mv "$data/hits_10/part" "$data/hits_10/hits_$i.parquet"
    done
}

# The db-benchmark tables with 1e7 rows, K = 100, no nulls and no order. The join keys overlap by 90%.
h2o() {
    parquet h2o/groupby.parquet "select format('id{:03d}', 1 + $(rnd 100 1)) id1, format('id{:03d}', 1 + $(rnd 100 2)) id2,
        format('id{:010d}', 1 + $(rnd 100000 3)) id3, 1 + $(rnd 100 4) id4, 1 + $(rnd 100 5) id5, 1 + $(rnd 100000 6) id6,
        1 + $(rnd 5 7) v1, 1 + $(rnd 15 8) v2, $(rnd 100000000 9) / 1e6 v3 from range($n) t(i)"
    # The left side draws keys from 1..m, the right side has each key of m/10+1..m/10+m once.
    parquet h2o/join_x.parquet "select id1, id2, id3, 'id' || id1 id4, 'id' || id2 id5, 'id' || id3 id6, v1 from
        (select i, 1 + $(rnd 10 1) id1, 1 + $(rnd 10000 2) id2, 1 + (i * 7368787) % $n id3, $(rnd 100000000 3) / 1e6 v1
         from range($n) t(i))"
    parquet h2o/join_small.parquet "select k id1, 'id' || k id4, $(rnd 100000000 4) / 1e6 v2 from
        (select i, 2 + (i * 7) % 10 k from range(10) t(i))"
    parquet h2o/join_medium.parquet "select 1 + $(rnd 11 5) id1, k id2, 'id' || id1 id4, 'id' || k id5, $(rnd 100000000 6) / 1e6 v2 from
        (select i, 1001 + (i * 7919) % 10000 k from range(10000) t(i))"
    parquet h2o/join_large.parquet "select 1 + $(rnd 11 7) id1, 1 + $(rnd 11000 8) id2, k id3, 'id' || id1 id4, 'id' || id2 id5,
        'id' || k id6, $(rnd 100000000 9) / 1e6 v2 from (select i, 1000001 + (i * 7919) % $n k from range($n) t(i))"
}

micro() {
    parquet micro/m.parquet "select i, $(rnd 1000000 1)::INTEGER r, $(rnd 10 2) g10, $(rnd 1000 3) g1k, $(rnd 1000000 4) g1m,
        format('group {}', $(rnd 10 2)) s10, format('group {:04d}', $(rnd 1000 3)) s1k, format('key{:08d}', $(rnd 1000000 4)) s1m,
        w[1 + $(rnd 16 5)] || ' ' || w[1 + $(rnd 16 6)] || ' ' || w[1 + $(rnd 16 7)] || ' ' || w[1 + $(rnd 16 8)] || ' '
            || $(rnd 100000 9) t,
        $(rnd 1000000000 10) / 1e6 f, ($(rnd 10000000 11) / 100)::DECIMAL(12, 2) dec, date '2020-01-01' + $(rnd 1500 12)::INTEGER d,
        case when $(rnd 10 13) = 0 then null else $(rnd 1000 14) end nk
        from range($n) t(i), (select ['apple','brown','cloud','delta','early','frost','green','house','inner','jolly','knife',
        'lemon','metal','night','ocean','pearl'] w)"
    # Half of m.g1m finds a partner.
    parquet micro/dim.parquet "select k, k % 100 cat, format('name {}', k % 5000) name from
        (select (i * 7919) % 1000000 * 2 k from range(1000000) t(i)) where k < 1000000"
}

[ $# -gt 0 ] || set -- tpch clickbench h2o micro
for s in "$@"; do "$s"; done
rm -rf "$data/tmp"
du -sh "$data"
