"""DynamoDB ベクトルインデックスと S3 Vectors の月額コストを同じ前提で並べて試算する。

単価は us-east-1（2026 年 8 月時点）の公開価格をハードコードしている。
実際の見積もりは AWS Pricing Calculator と各料金ページで必ず確認すること。

    python cost_model.py --vectors 5000000 --dimensions 1024 \
        --writes-per-month 500000 --queries-per-month 3000000 \
        --ddb-search-bytes 120000
"""

import argparse
import sys

GIB = 1024**3
TIB = 1024**4
KIB = 1024

# --- DynamoDB（us-east-1, オンデマンド） -------------------------------------
DDB_VECTOR_WRITE_USD_PER_GB = 0.52
DDB_VECTOR_SEARCH_USD_PER_GB = 0.002
DDB_VECTOR_STORAGE_USD_PER_GB_MONTH = 0.25
DDB_TABLE_STORAGE_USD_PER_GB_MONTH = 0.25
DDB_WRU_USD_PER_MILLION = 0.625
#: ベクトルインデックスへの書き込み・検索はいずれも 1KB を最低課金単位とする
DDB_MIN_BILLABLE_BYTES = 1 * KIB
#: DynamoDB の N 型は可変長。1024 次元のベクトルで実体テーブル側が約 5KB という
#: 公式チュートリアルの記載から、1 要素あたり 5 バイトを既定値とする
DDB_NUMBER_BYTES = 5

# --- S3 Vectors（us-east-1） -------------------------------------------------
S3V_STORAGE_USD_PER_GB_MONTH = 0.06
S3V_PUT_USD_PER_GB = 0.20
#: PUT は 1 リクエストあたり 128KB が最低課金単位
S3V_PUT_MIN_BYTES = 128 * KIB
#: PutVectors 1 回で送れるベクトル数の上限
S3V_MAX_VECTORS_PER_PUT = 500
S3V_QUERY_USD_PER_MILLION = 2.50
S3V_RETURNED_USD_PER_GB = 0.01
#: クエリ 1 回あたり 512KB までの返却データは課金対象外
S3V_RETURNED_FREE_BYTES = 512 * KIB
#: 結果 1 件あたりの最低課金バイト数
S3V_RETURNED_MIN_BYTES_PER_RESULT = 256
#: 「data processed」のティア（インデックス内のベクトル本数で段階的に適用される前提）
S3V_PROCESSED_TIERS = [
    (100_000, 0.004),
    (10_000_000, 0.002),
    (float("inf"), 0.0004),
]


def s3v_processed_usd_per_query(vectors, bytes_per_vector, scan_ratio):
    """S3 Vectors のクエリ 1 回あたりの data processed 料金を求める。

    公開価格はインデックスサイズに応じた $/TB のティアとして提示されている。
    ここでは「1 クエリでインデックス全体のサイズ相当が処理される」という
    上限寄りの前提（scan_ratio=1.0）を置き、ベクトル本数でティアを段階適用している。
    実際の処理量は公開されていないため、scan_ratio を動かして感度を見ること。
    """
    remaining = vectors
    lower = 0
    total = 0.0
    for upper, usd_per_tib in S3V_PROCESSED_TIERS:
        if remaining <= 0:
            break
        in_tier = min(remaining, upper - lower)
        total += in_tier * bytes_per_vector / TIB * usd_per_tib
        remaining -= in_tier
        lower = upper
    return total * scan_ratio


def estimate_s3vectors(args):
    vector_bytes = 4 * args.dimensions
    logical_bytes = vector_bytes + args.metadata_bytes + args.key_bytes

    storage = args.vectors * logical_bytes / GIB * S3V_STORAGE_USD_PER_GB_MONTH

    # PUT は 1 リクエスト単位で課金されるので回数は切り上げる
    put_requests = -(-args.writes_per_month // args.vectors_per_put)
    billable_put_bytes = max(args.vectors_per_put * logical_bytes, S3V_PUT_MIN_BYTES)
    put = put_requests * billable_put_bytes / GIB * S3V_PUT_USD_PER_GB

    query_requests = args.queries_per_month * S3V_QUERY_USD_PER_MILLION / 1_000_000
    processed = args.queries_per_month * s3v_processed_usd_per_query(args.vectors, logical_bytes, args.s3v_scan_ratio)
    returned_bytes = max(
        args.top_k * max(args.result_bytes, S3V_RETURNED_MIN_BYTES_PER_RESULT) - S3V_RETURNED_FREE_BYTES,
        0,
    )
    returned = args.queries_per_month * returned_bytes / GIB * S3V_RETURNED_USD_PER_GB

    return {
        "ストレージ": storage,
        "PUT": put,
        "クエリ（リクエスト）": query_requests,
        "クエリ（data processed）": processed,
        "クエリ（data returned）": returned,
    }


def estimate_dynamodb(args):
    # ベクトルインデックス側は f32 固定長
    index_bytes = 4 * args.dimensions + args.metadata_bytes + args.key_bytes
    # 実体テーブル側は N 型の可変長表現になる
    table_bytes = DDB_NUMBER_BYTES * args.dimensions + args.metadata_bytes + args.key_bytes

    index_storage = args.vectors * index_bytes / GIB * DDB_VECTOR_STORAGE_USD_PER_GB_MONTH
    table_storage = args.vectors * table_bytes / GIB * DDB_TABLE_STORAGE_USD_PER_GB_MONTH

    index_write = args.writes_per_month * max(index_bytes, DDB_MIN_BILLABLE_BYTES) / GIB * DDB_VECTOR_WRITE_USD_PER_GB
    wru_per_write = -(-table_bytes // KIB)  # 1KB 単位で切り上げ
    table_write = args.writes_per_month * wru_per_write / 1_000_000 * DDB_WRU_USD_PER_MILLION

    search = (
        args.queries_per_month * max(args.ddb_search_bytes, DDB_MIN_BILLABLE_BYTES) / GIB * DDB_VECTOR_SEARCH_USD_PER_GB
    )

    return {
        "ベクトルインデックス ストレージ": index_storage,
        "ベクトルインデックス 書き込み": index_write,
        "ベクトル検索": search,
        "実体テーブル ストレージ": table_storage,
        "実体テーブル 書き込み（WRU）": table_write,
    }


def print_breakdown(title, breakdown):
    print(f"\n## {title}")
    for name, usd in breakdown.items():
        print(f"  {name:<34} ${usd:>12,.2f}")
    print(f"  {'合計':<34} ${sum(breakdown.values()):>12,.2f}")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vectors", type=int, default=1_000_000, help="格納するベクトル本数")
    parser.add_argument("--dimensions", type=int, default=1024, help="次元数")
    parser.add_argument("--metadata-bytes", type=int, default=512, help="1 ベクトルあたりのメタデータ/属性サイズ")
    parser.add_argument("--key-bytes", type=int, default=32, help="キーのサイズ")
    parser.add_argument("--writes-per-month", type=int, default=100_000, help="月あたりの書き込み本数")
    parser.add_argument("--queries-per-month", type=int, default=1_000_000, help="月あたりのクエリ数")
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--result-bytes", type=int, default=512, help="結果 1 件あたりの返却サイズ")
    parser.add_argument(
        "--vectors-per-put",
        type=int,
        default=500,
        help="S3 Vectors の PutVectors 1 回あたりのベクトル数（最大 500）",
    )
    parser.add_argument(
        "--s3v-scan-ratio",
        type=float,
        default=1.0,
        help=(
            "S3 Vectors のクエリ 1 回で処理されるデータ量をインデックスサイズ比で指定する。"
            "既定の 1.0 は上限寄りの前提なので、感度を見たいときに小さくする"
        ),
    )
    parser.add_argument(
        "--ddb-search-bytes",
        type=int,
        default=31_449,
        help=(
            "SearchVectors 1 回あたりの VectorSearchRequestBytes。"
            "既定値は公式チュートリアルの実測値なので、search_cost.py で必ず自分の"
            "インデックスに対して実測した値に置き換えること"
        ),
    )
    return parser.parse_args(argv)


def validate_args(args):
    """試算が意味をなさない入力を弾く。"""
    positive = {
        "--vectors": args.vectors,
        "--dimensions": args.dimensions,
        "--top-k": args.top_k,
        "--vectors-per-put": args.vectors_per_put,
    }
    for name, value in positive.items():
        if value < 1:
            raise SystemExit(f"{name} は 1 以上で指定してください")
    for name, value in {
        "--writes-per-month": args.writes_per_month,
        "--queries-per-month": args.queries_per_month,
        "--metadata-bytes": args.metadata_bytes,
        "--key-bytes": args.key_bytes,
        "--result-bytes": args.result_bytes,
        "--ddb-search-bytes": args.ddb_search_bytes,
    }.items():
        if value < 0:
            raise SystemExit(f"{name} は 0 以上で指定してください")
    if args.vectors_per_put > S3V_MAX_VECTORS_PER_PUT:
        raise SystemExit(f"--vectors-per-put は {S3V_MAX_VECTORS_PER_PUT} 以下で指定してください")
    if args.s3v_scan_ratio < 0:
        raise SystemExit("--s3v-scan-ratio は 0 以上で指定してください")


def main(argv=None):
    args = parse_args(argv)
    validate_args(args)
    print(
        f"[前提] vectors={args.vectors:,} dimensions={args.dimensions} "
        f"writes/month={args.writes_per_month:,} queries/month={args.queries_per_month:,} "
        f"topK={args.top_k} ddb_search_bytes={args.ddb_search_bytes:,}"
    )
    s3v = estimate_s3vectors(args)
    ddb = estimate_dynamodb(args)
    print_breakdown("S3 Vectors", s3v)
    print_breakdown("DynamoDB ベクトルインデックス", ddb)
    ratio = sum(ddb.values()) / sum(s3v.values()) if sum(s3v.values()) else float("inf")
    print(f"\nDynamoDB / S3 Vectors = {ratio:.2f} 倍")
    return 0


if __name__ == "__main__":
    sys.exit(main())
