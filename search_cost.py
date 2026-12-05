"""DynamoDB SearchVectors と S3 Vectors QueryVectors を同じクエリで叩き、
レイテンシと課金対象バイト数を実測する。

DynamoDB は ReturnConsumedCapacity=INDEXES を付けると
ConsumedCapacity.VectorSearchRequestBytes に課金対象バイト数がそのまま返ってくる。
S3 Vectors 側は同等の値が API から返らないため、レイテンシのみを比較対象とする。

    python search_cost.py \
        --table Documents --index DocsVectorIndex \
        --vector-bucket my-vector-bucket --source-index docs \
        --query-vector-file query-vector.json \
        --top-k 10 --iterations 20 \
        --search-condition-expression "tenant_id = :t" \
        --expression-attribute-values '{":t": {"S": "acme"}}'

ベクトルインデックスに HASH を定義している場合、SearchVectors は
--search-condition-expression でその値を渡すことを必須で要求する。
"""

import argparse
import json
import math
import statistics
import sys
import time

import boto3

#: us-east-1 の DynamoDB ベクトル検索単価（USD / GB）
DDB_SEARCH_USD_PER_GB = 0.002

#: DynamoDB は 1 検索あたり 1KB を最低課金単位とする
DDB_SEARCH_MIN_BYTES = 1024

#: S3 Vectors の QueryVectors が 1 ページで返す件数の上限
S3V_PAGE_SIZE = 100

GIB = 1024**3


def percentile(values, ratio):
    """nearest-rank 方式の分位点を返す。"""
    if not values:
        raise ValueError("空の系列からは分位点を求められません")
    ordered = sorted(values)
    rank = max(1, math.ceil(ratio * len(ordered)))
    return ordered[rank - 1]


def load_query_vector(path):
    with open(path, encoding="utf-8") as handle:
        payload = json.load(handle)
    # Bedrock の InvokeModel レスポンスをそのまま渡せるようにしておく
    values = payload["embedding"] if isinstance(payload, dict) and "embedding" in payload else payload
    vector = [float(v) for v in values]
    if not vector:
        raise SystemExit(f"クエリベクトルが空です: {path}")
    if not all(math.isfinite(v) for v in vector):
        raise SystemExit(f"クエリベクトルに NaN / Inf が含まれています: {path}")
    return vector


def run_dynamodb(client, args, vector):
    """SearchVectors を繰り返し実行し、レイテンシと課金バイト数を集計する。"""
    params = {
        "TableName": args.table,
        "IndexName": args.index,
        "SearchVector": [{"N": format(v, ".9g").upper()} for v in vector],
        "TopK": args.top_k,
        "ReturnConsumedCapacity": "INDEXES",
    }
    if args.search_condition_expression:
        params["SearchConditionExpression"] = args.search_condition_expression
    if args.expression_attribute_values:
        params["ExpressionAttributeValues"] = json.loads(args.expression_attribute_values)
    if args.projection_expression:
        params["ProjectionExpression"] = args.projection_expression

    latencies = []
    request_bytes = []
    top_keys = []
    for _ in range(args.iterations):
        started = time.perf_counter()
        response = client.search_vectors(**params)
        latencies.append((time.perf_counter() - started) * 1000)
        consumed = response.get("ConsumedCapacity") or {}
        if "VectorSearchRequestBytes" not in consumed:
            # 0 で埋めると最低課金 1KB として集計され、実測値のように見えてしまう
            raise SystemExit(
                "ConsumedCapacity.VectorSearchRequestBytes が返りませんでした。"
                "ReturnConsumedCapacity の指定と SDK のバージョンを確認してください"
            )
        request_bytes.append(float(consumed["VectorSearchRequestBytes"]))
        top_keys.append(
            [(r["Item"].get(args.key_attribute, {}).get("S"), r["Score"]) for r in response["SearchResults"][:3]]
        )
    return {"latencies": latencies, "request_bytes": request_bytes, "top": top_keys[-1]}


def run_s3vectors(client, args, vector):
    """QueryVectors を繰り返し実行し、レイテンシを集計する。"""
    params = {
        "vectorBucketName": args.vector_bucket,
        "indexName": args.source_index,
        "queryVector": {"float32": [float(v) for v in vector]},
        "topK": args.top_k,
        "returnDistance": True,
        "returnMetadata": False,
    }
    if args.filter:
        params["filter"] = json.loads(args.filter)

    latencies = []
    top_keys = []
    for _ in range(args.iterations):
        started = time.perf_counter()
        response = client.query_vectors(**params)
        latencies.append((time.perf_counter() - started) * 1000)
        top_keys.append([(v["key"], v.get("distance")) for v in response["vectors"][:3]])
    return {"latencies": latencies, "top": top_keys[-1]}


def report_latency(label, latencies):
    print(
        f"{label}: n={len(latencies)} "
        f"min={min(latencies):.1f}ms "
        f"p50={percentile(latencies, 0.5):.1f}ms "
        f"p90={percentile(latencies, 0.9):.1f}ms "
        f"max={max(latencies):.1f}ms "
        f"mean={statistics.fmean(latencies):.1f}ms"
    )


def report_ddb_cost(request_bytes):
    """VectorSearchRequestBytes から 100 万クエリあたりの検索料金を試算する。"""
    billable = [max(b, DDB_SEARCH_MIN_BYTES) for b in request_bytes]
    mean_bytes = statistics.fmean(billable)
    usd_per_million = mean_bytes * 1_000_000 / GIB * DDB_SEARCH_USD_PER_GB
    print(
        f"dynamodb cost : mean VectorSearchRequestBytes={mean_bytes:,.0f} "
        f"(p90={percentile(billable, 0.9):,.0f}) "
        f"-> ${usd_per_million:.4f} / 100 万クエリ（us-east-1 の検索料金のみ）"
    )


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query-vector-file", required=True, help="クエリベクトルの JSON ファイル")
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--region")
    parser.add_argument("--table", help="DynamoDB テーブル名（指定時のみ計測）")
    parser.add_argument("--index", help="DynamoDB のベクトルインデックス名")
    parser.add_argument(
        "--key-attribute",
        default="VectorKey",
        help="検索結果の識別に使う属性名（既定: VectorKey）",
    )
    parser.add_argument("--search-condition-expression")
    parser.add_argument("--expression-attribute-values", help="JSON 文字列")
    parser.add_argument("--projection-expression")
    parser.add_argument("--vector-bucket", help="S3 Vectors のベクトルバケット名（指定時のみ計測）")
    parser.add_argument("--source-index", help="S3 Vectors のベクトルインデックス名")
    parser.add_argument("--filter", help="S3 Vectors のメタデータフィルタ（JSON 文字列）")
    return parser.parse_args(argv)


def validate_args(args):
    if not (args.table or args.vector_bucket):
        raise SystemExit("--table か --vector-bucket のいずれかを指定してください")
    if args.table and not args.index:
        raise SystemExit("--table を指定する場合は --index も必要です")
    if args.vector_bucket and not args.source_index:
        raise SystemExit("--vector-bucket を指定する場合は --source-index も必要です")
    if args.iterations < 1:
        raise SystemExit("--iterations は 1 以上で指定してください")
    if not 1 <= args.top_k <= 100:
        # DynamoDB 側の上限に合わせる。S3 Vectors 単体なら 10,000 まで指定できるが、
        # 1 ページ 100 件なので比較用途では 100 までに揃える
        raise SystemExit(f"--top-k は 1〜{S3V_PAGE_SIZE} で指定してください")
    for name, raw in (
        ("--expression-attribute-values", args.expression_attribute_values),
        ("--filter", args.filter),
    ):
        if raw:
            try:
                json.loads(raw)
            except json.JSONDecodeError as error:
                raise SystemExit(f"{name} が JSON として不正です: {error}") from error


def main(argv=None):
    args = parse_args(argv)
    validate_args(args)

    vector = load_query_vector(args.query_vector_file)
    print(f"[query] dimensions={len(vector)} topK={args.top_k} iterations={args.iterations}")
    session = boto3.session.Session(region_name=args.region)

    if args.table:
        result = run_dynamodb(session.client("dynamodb"), args, vector)
        report_latency("dynamodb      ", result["latencies"])
        report_ddb_cost(result["request_bytes"])
        print(f"dynamodb top3 : {result['top']}")

    if args.vector_bucket:
        result = run_s3vectors(session.client("s3vectors"), args, vector)
        report_latency("s3vectors     ", result["latencies"])
        print(f"s3vectors top3: {result['top']}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
