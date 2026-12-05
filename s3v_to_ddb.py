"""S3 Vectors のベクトルインデックスを DynamoDB のベクトルインデックスへ移行する。

ListVectors で S3 Vectors 側を全件読み出し、DynamoDB のテーブル項目へ変換して
BatchWriteItem で書き込む。ベクトルインデックスは CreateTable の VectorIndexes で
同時に作成する（--create-table 指定時）。

    python s3v_to_ddb.py \
        --vector-bucket my-vector-bucket \
        --source-index docs \
        --table Documents \
        --target-index DocsVectorIndex \
        --create-table \
        --hash-key tenant_id \
        --inline-filter doc_type \
        --segments 4
"""

import argparse
import concurrent.futures
import contextlib
import itertools
import json
import math
import queue
import sys
import time

import boto3
from botocore.config import Config

#: BatchWriteItem が 1 リクエストで受け付ける項目数の上限
BATCH_SIZE = 25

#: ListVectors が 1 ページで返せるベクトル数の上限
LIST_PAGE_SIZE = 1000

#: スキャン結果を貯めるキューの上限。書き込みが追いつかないときにスキャン側を
#: 待たせて、メモリが際限なく膨らむのを防ぐ
SCAN_BUFFER_SIZE = 5_000

#: SearchSchema の型推論に使うサンプル件数
SAMPLE_SIZE = 200

#: INLINE_FILTER の上限（1 ベクトルインデックスあたり）
MAX_INLINE_FILTERS = 18

#: ListVectors のパラレルセグメント数の上限
MAX_SEGMENTS = 16

#: S3 Vectors の distanceMetric と DynamoDB の DistanceFunction の対応
DISTANCE_MAP = {
    "cosine": "COSINE",
    "euclidean": "EUCLIDEAN",
}


def number(value):
    """float / int を DynamoDB の N 属性値（文字列）へ変換する。

    S3 Vectors のベクトルは float32 なので有効数字 9 桁あれば往復で情報を失わない。
    DynamoDB の N は指数表記を受け付けるが、大文字の E に正規化しておく。
    """
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    number_value = float(value)
    # NaN / Inf をそのまま .9g にかけると "NAN" / "INF" という不正な N になり、
    # 書き込み時まで気付けないのでここで落とす
    if not math.isfinite(number_value):
        raise ValueError(f"N 属性に変換できない数値です: {value!r}")
    return format(number_value, ".9g").upper()


def to_attribute(value):
    """S3 Vectors のメタデータ値を DynamoDB の AttributeValue へ変換する。"""
    # bool は int のサブクラスなので必ず先に判定する
    if isinstance(value, bool):
        return {"BOOL": value}
    if value is None:
        return {"NULL": True}
    if isinstance(value, (int, float)):
        return {"N": number(value)}
    if isinstance(value, str):
        return {"S": value}
    if isinstance(value, list):
        return {"L": [to_attribute(v) for v in value]}
    if isinstance(value, dict):
        return {"M": {k: to_attribute(v) for k, v in value.items()}}
    raise TypeError(f"変換できないメタデータ型です: {type(value)!r}")


def attribute_type(value):
    """メタデータ値から DynamoDB の AttributeDefinitions 用の型を求める。

    SearchSchema（HASH / INLINE_FILTER）に指定する属性は GSI のキー属性と同じく
    AttributeDefinitions への宣言が必要で、S / N のいずれかでなければならない。
    """
    if isinstance(value, bool):
        raise ValueError("BOOL 型のメタデータは SearchSchema に指定できません")
    if isinstance(value, (int, float)):
        return "N"
    if isinstance(value, str):
        return "S"
    raise ValueError(f"SearchSchema に指定できない型です: {type(value)!r}")


def describe_source(s3vectors, bucket, index):
    """移行元のベクトルインデックス定義を取得する。"""
    index_def = s3vectors.get_index(vectorBucketName=bucket, indexName=index)["index"]
    metric = index_def["distanceMetric"]
    if metric not in DISTANCE_MAP:
        raise SystemExit(f"未知の distanceMetric です: {metric}")
    non_filterable = index_def.get("metadataConfiguration", {}).get("nonFilterableMetadataKeys", [])
    return {
        "dimension": index_def["dimension"],
        "distance_function": DISTANCE_MAP[metric],
        "non_filterable_keys": non_filterable,
    }


def sample_source_metadata(s3vectors, bucket, index, size=SAMPLE_SIZE):
    """型推論のために先頭ページのメタデータだけを読む。

    テーブル作成前にベクトル本体まで読むと、インデックスが ACTIVE になるまでの
    数分間ずっとメモリに貯め込むことになるので、ここでは returnData を落とす。
    """
    response = s3vectors.list_vectors(
        vectorBucketName=bucket,
        indexName=index,
        returnMetadata=True,
        maxResults=min(size, LIST_PAGE_SIZE),
    )
    return [v.get("metadata") or {} for v in response["vectors"]]


def resolve_schema_types(samples, names):
    """SearchSchema に使う属性の型を、サンプル全体から決める。

    先頭 1 件だけで決めると、後続で型が混ざっていたときに移行の途中で
    書き込みが失敗する。サンプル内で型が割れていたらここで止める。
    """
    types = {}
    for name in names:
        found = {attribute_type(s[name]) for s in samples if name in s}
        if not found:
            raise SystemExit(f"サンプル {len(samples)} 件のメタデータに存在しないキーです: {name}")
        if len(found) > 1:
            raise SystemExit(f"メタデータ {name} の型がサンプル内で揃っていません: {sorted(found)}")
        types[name] = found.pop()
    return types


def iter_source_vectors(s3vectors, bucket, index, segment_count):
    """ListVectors をパラレルセグメントで走査してベクトルを順次返す。

    セグメントごとに別スレッドでページングし、取得できたものから yield する。
    キューは有限長なので、書き込みが追いつかない間はスキャン側が待つ。
    """
    buffer = queue.Queue(maxsize=SCAN_BUFFER_SIZE)

    def scan(segment_index):
        token = None
        while True:
            params = {
                "vectorBucketName": bucket,
                "indexName": index,
                "returnData": True,
                "returnMetadata": True,
                "maxResults": LIST_PAGE_SIZE,
            }
            if segment_count > 1:
                params["segmentCount"] = segment_count
                params["segmentIndex"] = segment_index
            if token:
                params["nextToken"] = token
            response = s3vectors.list_vectors(**params)
            for vector in response["vectors"]:
                buffer.put(vector)
            token = response.get("nextToken")
            if not token:
                return

    with concurrent.futures.ThreadPoolExecutor(max_workers=segment_count) as pool:
        futures = [pool.submit(scan, i) for i in range(segment_count)]
        try:
            while True:
                try:
                    yield buffer.get(timeout=0.2)
                except queue.Empty:
                    # 全セグメントが終わっていて、かつキューが空なら走査完了
                    if all(future.done() for future in futures):
                        break
            for future in futures:
                future.result()  # 例外があればここで送出する
        finally:
            # 途中で打ち切られた場合、キューを空けないとスキャン側が put で
            # ブロックしたままになり ThreadPoolExecutor を抜けられない
            while not all(future.done() for future in futures):
                with contextlib.suppress(queue.Empty):
                    buffer.get(timeout=0.2)


def build_item(vector, args, dimension):
    """S3 Vectors の 1 ベクトルを DynamoDB の項目へ変換する。

    フィルタ可能メタデータも非フィルタメタデータも、DynamoDB では区別なく
    項目の属性として同居させられる。
    """
    metadata = vector.get("metadata") or {}

    reserved = {args.key_attribute, args.vector_attribute}
    if args.metadata_json_attribute:
        reserved.add(args.metadata_json_attribute)
    collisions = sorted(reserved & set(metadata))
    if collisions:
        # 黙って上書きすると主キーやベクトル属性が壊れるので止める
        raise SystemExit(f"メタデータのキーが属性名と衝突しています: {collisions}（key={vector['key']}）")

    values = vector["data"]["float32"]
    if len(values) != dimension:
        raise SystemExit(f"次元数がインデックス定義と違います: key={vector['key']} {len(values)} != {dimension}")

    item = {
        args.key_attribute: {"S": vector["key"]},
        args.vector_attribute: {"L": [{"N": number(v)} for v in values]},
    }
    for name, value in metadata.items():
        item[name] = to_attribute(value)
    if args.metadata_json_attribute:
        # 元のメタデータを丸ごと保全しておくと切り戻しが楽になる
        item[args.metadata_json_attribute] = {"S": json.dumps(metadata, ensure_ascii=False)}
    return item


def create_target_table(dynamodb, args, source, schema_types):
    """ベクトルインデックス付きのテーブルを作成する。"""
    # SearchSchema に指定した属性は GSI のキー属性と同じく AttributeDefinitions への
    # 宣言が必要。同じ属性を二重に宣言すると弾かれるので名前で寄せる
    attribute_types = {args.key_attribute: "S"}
    attribute_types.update(schema_types)
    attribute_definitions = [
        {"AttributeName": name, "AttributeType": value_type} for name, value_type in attribute_types.items()
    ]

    search_schema = []
    if args.hash_key:
        search_schema.append({"AttributeName": args.hash_key, "SearchSchemaElementType": "HASH"})
    for name in dict.fromkeys(args.inline_filter):
        search_schema.append({"AttributeName": name, "SearchSchemaElementType": "INLINE_FILTER"})

    vector_index = {
        "IndexName": args.target_index,
        "VectorAttribute": {"AttributeName": args.vector_attribute},
        "Dimensions": source["dimension"],
        "DistanceFunction": args.distance_function or source["distance_function"],
        "Projection": {"ProjectionType": args.projection},
    }
    if search_schema:
        vector_index["SearchSchema"] = search_schema

    print(f"[create-table] {args.table} / {args.target_index}")
    print(json.dumps(vector_index, ensure_ascii=False, indent=2))
    dynamodb.create_table(
        TableName=args.table,
        AttributeDefinitions=attribute_definitions,
        KeySchema=[{"AttributeName": args.key_attribute, "KeyType": "HASH"}],
        # ベクトルインデックスはオンデマンドキャパシティモードのテーブルのみサポート
        BillingMode="PAY_PER_REQUEST",
        VectorIndexes=[vector_index],
    )


def wait_vector_index_ready(dynamodb, table, index_name, interval=10, timeout=3600):
    """ベクトルインデックスが ACTIVE かつバックフィル完了になるまで待つ。

    テーブルの waiter は TableStatus しか見ないため、ベクトルインデックスの
    IndexStatus / Backfilling は自前でポーリングする必要がある。
    """
    deadline = time.monotonic() + timeout
    while True:
        description = dynamodb.describe_table(TableName=table)["Table"]
        indexes = {i["IndexName"]: i for i in description.get("VectorIndexes", [])}
        index = indexes.get(index_name)
        if index is None:
            raise SystemExit(f"ベクトルインデックスが見つかりません: {index_name}")
        status = index["IndexStatus"]
        # CreateTable で同時に作った場合 Backfilling は返らない（boto3 ではキーごと欠ける）
        backfilling = index.get("Backfilling", False)
        print(f"[wait] IndexStatus={status} Backfilling={backfilling}")
        if status == "ACTIVE" and not backfilling:
            return
        if status not in ("CREATING", "UPDATING", "ACTIVE"):
            raise SystemExit(f"ベクトルインデックスの状態が異常です: {status}")
        if time.monotonic() > deadline:
            raise SystemExit(f"ベクトルインデックスが {timeout} 秒以内に準備完了になりませんでした")
        time.sleep(interval)


def batch_write(dynamodb, table, items, max_attempts=5):
    """BatchWriteItem で書き込み、UnprocessedItems を指数バックオフで再送する。

    再送しきれなかった件数を返す。
    """
    request_items = {table: [{"PutRequest": {"Item": item}} for item in items]}
    for attempt in range(max_attempts):
        response = dynamodb.batch_write_item(RequestItems=request_items)
        unprocessed = response.get("UnprocessedItems") or {}
        if not unprocessed.get(table):
            return 0
        request_items = unprocessed
        time.sleep(2**attempt)
    return len(request_items[table])


def chunked(iterable, size):
    iterator = iter(iterable)
    while chunk := list(itertools.islice(iterator, size)):
        yield chunk


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vector-bucket", required=True, help="移行元のベクトルバケット名")
    parser.add_argument("--source-index", required=True, help="移行元のベクトルインデックス名")
    parser.add_argument("--table", required=True, help="移行先の DynamoDB テーブル名")
    parser.add_argument("--target-index", required=True, help="移行先のベクトルインデックス名")
    parser.add_argument("--region", help="対象リージョン（未指定なら環境設定に従う）")
    parser.add_argument(
        "--key-attribute",
        default="VectorKey",
        help="S3 Vectors の key を格納するパーティションキー属性名（既定: VectorKey）",
    )
    parser.add_argument(
        "--vector-attribute",
        default="Embedding",
        help="ベクトルを格納する属性名（既定: Embedding）",
    )
    parser.add_argument(
        "--hash-key",
        help="ベクトルインデックスの HASH に割り当てるメタデータキー（1 つまで）",
    )
    parser.add_argument(
        "--inline-filter",
        action="append",
        default=[],
        help=f"INLINE_FILTER に割り当てるメタデータキー（複数指定可・最大 {MAX_INLINE_FILTERS}）",
    )
    parser.add_argument(
        "--projection",
        default="ALL",
        choices=["ALL", "KEYS_ONLY"],
        help="ベクトルインデックスの Projection（既定: ALL）",
    )
    parser.add_argument(
        "--distance-function",
        choices=sorted(set(DISTANCE_MAP.values()) | {"DOT_PRODUCT"}),
        help="距離関数を移行元から変更する場合に指定する",
    )
    parser.add_argument(
        "--metadata-json-attribute",
        help="元メタデータを JSON 文字列として退避する属性名（任意）",
    )
    parser.add_argument(
        "--segments",
        type=int,
        default=4,
        help=f"ListVectors の並列セグメント数（最大 {MAX_SEGMENTS}）",
    )
    parser.add_argument("--create-table", action="store_true", help="テーブルを新規作成する")
    parser.add_argument("--dry-run", action="store_true", help="書き込まずに変換結果だけ表示する")
    return parser.parse_args(argv)


def validate_args(args):
    """AWS を呼ぶ前に落とせる指定ミスを弾く。"""
    if len(args.inline_filter) > MAX_INLINE_FILTERS:
        raise SystemExit(f"INLINE_FILTER はベクトルインデックスあたり {MAX_INLINE_FILTERS} 個までです")
    if not 1 <= args.segments <= MAX_SEGMENTS:
        raise SystemExit(f"--segments は 1〜{MAX_SEGMENTS} で指定してください")
    if args.hash_key and args.hash_key in args.inline_filter:
        raise SystemExit(f"--hash-key と --inline-filter が同じ属性です: {args.hash_key}")

    reserved = {args.key_attribute, args.vector_attribute}
    if args.metadata_json_attribute:
        reserved.add(args.metadata_json_attribute)
    if len(reserved) != 2 + bool(args.metadata_json_attribute):
        raise SystemExit("--key-attribute / --vector-attribute / --metadata-json-attribute が重複しています")
    schema_names = ([args.hash_key] if args.hash_key else []) + args.inline_filter
    overlap = sorted(reserved & set(schema_names))
    if overlap:
        raise SystemExit(f"SearchSchema の属性名が予約属性と衝突しています: {overlap}")


def main(argv=None):
    args = parse_args(argv)
    validate_args(args)

    session = boto3.session.Session(region_name=args.region)
    # 大量書き込みでのスロットリングに備えてリトライを厚めにする
    config = Config(retries={"max_attempts": 10, "mode": "adaptive"})
    s3vectors = session.client("s3vectors", config=config)
    dynamodb = session.client("dynamodb", config=config)

    source = describe_source(s3vectors, args.vector_bucket, args.source_index)
    print(f"[source] {json.dumps(source, ensure_ascii=False)}")

    schema_names = ([args.hash_key] if args.hash_key else []) + list(dict.fromkeys(args.inline_filter))
    schema_types = {}
    if schema_names:
        samples = sample_source_metadata(s3vectors, args.vector_bucket, args.source_index)
        if not samples:
            raise SystemExit("移行元にベクトルが 1 件もありません")
        schema_types = resolve_schema_types(samples, schema_names)
        print(f"[schema] {json.dumps(schema_types, ensure_ascii=False)}")

    if args.create_table:
        if args.dry_run:
            print("[dry-run] --create-table はスキップします")
        else:
            create_target_table(dynamodb, args, source, schema_types)
            wait_vector_index_ready(dynamodb, args.table, args.target_index)

    # テーブルが使えるようになってから全件走査を始める。先に走らせると、
    # インデックスが ACTIVE になるまでの間ずっとメモリに貯め込むことになる
    vectors = iter_source_vectors(s3vectors, args.vector_bucket, args.source_index, args.segments)

    written = 0
    skipped = 0
    failed = 0
    for chunk in chunked(vectors, BATCH_SIZE):
        items = []
        for vector in chunk:
            item = build_item(vector, args, source["dimension"])
            # HASH 属性が欠けた項目はベクトルインデックスから静かに脱落するため弾いておく
            if args.hash_key and args.hash_key not in item:
                skipped += 1
                continue
            items.append(item)
        if not items:
            continue
        if args.dry_run:
            print(json.dumps(items[0], ensure_ascii=False)[:500])
            written += len(items)
            continue
        failed_in_chunk = batch_write(dynamodb, args.table, items)
        failed += failed_in_chunk
        written += len(items) - failed_in_chunk
        if written % (BATCH_SIZE * 40) == 0:
            print(f"[progress] written={written} skipped={skipped} failed={failed}")

    print(f"[done] written={written} skipped={skipped} failed={failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
