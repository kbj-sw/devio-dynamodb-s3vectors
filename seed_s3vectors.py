"""移行元となる S3 Vectors のベクトルインデックスを作成し、検証用ベクトルを投入する。

s3v_to_ddb.py / search_cost.py を動かすための移行元を用意するスクリプト。
埋め込みモデルは呼ばず、正規化した擬似乱数ベクトルを決定論的に生成する。
検索の意味的な妥当性は検証できないが、移行の挙動・課金対象バイト数・
レイテンシの実測にはこれで足りる。

    python seed_s3vectors.py --vector-bucket my-vector-bucket --index docs --vectors 20000
"""

import argparse
import math
import random
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

#: PutVectors が 1 リクエストで受け付けるベクトル数の上限は 500 だが、
#: 1024 次元を JSON で送るとペイロード 20MiB 上限に近づくため控えめにする
PUT_BATCH = 200

TENANTS = [f"tenant-{i:02d}" for i in range(20)]
DOC_TYPES = ["manual", "faq", "release-note", "runbook", "policy"]


def unit_vector(rng, dimensions):
    """正規化した擬似乱数ベクトルを 1 本返す。"""
    values = [rng.gauss(0.0, 1.0) for _ in range(dimensions)]
    norm = math.sqrt(sum(v * v for v in values)) or 1.0
    return [v / norm for v in values]


def build_vectors(rng, start, count, dimensions):
    vectors = []
    for i in range(start, start + count):
        vectors.append(
            {
                "key": f"doc-{i:06d}",
                "data": {"float32": unit_vector(rng, dimensions)},
                "metadata": {
                    "tenant_id": TENANTS[i % len(TENANTS)],
                    "doc_type": DOC_TYPES[i % len(DOC_TYPES)],
                    "chunk_text": f"chunk {i} の本文サンプル。" * 8,
                },
            }
        )
    return vectors


def ensure_bucket_and_index(client, args):
    try:
        client.create_vector_bucket(vectorBucketName=args.vector_bucket)
        print(f"[bucket] created {args.vector_bucket}")
    except ClientError as error:
        if error.response["Error"]["Code"] != "ConflictException":
            raise
        print(f"[bucket] already exists {args.vector_bucket}")

    try:
        client.create_index(
            vectorBucketName=args.vector_bucket,
            indexName=args.index,
            dataType="float32",
            dimension=args.dimensions,
            distanceMetric=args.distance_metric,
            metadataConfiguration={"nonFilterableMetadataKeys": ["chunk_text"]},
        )
        print(f"[index] created {args.index}")
    except ClientError as error:
        if error.response["Error"]["Code"] != "ConflictException":
            raise
        print(f"[index] already exists {args.index}")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vector-bucket", required=True)
    parser.add_argument("--index", required=True)
    parser.add_argument("--vectors", type=int, default=20_000)
    parser.add_argument("--dimensions", type=int, default=1024)
    parser.add_argument("--distance-metric", default="cosine", choices=["cosine", "euclidean"])
    parser.add_argument("--region")
    parser.add_argument("--seed", type=int, default=20260813)
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    config = Config(retries={"max_attempts": 10, "mode": "adaptive"})
    client = boto3.session.Session(region_name=args.region).client("s3vectors", config=config)

    ensure_bucket_and_index(client, args)

    rng = random.Random(args.seed)
    written = 0
    while written < args.vectors:
        count = min(PUT_BATCH, args.vectors - written)
        client.put_vectors(
            vectorBucketName=args.vector_bucket,
            indexName=args.index,
            vectors=build_vectors(rng, written, count, args.dimensions),
        )
        written += count
        if written % 2_000 == 0:
            print(f"[progress] put={written}")

    print(f"[done] put={written}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
