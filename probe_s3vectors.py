"""S3 Vectors の書き込み直後の可視性と、不正なベクトルの扱いを確かめる。

DynamoDB 側は Backfilling の待ちや ItemCount の反映遅れがあるため、
S3 Vectors 側が同じ条件でどう振る舞うかを 1 本のプローブで確認する。
プローブは最後に削除するので、既存のインデックスに対して実行してよい。

    python probe_s3vectors.py --vector-bucket my-vector-bucket --index docs
"""

import argparse
import sys
import time

import boto3
from botocore.exceptions import ClientError

PROBE_KEY = "probe-readafterwrite"
BAD_DIM_KEY = "probe-baddim"


def unit_axis_vector(dimensions):
    """末尾だけ 1.0 の単位ベクトルを返す。既存データと重ならない方向を選ぶ。"""
    return [0.0] * (dimensions - 1) + [1.0]


def probe_read_after_write(client, bucket, index, dimensions):
    probe = unit_axis_vector(dimensions)
    started = time.perf_counter()
    client.put_vectors(
        vectorBucketName=bucket,
        indexName=index,
        vectors=[
            {
                "key": PROBE_KEY,
                "data": {"float32": probe},
                "metadata": {"tenant_id": "tenant-99", "doc_type": "probe", "chunk_text": "probe"},
            }
        ],
    )
    put_ms = (time.perf_counter() - started) * 1000

    started = time.perf_counter()
    got = client.get_vectors(vectorBucketName=bucket, indexName=index, keys=[PROBE_KEY], returnData=False)
    print(
        f"  PutVectors {put_ms:.0f}ms -> GetVectors {(time.perf_counter() - started) * 1000:.0f}ms "
        f": {[v['key'] for v in got['vectors']]}"
    )

    started = time.perf_counter()
    queried = client.query_vectors(
        vectorBucketName=bucket, indexName=index, queryVector={"float32": probe}, topK=1, returnDistance=True
    )
    top = queried["vectors"][0]
    print(
        f"  QueryVectors {(time.perf_counter() - started) * 1000:.0f}ms "
        f": top={top['key']} distance={top['distance']:.6f}"
    )


def probe_bad_dimension(client, bucket, index, dimensions):
    try:
        client.put_vectors(
            vectorBucketName=bucket,
            indexName=index,
            vectors=[{"key": BAD_DIM_KEY, "data": {"float32": [0.1] * (dimensions // 2)}}],
        )
        print("  受理されてしまった")
    except ClientError as error:
        info = error.response["Error"]
        print(f"  {info['Code']}: {info['Message']}")


def probe_delete(client, bucket, index):
    client.delete_vectors(vectorBucketName=bucket, indexName=index, keys=[PROBE_KEY])
    got = client.get_vectors(vectorBucketName=bucket, indexName=index, keys=[PROBE_KEY], returnData=False)
    remaining = [v["key"] for v in got["vectors"]]
    print(f"  DeleteVectors 直後の GetVectors: {remaining or '（消えている）'}")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vector-bucket", required=True)
    parser.add_argument("--index", required=True)
    parser.add_argument("--dimensions", type=int, default=1024)
    parser.add_argument("--region")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    client = boto3.session.Session(region_name=args.region).client("s3vectors")

    print("=== 1. PUT 直後に読めるか ===")
    probe_read_after_write(client, args.vector_bucket, args.index, args.dimensions)
    print("=== 2. 次元数が違うベクトルは弾かれるか ===")
    probe_bad_dimension(client, args.vector_bucket, args.index, args.dimensions)
    print("=== 3. 後片付け ===")
    probe_delete(client, args.vector_bucket, args.index)
    return 0


if __name__ == "__main__":
    sys.exit(main())
