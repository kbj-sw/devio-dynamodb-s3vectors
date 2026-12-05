# dynamodb-s3vectors

DynamoDB のベクトルインデックスと Amazon S3 Vectors を比較・移行するためのスクリプト群。

## 前提

DynamoDB の `VectorIndexes` / `SearchVectors` は 2026 年 8 月 4 日のサービスモデル更新で
追加されたため、botocore 1.43.64 以降が必要。

```shell
$ pip install -r requirements.txt
$ python -c "import botocore; print(botocore.__version__)"
```

必要な IAM アクションは以下。`dynamodb:SearchVectors` は新規アクションなので、
既存の読み取り系ポリシーには含まれていない点に注意。

- `dynamodb:CreateTable` / `dynamodb:DescribeTable` / `dynamodb:BatchWriteItem` / `dynamodb:SearchVectors`
- `s3vectors:GetIndex` / `s3vectors:ListVectors` / `s3vectors:GetVectors` / `s3vectors:QueryVectors`

`ListVectors` で `returnData` または `returnMetadata` を `true` にする場合は
`s3vectors:ListVectors` に加えて `s3vectors:GetVectors` も必要。

## s3v_to_ddb.py

S3 Vectors のベクトルインデックスを DynamoDB のベクトルインデックスへ移行する。
`ListVectors` のパラレルセグメントで読み出し、`BatchWriteItem` で書き込む。

```shell
$ python s3v_to_ddb.py \
    --vector-bucket my-vector-bucket \
    --source-index docs \
    --table Documents \
    --target-index DocsVectorIndex \
    --create-table \
    --hash-key tenant_id \
    --inline-filter doc_type \
    --metadata-json-attribute RawMetadata \
    --segments 4
```

- `--hash-key` に指定したメタデータキーがベクトルインデックスの `HASH`（パーティションキー）になる
- `--inline-filter` は `INLINE_FILTER`（1 インデックスあたり最大 18）
- `--dry-run` で変換後の項目だけを確認できる
- `HASH` 属性を持たない項目はベクトルインデックスから静かに脱落するため、事前に弾いて件数を報告する

## search_cost.py

同じクエリベクトルを両サービスに投げて、レイテンシと課金対象バイト数を実測する。
DynamoDB は `ReturnConsumedCapacity=INDEXES` で `VectorSearchRequestBytes` が返るので、
検索料金を実測値から逆算できる。

```shell
$ python search_cost.py \
    --table Documents --index DocsVectorIndex \
    --vector-bucket my-vector-bucket --source-index docs \
    --query-vector-file query-vector.json \
    --top-k 10 --iterations 20
```

`--query-vector-file` は素の float 配列でも、Bedrock `InvokeModel` のレスポンス
（`{"embedding": [...]}`）でもそのまま読める。

## cost_model.py

両サービスの月額コストを同じ前提で並べて試算する。単価は us-east-1（2026 年 8 月時点）。

```shell
$ python cost_model.py --vectors 50000000 --dimensions 1024 \
    --writes-per-month 5000000 --queries-per-month 100000
```

`--ddb-search-bytes` には `search_cost.py` で実測した `VectorSearchRequestBytes` を渡す。
S3 Vectors の data processed はクエリ 1 回あたりの処理量が公開されていないため、
「インデックス全体のサイズ相当が処理される」という上限寄りの前提を既定にしている。
`--s3v-scan-ratio` で感度を確認できる。正式な見積もりは AWS Pricing Calculator を使うこと。

## このリポジトリについて

DevelopersIO（dev.classmethod.jp）の記事で使ったサンプルコードです。

### 元記事

- https://dev.classmethod.jp/articles/dynamodb-vector-s3vectors-diff/

依存関係と実行には同梱の `requirements.txt` を使ってください。
