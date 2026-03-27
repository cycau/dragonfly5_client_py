# cycau-dragonfly5-client

Dragonfly5 サーバーに HTTP 経由で接続し、RDB 操作（Query / Execute / Transaction）を行う **Python 非同期**クライアントライブラリです。



## 要件

- Python 3.11 以上
- 依存ライブラリ（`pip install` 時に自動で入ります）: `aiohttp`（3.9+）、`pyyaml`（6.0+）、`nanoid`（2.0+）
- インストール時に **Git** が使えること（`git+https://...` 形式のため）

## インストール

公開リポジトリから直接インストールします。バージョンを固定したい場合は **Git タグ**を指定することを推奨します。

**既定ブランチの最新を入れる場合:**

```bash
pip install "git+https://github.com/cycau/dragonfly5_client_py.git"
```

**タグでバージョンを固定する場合（推奨）:**

```bash
pip install "git+https://github.com/cycau/dragonfly5_client_py.git@v1.0.0"
```

タグ名はリポジトリの [Releases](https://github.com/cycau/dragonfly5_client_py/releases) または Git のタグ一覧で確認してください。


## 実行の前提（asyncio）

本ライブラリは **asyncio / aiohttp** ベースです。`await` で呼び出します。

- スクリプトのエントリポイントでは `asyncio.run(main())` のように **コルーチンを実行**してください。
- FastAPI など既存の非同期アプリでは、そのイベントループ内でそのまま利用できます。


## 初期化

### YAML ファイルから初期化

```python
from dragonfly5_client.rdb import init_with_yaml_file

await init_with_yaml_file("config.yaml")
```

**config.yaml の例:**

```yaml
maxConcurrency: 100
defaultSecretKey: "secret-key"
defaultDatabase: "crm-system"

clusterNodes:
  - baseUrl: "http://localhost:5678"
    secretKey: "secret-key"
  - baseUrl: "http://localhost:5679"
    # secretKey 省略時は defaultSecretKey が適用される
```

| フィールド | 説明 |
|---|---|
| `maxConcurrency` | HTTP 同時リクエスト上限（最小 10） |
| `defaultSecretKey` | ノード個別の secretKey 未指定時に適用される共通キー |
| `defaultDatabase` | `RdbClient.get_default()` 時に使われるデフォルト DB 名 |
| `clusterNodes` | 接続先ノードの一覧 |

### コードから直接初期化

```python
from dragonfly5_client.rdb import init, NodeEntry

nodes = [
    NodeEntry(base_url="http://localhost:5678", secret_key="secret-key"),
    NodeEntry(base_url="http://localhost:5679", secret_key="secret-key"),
]
await init(nodes, "defaultDatabase", 100)
```

## 基本的な使い方

### Query（SELECT）

```python
from dragonfly5_client.rdb import Params, RdbClient

client = RdbClient.get_default()
# または: client = RdbClient.get("crm-system")

params = Params().add("user-001", "STRING")

records, err = await client.query(
    "SELECT * FROM users WHERE id = $1",
    params,
)
if err:
    raise RuntimeError(f"{err.err_code}: {err.message}")

for i in range(records.size()):
    row = records.get(i)
    print(row.get("id"), row.get("email"))
```

### Query オプション（ページネーション・タイムアウト）

```python
from dragonfly5_client.rdb import QueryOptions

records, err = await client.query(
    "SELECT * FROM users WHERE status = $1",
    params,
    QueryOptions(offset_rows=0, limit_rows=100, timeout_sec=30),
)
```

### Execute（INSERT / UPDATE / DELETE）

```python
from dragonfly5_client.rdb import Params, RdbClient

client = RdbClient.get_default()

params = Params() \
    .add("user-001", "STRING") \
    .add("new@example.com", "STRING")

result, err = await client.execute(
    "UPDATE users SET email = $2 WHERE id = $1",
    params,
)
if err:
    raise RuntimeError(f"{err.err_code}: {err.message}")
print(f"affected rows: {result.effected_rows}")
```

## トランザクション

### 基本的な使い方（create_default）

最もシンプルな方法。デフォルト DB・デフォルト分離レベル・自動 traceId で開始する。

```python
from dragonfly5_client.rdb import TxClient, Params

tx, tx_err = await TxClient.create_default()
if tx_err or tx is None:
    raise RuntimeError(str(tx_err))

try:
    # トランザクション内で Execute
    await tx.execute(
        "UPDATE users SET email = $2 WHERE id = $1",
        Params()
            .add("user-001", "STRING")
            .add("tx@example.com", "STRING"),
    )

    # トランザクション内で Query
    records, err = await tx.query(
        "SELECT * FROM users WHERE id = $1",
        Params().add("user-001", "STRING"),
    )

    # Commit
    await tx.commit()
finally:
    await tx.close()  # 未コミット時は自動で rollback
```

### オプション指定（create）

DB 名・分離レベル・タイムアウトを明示的に指定する場合は `create` を使う。

```python
tx, tx_err = await TxClient.create(
    database_name="crm-system",      # DB 名（省略でデフォルト）
    isolation_level="READ_COMMITTED", # 分離レベル（省略でサーバーデフォルト）
    max_tx_timeout_sec=60,            # 最大タイムアウト秒（0 でサーバーデフォルト）
    trace_id="",                      # traceId（空文字で自動生成）
)
```

| 引数 | 型 | 説明 |
|---|---|---|
| `database_name` | `str` | 対象 DB 名。省略で `defaultDatabase` を使用 |
| `isolation_level` | `str` | トランザクション分離レベル。省略でサーバーデフォルト |
| `max_tx_timeout_sec` | `int` | トランザクションの最大有効秒数。0 でサーバーデフォルト |
| `trace_id` | `str` | トレース ID。空文字で `"d5" + nanoid(10)` を自動生成 |

### TxClient のメソッド一覧

| メソッド | 説明 |
|---|---|
| `query(sql, params, opts?)` | トランザクション内で SELECT を実行 |
| `execute(sql, params)` | トランザクション内で INSERT/UPDATE/DELETE を実行 |
| `commit()` | コミット & クローズ |
| `rollback()` | ロールバック & クローズ |
| `close()` | ロールバック & クローズ（未コミット時のみ） |
| `get_tx_id()` | シリアライズ可能なトランザクション ID を返す |

### トランザクション ID の復元（restore）

別プロセス・別リクエストでトランザクションを引き継ぐ場合:

```python
# トランザクション ID を取得して保存
tx_id = tx.get_tx_id()

# 別の場所で復元
restored_tx, restore_err = TxClient.restore(tx_id)
try:
    # 復元した TxClient で操作を続行
    await restored_tx.commit()
finally:
    await restored_tx.close()
```

## パラメータの型 (ValueType)

| ValueType | Python の型 | 説明 |
|---|---|---|
| `"NULL"` | `None` | NULL |
| `"BOOL"` | `bool` | 真偽値 |
| `"INT"` | `int` | 整数 |
| `"LONG"` | `int` | 長整数 |
| `"FLOAT"` | `float` | 単精度浮動小数 |
| `"DOUBLE"` | `float` | 倍精度浮動小数 |
| `"DECIMAL"` | `Decimal` (stdlib) | 任意精度小数（内部で文字列として送信） |
| `"DATE"` | `datetime` | 日付 |
| `"DATETIME"` | `datetime` | 日時 |
| `"STRING"` | `str` | 文字列 |
| `"BYTES"` | `bytes` | バイナリ（Base64 エンコードで送信） |
| `"AS_IS"` | `Any` | そのまま JSON シリアライズ |

## クエリ結果の型

レスポンスは JSON またはバイナリプロトコル (v4) で返却され、DB 型に応じて Python の型に自動変換される。

| DB 型 | Python の型 |
|---|---|
| `BOOL`, `BOOLEAN` | `bool` |
| `INT`, `INT2`, `INT4`, `SMALLINT`, `TINYINT`, `MEDIUMINT` | `int` |
| `BIGINT`, `INT8` | `int` |
| `FLOAT`, `FLOAT4` | `float` (float32 精度) |
| `DOUBLE`, `FLOAT8` | `float` |
| `NUMERIC`, `DECIMAL` | `Decimal` (stdlib) |
| `VARCHAR`, `CHAR`, `TEXT` 等 | `str` |
| `TIMESTAMP`, `TIMESTAMPTZ`, `DATE`, `DATETIME` | `datetime` |
| `BYTEA` | `bytes` |
| その他 (`UUID`, `INTERVAL`, `BIT` 等) | そのまま（変換なし） |

## トランザクション分離レベル

| 値 | 説明 |
|---|---|
| `"READ_UNCOMMITTED"` | 未コミット読み取り |
| `"READ_COMMITTED"` | コミット済み読み取り |
| `"REPEATABLE_READ"` | 反復読み取り |
| `"SERIALIZABLE"` | 直列化 |

## クラスタ・ノード管理

- 初期化時に `/healz` で全ノードのヘルスチェックを実行し、データソース情報を取得する
- リクエスト時は、DB 名とエンドポイント種別に基づいて重み付きランダムでノードを選択する
- ノード障害時は自動リトライ（最大 2 回）し、別ノードへフォールオーバーする
- サーバーからの `307 Temporary Redirect` に追従し、指定ノードへリクエストを転送する
- トランザクション操作は BEGIN 時に決定されたノードに固定される
- 同時実行数はセマフォで制御され、通常リクエスト 80% / トランザクション 20% で配分される

## エラーハンドリング

すべての操作は `(result, HaveError | None)` のタプルを返す。第2要素が `None` でなければエラー。

```python
class HaveError:
    err_code: str
    message: str
```

```python
records, err = await client.query("SELECT ...", params)
if err:
    print(f"{err.err_code}: {err.message}")
```

主なエラーコード:

| ErrCode | 説明 |
|---|---|
| `NETWORK_ERROR` | ネットワーク障害 |
| `NodeSelectionError` | 利用可能なノードなし |
| `RedirectCountExceeded` | リダイレクト回数超過 |
| `TxClosedError` | クローズ済みトランザクションへの操作 |

## ライセンス

Apache License 2.0。リポジトリ直下の `LICENSE` に全文があります。[公式テキスト](https://www.apache.org/licenses/LICENSE-2.0) も参照できます。
