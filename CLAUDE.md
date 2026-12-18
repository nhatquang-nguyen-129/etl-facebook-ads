# CLAUDE.md — ETL Facebook Ads

> File gồm 3 phần:
> - **Phần 1 — Quy chuẩn ETL chung:** copy được nguyên văn sang repo khác.
> - **Phần 2 — Riêng cho `etl-facebook-ads`:** phạm vi, dữ liệu và Marketing API của repo này.
> - **Phần 3 — Nhật ký can thiệp của Claude:** các lỗi đã sửa, dùng để rà soát ETL khác.
>
> Khi Phần 1 và Phần 2 mâu thuẫn, **Phần 2 được ưu tiên**.

---

# PHẦN 1 — QUY CHUẨN ETL CHUNG

## Ngôn ngữ

Giao tiếp với người dùng bằng **tiếng Việt**. Code, tên biến, docstring, log, commit message và `docs/` bằng tiếng Anh.

## Nguyên lý ETL pipeline

```
main (MODE cố định) ────────┐
                            ├─► dags (start_date, end_date) ─► extract ─► transform ─► load ─► plugins
backfill (ngày tự do) ──────┘
```

| Tầng | Trách nhiệm |
|---|---|
| `auth` | Xác thực. Chỉ dùng cho ETL cần xác thực riêng (vd. Google token generator); ETL khác để trống |
| `extract` | Làm việc trực tiếp với API: khởi tạo client, gọi API, đóng gói dữ liệu thành DataFrame |
| `transform` | Biến đổi dữ liệu theo tuỳ chỉnh |
| `load` | Gọi plugin để gửi dữ liệu đi |
| `dags` | Quản lý quy trình theo timeline: nhận `start_date`, `end_date` và các tham số liên quan, xử lý **tuần tự insights trước**, rồi **tổng hợp các ID phát sinh thay đổi** để lấy metadata tương ứng |
| `main` | Chạy DAG theo một số `MODE` cố định (`today`, `last3days`, …) |
| `backfill` | Chạy DAG tự do theo khoảng ngày bất kỳ |

## Quy ước chung

- Mỗi nguồn dữ liệu **một repo**; mỗi tài khoản (ad account, Page, …) **một Cloud Run Job**, chạy định kỳ bằng Cloud Scheduler.
- **Không tạo file utils / helper / file `.py` phụ.** Mỗi hàm extract **tự khởi tạo** client và **tự xử lý lỗi** ngay trong thân hàm; `main.py` / backfill tự gọi Secret Manager; DAG tự viết vòng retry và chuỗi direction. Chấp nhận lặp code để mỗi file đọc độc lập được.
- Load luôn **UPSERT idempotent**.
- Lỗi mang cờ `retryable`; chỉ lỗi `retryable=True` được retry, vòng retry viết trực tiếp trong DAG.
- Token không bao giờ được in ra log.
- Unit test không gọi API thật.

## Naming Convention

Tên gọi dùng để **mô tả behavior của code**: đọc tên là biết code làm gì, không cần mở thân hàm.

| Đối tượng | Quy tắc | Ví dụ đúng | Ví dụ sai |
|---|---|---|---|
| Function | Các từ phân tách bằng dấu gạch dưới (underscore), **đúng 3 từ** | `extract_page_insights` | `extractPageInsights`, `extract_insights` |
| Class | **TitleCase** viết liền, không dấu cách, không gạch dưới | `InternalGoogleBigqueryLoader` | `internalGoogleBigqueryLoader`, `Google_Bigquery_Loader` |

## Văn phong code Python

### Điểm chính

1. **Bố cục file:** mở đầu bằng khối `ROOT_FOLDER_LOCATION` + `sys.path.append`; import chia nhóm stdlib → thư viện ngoài → module nội bộ; import nhiều tên thì mỗi tên một dòng trong ngoặc; biến môi trường đọc ở đầu module thành hằng viết hoa.
2. **Một file một hàm public**, tên file trùng tên hàm (`{extract|transform|load}_{entity}.py`, `_dags_{entity}.py`, `dags_{source}.py`). **Không helper / utils / hàm phụ** — chấp nhận lặp code để mỗi file đọc độc lập được.
3. **Trình bày thoáng:** mỗi câu lệnh cách nhau một dòng trống; tham số hàm, list, dict, set viết **mỗi phần tử một dòng** kèm dấu phẩy cuối; chuỗi dùng nháy kép.
4. **Docstring cố định cho cả Function lẫn Class:** tiêu đề → `---` → `Principles:` **đúng 5 ý** rất ngắn gọn → `---` → `Returns:`.
5. **Log bằng `print`** (không `logging`), dạng `{emoji} [{TAG}] {câu}`; emoji có nghĩa cố định: 🔄 bắt đầu bước (`Trigger to …`), 🔍 khởi tạo client / gọi API / đọc secret, ✅ thành công (`Successfully …`), ⚠️ lỗi được retry hoặc dữ liệu rỗng, ❌ lỗi dừng job.
6. **Câu log:** lỗi theo mẫu `Failed to … due to … then …`; câu đang chạy kết thúc `...`, câu hoàn tất kết thúc `.`; chuỗi tách nhiều dòng, mỗi dòng f-string **bắt đầu bằng biến**; số đếm ghi `row(s)`, `{x}/{y}`.
7. **Extract:** hai khối có comment tiêu đề (`# Initialize … client`, `# Make … API call for …`), **tự khởi tạo client trong hàm**; xử lý lỗi theo thứ tự cố định token hết hạn → retryable → non-retryable → unknown; lỗi tạo bằng `error.retryable = …` rồi `raise error from e`.
8. **Transform:** mở đầu bằng khối kiểm tra cột `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` kèm log shape, rồi `df = df.copy()`.
9. **DAG:** hằng cấu hình viết hoa **ngay trong hàm** (`DAGS_*_ATTEMPTS`); vòng retry viết tay `for attempt in range(1, N + 1)`; mốc comment `# Extract` / `# Transform` / `# Load` thụt lùi về mức 8 khoảng trắng; chuỗi bảng đích trong biến `_…_direction`.
10. **Entrypoint:** kiểm tra env bằng `if not all([...])`, tự đọc Secret Manager, kết thúc bằng khối `# Entrypoint` + `try/except` + `traceback.print_exc()` + `sys.exit(1)`.

Chi tiết và code mẫu cho từng điểm ở các mục dưới.

### Bố cục file

- Mỗi file mở đầu bằng khối path cố định, rồi import theo thứ tự **stdlib → thư viện ngoài → module nội bộ**, mỗi nhóm cách một dòng trống:
  ```python
  import os
  import sys
  from pathlib import Path
  ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]   # [0] cho file ở root, [1] cho file trong thư mục con
  sys.path.append(str(ROOT_FOLDER_LOCATION))

  from datetime import (
      datetime,
      timedelta
  )
  import pandas as pd

  from facebook_business.api import FacebookAdsApi
  ```
- Import nhiều tên từ một module dùng ngoặc, **mỗi tên một dòng**.
- Biến môi trường đọc ở **đầu module** thành hằng số viết hoa: `COMPANY = os.getenv("COMPANY")`.
- **Một file = một hàm public**, tên file trùng tên hàm: `{extract|transform|load}_{entity}.py`. DAG con là `_dags_{entity}.py`, DAG tổng là `dags_{source}.py`. Không có hàm private / hằng module phụ.
- Giữa các hàm top-level chỉ **một dòng trống**.
- Dùng `print`, **không dùng `logging`**.

### Chữ ký hàm & docstring

- Tham số **mỗi cái một dòng**, có type hint, dấu phẩy cuối; có kiểu trả về (`-> pd.DataFrame`, `-> str`).
- DAG và load dùng **keyword-only** (`*,`); extract và transform nhận tham số thường.
- Docstring theo mục **Docstring** ngay dưới.

### Docstring (áp dụng cho cả Function lẫn Class)

- Phần mô tả (Description) nằm giữa cặp `"""` và `"""`, thụt lề theo khuôn: nhãn `Principles:` / `Returns:` ngang lề docstring, nội dung bên trong thụt thêm một tab (4 khoảng trắng).
- Thứ tự cố định: tiêu đề → `---` → **bắt đầu bằng `Principles:`** → `---` → **kết thúc bằng `Returns:`**.
- **Đúng 5 Principle**, đánh số theo thứ tự chạy, mô tả nguyên tắc hoạt động **rất ngắn gọn**: mở đầu bằng động từ nguyên mẫu, khoảng 3 đến 6 từ, không giải thích lý do, không dấu chấm cuối.
- `Returns:` của function ghi kiểu trả về, hoặc `None`; của class ghi kết quả của method public.
- Với class, Principles là mục lục của method public; method nội bộ (bắt đầu bằng `_`) không cần docstring riêng.
- Kiểm tra chính tả tiếng Anh trong docstring, comment và log.

  ```python
  class InternalGoogleBigqueryLoader:
      """
      Internal Google BigQuery Loader
      ---
      Principles:
          1. Initialize BigQuery client
          2. Check dataset existence
          3. Check table existence
          4. Resolve INSERT/UPSERT conflict
          5. Write data into table
      ---
      Returns:
          None
      """
  ```

  Hàm có giá trị trả về:

  ```python
      Returns:
          1. pandas.DataFrame:
              Flattened Facebook Page insights records
  ```

### Cách dòng

- **Mỗi câu lệnh cách nhau một dòng trống.**
- **Sau dòng mở khối có một dòng trống**: `if`, `elif`, `else`, `for`, `while`, `try`, `except`, `finally`, `with`. Riêng docstring nằm ngay dưới `def` / `class`.
- **Không cách dòng** giữa các import cùng nhóm, các hằng ở đầu file, và các phần tử trong list, dict, tham số.
- Comment tiêu đề có dòng trống phía trên, code nằm ngay phía dưới. Không để khoảng trắng thừa cuối dòng.

### Thụt lề

- Mỗi cấp **4 khoảng trắng**.
- Lời gọi và chữ ký hàm nhiều dòng: dấu `(` cuối dòng đầu, nội dung thụt một cấp, dấu `)` đứng riêng và thẳng lề với dòng đầu.
- Lời gọi ngắn giữ một dòng, vd. `time.sleep(wait_to_retry)`.
- Comment khối lớn (`# ETL for ...`) thụt 4. Comment bước con trong ETL / DAG (`# Extract`, `# Transform`, `# Load`, loại lỗi API) thụt **8**, kể cả khi code nằm sâu hơn.

### Print

- **Đi theo cặp:** một câu trước khi làm, một câu sau khi xong.
- Cấu trúc `{emoji} [{TAG}] {câu tiếng Anh}`. TAG theo tầng: `MAIN`, `BACKFILL`, `DAGS`, `EXTRACT`, `TRANSFORM`, `LOADER`, `PLUGIN`, `DBT`.

  | Tình huống | Emoji | Mẫu câu | Kết thúc |
  |---|---|---|---|
  | Bắt đầu một bước | 🔄 | `Trigger to ...` | `...` |
  | Khởi tạo, gọi API, truy vấn | 🔍 | `Extracting ...` (V-ing) | `...` |
  | Thành công | ✅ | `Successfully` + động từ quá khứ | `.` |
  | Rỗng, bỏ qua, sẽ thử lại | ⚠️ | `Failed to ... due to ... then ...` | `.` |

- Dòng đầu là **chuỗi thường** (không `f`), mỗi dòng sau là f-string **bắt đầu bằng một biến**. Tỉ lệ `{x}/{y}` tính là một biến.
- Số lượng ghi `row(s)`, `attempt(s)`, `{x}/{y}`. **Không in token.**

### Raise lỗi

- Câu lỗi: `❌ [{TAG}] Failed to {việc} due to {nguyên nhân} then {hệ quả}.` Phần `then` có thể bỏ. Lỗi được thử lại dùng ⚠️.

  | Loại | Khi nào |
  |---|---|
  | `EnvironmentError` | Thiếu biến môi trường |
  | `ValueError` | Sai đầu vào: thiếu cột, sai ngày, sai mode |
  | `TypeError` | Lệch kiểu dữ liệu |
  | `RuntimeError` | Lỗi khi chạy: API, BigQuery, Secret Manager, dbt |

- Lỗi dừng job thì `raise`. Trường hợp bỏ qua được thì print ⚠️ rồi `return` / `break`.
- Trong `except` luôn `raise ... from e`; in lỗi gốc bằng `{e}`, không dùng `{str(e)}`.
- Extract gắn cờ `error.retryable` rồi `raise error from e`; DAG đọc cờ này để quyết định thử lại.
- Không print lại câu sắp raise. Chỉ entrypoint in traceback và `sys.exit(1)`.

  ```python
      # Initialize Google BigQuery client
      try:

          print(
              "🔍 [PLUGIN] Initializing Google BigQuery client for project "
              f"{project}..."
          )

          self.client = bigquery.Client(project=project)

          print(
              "✅ [PLUGIN] Successfully initialized Google BigQuery client for project "
              f"{project}."
          )

      except Exception as e:

          raise RuntimeError(
              "❌ [PLUGIN] Failed to initialize Google BigQuery client for project "
              f"{project} due to "
              f"{e}."
          ) from e
  ```

### Extract

- Hai khối, mỗi khối có comment tiêu đề: `# Initialize {Source} ... client` và `# Make {Source} ... API call for ...`.
- Khối init bọc `try/except`; lỗi init luôn `retryable = False`.
- `fields` / `params` khai báo thành biến list/dict, **mỗi phần tử một dòng**, ngay trước lời gọi API.
- Xử lý lỗi API theo đúng thứ tự, mỗi nhánh có comment: `# Expired token` → `# Retryable API error` (HTTP ≥ 500 hoặc mã throttling, tập mã viết mỗi số một dòng) → `# Non-retryable API error` → `except Exception` với comment `# Unknown non-retryable error`. Mã lỗi cụ thể của từng API ghi ở Phần 2.
- Lỗi được tạo rồi gắn cờ trước khi raise:
  ```python
  error = RuntimeError("... then this request is eligible to retry.")

  error.retryable = True

  raise error from e
  ```
- Response API → `rows: list[dict]` → `pd.DataFrame(rows)`; log `Successfully extracted ... with {len(df)} row(s)`.

### Transform

- Mở đầu bằng khối validate cố định: log `Validating column(s) ...`, `if df.empty: raise ValueError(...)`, rồi `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` (set, mỗi phần tử một dòng), log shape và số cột, `raise ValueError` nếu thiếu cột.
- `df = df.copy()` trước khi sửa; ép kiểu bằng `pd.to_numeric(..., errors="coerce").fillna(0)`; ngày → `date`, `year`, `month` (`%Y-%m`).
- Bỏ cột thô bằng `df.drop(columns=[...], errors="ignore")`. Kết thúc bằng log `Successfully transformed ... with {len(df)} row(s).`

### Load

- Khuôn cố định: kiểm tra `df.empty` → log `⚠️ ... loading will be suspended.` rồi `return`; log `🔄 [LOADER] Loading ...`; gọi `InternalGoogleBigqueryLoader().load(df=, direction=, mode="upsert", keys=[...], partition={...}, cluster=[...])`.

### DAG

- Hằng số cấu hình viết hoa **ngay trong hàm**: `DAGS_INSIGHTS_ATTEMPTS = 3`, `DAGS_INSIGHTS_COOLDOWN = 60`.
- Mỗi entity là một khối `# ETL for {Source} ... {entity}`, bên trong có các mốc comment `# Extract`, `# Transform`, `# Load` (thụt lề **lùi về mức 8 khoảng trắng** dù code nằm sâu hơn).
- Vòng retry viết tay: `for attempt in range(1, N + 1)` → `try` → `except` đọc `getattr(e, "retryable", False)` → raise khi không retry được hoặc hết lượt → `wait_to_retry = 60 + (attempt - 1) * 30` → `time.sleep`.
- Với danh sách ID: `remaining_*_ids` / `failed_*_ids` / `total_*_ids: set[str]`, gom kết quả vào `dfs_*` rồi `pd.concat(..., ignore_index=True)`.
- Chuỗi đích BigQuery là biến bắt đầu bằng gạch dưới, ghép bằng nhiều f-string:
  ```python
  _page_insights_direction = (
      f"{PROJECT}."
      f"{COMPANY}_dataset_facebook_social_raw."
      f"{COMPANY}_table_facebook_social_{DEPARTMENT}_{ACCOUNT}_page_insights"
  )
  ```
- DAG tổng chạy các DAG con bằng `ThreadPoolExecutor` + `future.result()`.

### Entrypoint (`main.py`, backfill)

- Kiểm tra env bằng `if not all([...]): raise EnvironmentError("❌ [MAIN] ...")`.
- Thứ tự: resolve khoảng ngày (MODE hoặc argparse) → init Secret Manager → đọc từng secret (mỗi secret một khối `secret_*_id` / `secret_*_name` / `try`) → `# Execute DAGS`.
- Cuối file:
  ```python
      # Entrypoint
  if __name__ == "__main__":

      try:

          main()

      except Exception:

          print("❌ [MAIN] Failed to execute ... due to...")

          traceback.print_exc()

          sys.exit(1)
  ```

### Plugin (class)

- Tên class theo mục **Naming Convention**; method public `load`, method nội bộ `_init_client`, `_check_*`, `_create_*`, `_handle_*`, `_write_*`.
- Các phần đánh số bằng comment `# 1.1. Initialize`, `# 1.2. Loader`, `# 1.3. Workflow`, `    # 1.3.1. ...`.

### Chuỗi, biến và tập hợp

- Chuỗi luôn dùng nháy kép; list/dict/set nhiều phần tử viết **mỗi phần tử một dòng** kèm dấu phẩy cuối.
- Tên biến tả rõ nghĩa và dài (`ad_insights_session`, `df_campaign_metadatas`, `secret_token_response`), ID luôn kiểu `str`.
- Chấp nhận lặp code giữa các file để mỗi file đọc độc lập được — **không gom helper**.

## Git, versioning & commit

### Branch

- Mỗi major version có một branch phát triển `branch_{X}x`. Không commit thẳng lên `main`.
- `main` = production; chỉ nhận code đã ổn định từ `branch_{X}x`.

### Versioning `X.Y.Z` (bắt đầu từ `1.0.0`)

| Phần | Tăng khi | Ví dụ | Reset |
|---|---|---|---|
| `X` (major) | Thay đổi **lớn về kiến trúc**: đổi cấu trúc raw/mart, đổi data contract với SaaS, đổi cơ chế auth/orchestration | `1.4.2 → 2.0.0` | `Y = 0`, `Z = 0`, mở branch mới `branch_{X}x` |
| `Y` (minor) | Thay đổi **vừa về tính năng**: thêm entity/metric/mart, thêm MODE, thêm bước DAG | `1.4.2 → 1.5.0` | `Z = 0` |
| `Z` (hotfix) | **Bản vá (hotfix)**: sửa lỗi nhỏ, không đổi tính năng | `1.4.2 → 1.4.3` | – |

- Bản phát hành chỉ tăng `Z` (`Z + 1`) gọi là **bản vá (hotfix)**.
- Nguồn version duy nhất: tag image trong `cloudbuild.yaml` (`_IMAGE: .../{repo}/vX.Y.Z`).
- Khi phát hành lên `main`: cập nhật `cloudbuild.yaml` và gắn git tag `vX.Y.Z`.

### Commit message

- **Đúng một câu tiếng Anh hoàn chỉnh**, **bắt đầu bằng động từ ở thì quá khứ** (Added, Updated, Fixed, Refactored, Removed, Renamed, Moved…).
- **Không dùng bất kỳ dấu câu nào**: không dấu phẩy, chấm, chấm phẩy, hai chấm, gạch nối, ngoặc, không có dấu chấm cuối câu. Không dùng tiền tố kiểu `feat:` / `fix:`.
- Nối các ý bằng từ nối như `and`, `with`, `for`, `to`, `in`, `from`.
- Không viết tên file có dấu chấm (vd. `dbt_project.yml`) — mô tả bằng chữ (vd. `dbt project config`).
- Một commit = một thay đổi có ý nghĩa; nếu câu cần quá nhiều `and` thì tách commit.
- **Không thêm bất kỳ dòng trailer nào** (kể cả `Co-Authored-By` ghi credit Claude) — message chỉ gồm đúng một câu.

Ví dụ đúng:

```
Added page insights extraction with metric fallback for deprecated metrics
Fixed duplicated post snapshots when post insights retry failed post ids
Updated dbt marts to expose followers count and engagement rate for SaaS dashboard
```

Ví dụ sai:

```
feat: add page insights            # tiền tố + không phải thì quá khứ
Added page insights, post insights # dấu phẩy
Fixed bug.                         # dấu chấm + không đủ ý
Add retry logic                    # không phải thì quá khứ
```

---

# PHẦN 2 — RIÊNG CHO `etl-facebook-ads`

## 1. Mục tiêu

Lấy insights và metadata Facebook Ads theo từng tài khoản quảng cáo, ghi raw vào BigQuery, chạy dbt ra 2 bảng mart (campaign và ad) cho SaaS dashboard đọc.

## 2. Vị trí trong hệ thống

```
Marketing API ─► etl-facebook-ads ─► BigQuery raw ─► dbt ─► BigQuery mart ─► SaaS dashboard (chỉ đọc)
                 (main / backfill)
```

- SaaS ở repo riêng, chỉ đọc mart; không đọc raw, không gọi hay điều khiển ETL.
- Bảng mart là **data contract**: đổi tên / xoá cột, đổi grain hay đổi nghĩa metric là thay đổi major.

## 3. Trong phạm vi / Ngoài phạm vi

| Trong phạm vi | Ngoài phạm vi |
|---|---|
| Insights theo ngày cấp campaign và ad | Số liệu Page và bài đăng (`etl-facebook-social`) |
| Metadata campaign, adset, ad; thumbnail của creative | Brand, user, phân quyền, chiến dịch nội bộ (SaaS) |
| dbt mart | Tạo hoặc sửa quảng cáo trên Facebook |

## 4. Cấu trúc repo

```
main.py                    # Entrypoint production, chạy theo MODE
backfill/                  # Chạy tay theo --start_date / --end_date
  backfill_facebook_ads.py       # Cả hai DAG con
  backfill_campaign_insights.py  # Chỉ DAG campaign
  backfill_ad_insights.py        # Chỉ DAG ad
dags/
  dags_facebook_ads.py           # DAG tổng, chạy song song 2 DAG con
  _dags_campaign_insights.py     # Campaign insights + metadata + dbt
  _dags_ad_insights.py           # Ad insights + 4 loại metadata + dbt
etl/                       # extract_* / transform_* / load_*; ad_metadata và ad_creative không có transform
plugins/google_bigquery.py # Loader BigQuery: tạo dataset/bảng, UPSERT
dbt/
  run.py                         # Gọi `dbt build` bằng subprocess
  dbt_project.yml, profiles.yml  # Cấu hình dbt, vars lấy từ env
  models/stg                     # Ephemeral: union bảng raw của mọi tài khoản
  models/int                     # Ephemeral: join insights với metadata
  models/mart                    # Bảng SaaS đọc
auth/                      # Để trống
docs/                      # Hướng dẫn theo tầng (code là chuẩn khi lệch)
requirements/base.in       # Dependency ghim ==; base.txt bị gitignore
Dockerfile                 # Python 3.13 (f-string lồng nháy kép, cần từ 3.12)
.dockerignore              # Loại venv/, .git/, cache, base.txt, artifact dbt, file bí mật khỏi build context
cloudbuild.yaml            # Chỉ build và push image, không deploy Job
```

- **Khoá phiên bản thư viện bằng `base.in`, không commit `base.txt` (chủ ý):** mọi thư viện trực tiếp và `dbt-core` ghim `==`; `Dockerfile` vẫn chạy `pip-compile` mỗi lần build nên thư viện kéo theo còn có thể đổi bản trong khoảng cho phép.
- Luôn chạy từ thư mục gốc: `dbt/run.py` dùng `cwd="dbt"`, backfill chạy bằng `python -m backfill.<tên>`.
- Thư mục `dbt/` che package `dbt` của dbt-core: chỉ gọi dbt qua CLI, không import dbt-core trong Python.

## 5. Luồng DAG

`dags_facebook_ads` chạy **song song** 2 DAG con (`max_workers=2`). Bên trong mỗi DAG con là **tuần tự**:

| Bước | `dags_campaign_insights` | `dags_ad_insights` |
|---|---|---|
| 1. Insights từng ngày (extract → transform → load, nghỉ 60 giây giữa các ngày) | Gom `campaign_id` | Gom `ad_id` |
| 2. Metadata | campaign ← `campaign_id` | ad ← `ad_id` |
| 3. | – | creative ← `ad_id` |
| 4. | – | adset ← `adset_id` trong ad metadata |
| 5. | – | campaign ← `campaign_id` trong ad metadata |
| Cuối | `dbt build --select tag:campaign` | `dbt build --select tag:ad` |

- Insights retry 3 lần, chờ 60 rồi 90 giây.
- Metadata cũng retry 3 lần, chỉ gọi lại ID lỗi tạm thời: extract trả ID lỗi qua `df.attrs["failed_*_ids"]` và `df.attrs["retryable"]`. Gặp throttling hoặc 3 ID lỗi thì để các ID còn lại cho lần sau. ID lỗi vĩnh viễn hoặc hết lượt thì **bỏ qua**; token hết hạn hoặc không lấy được ID nào thì dừng.
- Cả khoảng ngày không có dữ liệu: DAG con dừng sớm, không chạy dbt.
- **Hai DAG con chạy song song và cùng lấy campaign metadata là chủ ý, không sửa:** song song để số liệu campaign và ad sát nhau nhất; mỗi DAG tự lấy metadata riêng. Dòng trùng được khử ở `stg_campaign_metadata`.

## 6. Quy ước riêng

- **Env:** `PROJECT`, `COMPANY`, `DEPARTMENT`, `ACCOUNT`; `main.py` cần thêm `MODE`. `stg` tách department và account từ tên bảng theo `_`, nên `COMPANY`, `DEPARTMENT`, `ACCOUNT` **không được chứa dấu gạch dưới**.
- **Tên hàm entrypoint:** `main()` và `backfill()` được miễn quy tắc 3 từ.
- **MODE** (giờ `Asia/Ho_Chi_Minh`):

  | MODE | Khoảng ngày |
  |---|---|
  | `today` | Hôm nay |
  | `last3days` / `last7days` | 3 / 7 ngày, kết thúc hôm qua |
  | `thismonth` | Từ ngày 1 đến hôm nay |
  | `lastmonth` | Trọn tháng trước |

- **Secret:** `{COMPANY}_secret_{DEPARTMENT}_facebook_account_id_{ACCOUNT}` và `{COMPANY}_secret_all_facebook_token_access_user` (token dùng chung cả công ty), bản `latest`.
- **Raw:** `{PROJECT}.{COMPANY}_dataset_facebook_api_raw.{COMPANY}_table_facebook_{DEPARTMENT}_{ACCOUNT}_{hậu tố}`. Insights chia **mỗi tháng một bảng** (`m{MM}{YYYY}`), partition ngày theo `date`; metadata một bảng, không partition.
- **Mart:** `{COMPANY}_dataset_facebook_api_mart.{COMPANY}_table_facebook_all_all_{campaign|creative}_performance`, gộp mọi tài khoản và **dựng lại toàn bộ** mỗi lần chạy.
- **Múi giờ dữ liệu:** `date_start` là ngày theo múi giờ tài khoản quảng cáo. Raw lưu `date` dạng TIMESTAMP 00:00 UTC, mart đổi về DATE. Không quy đổi sang giờ Việt Nam. Múi giờ của từng tài khoản nằm ở cột `time_zone` (lấy từ `AdAccount.timezone_name` trong lời gọi sẵn có, L14), `stg_*_metadata` gán theo tài khoản, mart đặt ngay sau `year`. Không cộng hoặc so số liệu theo ngày giữa các `time_zone` khác nhau. `main.py` tính MODE theo `Asia/Ho_Chi_Minh`: tài khoản khác múi giờ có thể bị lệch ngày ở `today`; giống `etl_google_ads`, để xử lý ở bản sau.
- **Vùng BigQuery:** `asia-southeast1`.

## 7. Bảng dữ liệu

UPSERT = DELETE theo khoá rồi `WRITE_APPEND`, không nằm trong một transaction. **Đây là chủ ý, không sửa:** `today` và `last3days` chạy lại thường xuyên nên tự bù số thiếu; `_handle_table_conflict` xử lý riêng 1 key và nhiều key, đang ổn định. Schema raw suy từ DataFrame lúc tạo bảng. **Kiểu metric cố định (L13):** transform ép `spend` thành `float64`, mọi metric đếm thành `int64`, nên mọi bảng tháng raw có cùng schema; `stg` cast `spend` thành `float64` và các metric đếm thành `int64`, mart có `spend` `FLOAT64` (trước đó `INT64` hoặc `FLOAT64` tuỳ bảng tháng). Đơn vị tiền nằm ở cột `currency` (lấy từ `AdAccount`), `stg` gán theo tài khoản; hiện mọi tài khoản là `VND`. Không cộng `spend` của các `currency` khác nhau.

### Raw

| Hậu tố | Grain | Khoá UPSERT | Cột chính |
|---|---|---|---|
| `campaign_m{MM}{YYYY}` | ngày × campaign | `date` | `account_id`, `campaign_id`, `impressions`, `clicks`, `spend`, `result`, `result_type`, `messaging_conversations_started`, `purchase`, `date`, `year`, `month` |
| `ad_m{MM}{YYYY}` | ngày × ad | `date` | Như trên, thêm `adset_id`, `ad_id` |
| `campaign_metadata` | campaign | `account_id`, `campaign_id` | `campaign_name`, `status`, `account_name`, `currency`, `time_zone`, `platform`, các cột tách từ tên |
| `adset_metadata` | adset | `account_id`, `adset_id` | `adset_name`, `campaign_id`, `account_name`, `currency`, `time_zone`, các cột tách từ tên |
| `ad_metadata` | ad | `account_id`, `ad_id` | `ad_name`, `adset_id`, `campaign_id`, `status`, `account_name`, `currency`, `time_zone` |
| `ad_creative` | ad | `account_id`, `ad_id` | `creative_id`, `thumbnail_url` |

Metadata chỉ giữ giá trị mới nhất. Cột tách từ tên theo dấu `|` (đếm từ 0, thiếu thì `unknown`):

- `campaign_name`: 0 `objective`, 1 `budget_group`, 2 `region`, 3 `category_level_1`, 6 `optimization`, 7 `track`, 8 `pillar`, 9 `group` (bỏ 4 và 5).
- `adset_name`: 0 `location`, 1 `gender`, 2 `age`, 3 `audience`, 4 `format`, 5 `strategy`, 6 `angle`, 7 `content`, 8 `type`.

### Mart (data contract với SaaS)

Cả hai partition theo `date`.

| | `..._campaign_performance` | `..._creative_performance` |
|---|---|---|
| Model | `mart_campaign_insights` | `mart_ad_insights` |
| Grain | ngày × campaign | ngày × ad |
| Cluster | `account_id`, `campaign_id` | `account_id`, `ad_id` |
| Thời gian | `date`, `month` (`YYYY-MM`), `year`, `time_zone` | Như bên trái |
| Định danh | `department`, `account`, `account_id`, `account_name`, `campaign_id`, `campaign_name`, `campaign_status` | `department`, `account`, `account_id`, `campaign_id`, `adset_id`, `ad_id`, `ad_name`, `ad_status`, `thumbnail_url` |
| Metric | `impressions`, `clicks`, `spend` (`FLOAT64`), `currency`, `result`, `result_type`, `messaging_conversations_started`, `purchase` | Như bên trái |
| Từ tên campaign | `platform`, `objective`, `budget_group`, `region`, `category_level_1`, `optimization`, `track`, `pillar`, `group` | Như bên trái, trừ `optimization` |
| Từ tên adset | – | `location`, `gender`, `age`, `audience`, `format`, `strategy`, `angle`, `content`, `type` |

- `*_status`: 🟢 ACTIVE, ⚪ PAUSED, 🔴 ARCHIVED / DELETED, ❓ còn lại hoặc thiếu metadata.
- **REACH lấy `impressions` làm `result` là chủ ý, không sửa:** reach theo ngày cộng lại sẽ đếm trùng người, còn impressions cộng được qua nhiều ngày.
- `result` phụ thuộc `result_type`: không cộng chung các `result_type` khác nhau.
- Hai mart có cùng chi phí ở hai cấp: không cộng `spend` của chúng với nhau.

## 8. Lưu ý Marketing API

- **Phiên bản:** theo mặc định của SDK `facebook-business`, code không chỉ định. SDK ghim `==25.0.2` trong `base.in`, tức API `v25.0`; muốn đổi API thì đổi bản SDK.
- **Insights:** `AdAccount.get_insights` đồng bộ, mỗi lần một ngày, timeout 180 giây. Field chung: `account_id`, `campaign_id`, `optimization_goal`, `actions`, `video_thruplay_watched_actions`, `spend`, `impressions`, `clicks`, `date_start`, `date_stop`; `level=ad` thêm `adset_id`, `ad_id`.
- **`required_cols` của insights chỉ gồm `date_start`, `date_stop` là chủ ý, không sửa:** extract đã khai báo rõ `fields` và khoảng ngày, nên API gọi thành công mà thiếu field nào nghĩa là không có số đó thật. Người dùng đã kiểm thử với API.
- **Metadata:** gọi từng ID, mỗi ad tốn 3 lượt gọi (1 metadata, 2 creative).

  | Đối tượng | Field |
  |---|---|
  | Ad account | `name`, `currency`, `timezone_name` |
  | Campaign | `id`, `name`, `status`, `account_id` |
  | AdSet | `id`, `name`, `campaign_id`, `account_id` |
  | Ad | `id`, `name`, `adset_id`, `campaign_id`, `status`, `account_id`; riêng lượt creative: `creative` |
  | AdCreative | `thumbnail_url` |

- **Mã lỗi:** `190` là token hết hạn / không hợp lệ. Retryable: HTTP ≥ 500 hoặc `1`, `2`, `4`, `17`, `80000`. Lỗi kết nối (`requests.RequestException`) và response hỏng, vd. trang lỗi HTML (`FacebookBadObjectError`, `TypeError`), cũng retryable. Còn lại không retry.
- **Bảo mật token (ưu tiên hơn quy tắc raise ở Phần 1):** SDK đặt `access_token` trong URL, nên lỗi gốc có thể chứa token. Mọi file extract **không in `{e}`** và dùng **`raise error from None`**; chỉ in tên loại lỗi, hoặc HTTP status, mã lỗi và message API đã che token.
- **Giới hạn gọi API:** code không đọc header hạn mức, chỉ nghỉ 60 giây giữa các ngày insights; metadata gọi liên tục không nghỉ.

## 9. Chưa theo chuẩn Phần 1

**Đây là nợ cần sửa. Code mới không được bắt chước.**

### Ảnh hưởng dữ liệu hoặc bảo mật

Không còn.

### Văn phong và vận hành

| File:dòng | Quy tắc bị lệch | Cách sửa đề xuất |
|---|---|---|
| Toàn repo | Chưa có unit test, dbt test, git tag version | Bổ sung dần, ưu tiên transform và grain của mart |

## 10. Việc còn mở

- **ID bài đăng:** chưa lấy `effective_object_story_id` (có trong `AdCreative`). Có cần để SaaS ghép chi phí với bài đăng của `etl-facebook-social` không?
- **Nhiều tài khoản:** production có bao nhiêu tài khoản, các Job có chạy trùng giờ không? Mọi Job dựng lại cùng bảng mart.
- **Cột mart:** creative mart không có `campaign_name`, `adset_name`, `account_name`; SaaS có cần không?
- **Múi giờ:** đã lưu `time_zone` lên mart (L14), chưa biết các tài khoản có cùng múi giờ không. Sau khi chạy lại dataset, kiểm tra bằng `select distinct account, time_zone` trên mart; nếu có tài khoản khác `Asia/Ho_Chi_Minh` thì xử lý cách tính MODE. Giá trị `timezone_name` thật (dạng IANA hay không) chưa kiểm chứng bằng API.
- **`result`:** có cần khớp Ads Manager không (code không đặt attribution)?
- **Quảng cáo đã xoá / lưu trữ:** insights có trả về đủ không?
- **`thumbnail_url`:** URL có hết hạn không, có cần lưu ảnh riêng không?
- **Hạn mức API:** có cần retry thêm mã throttling khác (vd. `613`, `80004`) không?
- **Quy tắc 3 từ:** có áp dụng cho method của plugin không?
- **Hạ tầng:** lịch Scheduler, MODE từng Job, timeout Cloud Run và cách deploy không có trong repo.

---

# PHẦN 3 — NHẬT KÝ CAN THIỆP CỦA CLAUDE

- **Mục đích:** ghi lại lỗi Claude đã sửa, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.4` là bản cuối chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp và xoá nợ tương ứng ở mục 9. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.

## Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | Mart dùng chung cho mọi tài khoản, dựng lại toàn bộ mỗi lần chạy, nhưng chỉ join metadata của tài khoản đang chạy. Tài khoản khác mất tên, trạng thái, phân loại (NULL / ❓); `spend` vẫn đúng | Trong `dbt/models`, tìm `var('account')` hoặc `var('department')` ở bảng được join, trong khi `stg` gộp bằng `LIKE` và mart có tên `all_all`. Trên BigQuery: mart có nhiều `account` nhưng chỉ một tài khoản có tên | Thêm `stg_campaign_metadata`, `stg_adset_metadata`, `stg_ad_metadata`, `stg_ad_creative` gộp mọi tài khoản; `int_*` join theo `department`, `account`, `account_id` và ID đối tượng |
| L02 | Chưa phát hành | Chiến dịch REACH chủ ý lấy impressions làm `result`, nhưng cấp ad gắn `result_type` là `reach` còn cấp campaign gắn `impressions`. Người đọc mart cấp ad hiểu nhầm là số người tiếp cận | Trong các file `transform_*_insights.py`, so nhánh `mapped_action in {"reach", "impressions"}`: giá trị lấy từ `impressions` thì `rtype` cũng phải là `impressions` | `transform_ad_insights.py` gắn cố định `impressions`. Dữ liệu cũ giữ nhãn `reach` cho tới khi backfill |
| L03 | Chưa phát hành | Mục tiêu THRUPLAY lấy `video_view` (xem từ 3 giây) làm `result`, thường cao hơn ThruPlay thật (xem hết hoặc ít nhất 15 giây), làm chi phí trên mỗi kết quả thấp giả | Tìm `"THRUPLAY": "video_view"` trong `transform_*_insights.py`, và kiểm tra `fields` của extract insights có `video_thruplay_watched_actions` không | Extract lấy thêm `video_thruplay_watched_actions`; transform lấy `result` từ field này, gắn `result_type` là `thruplay`, thiếu field thì `result` bằng 0; bỏ cột thô trước khi load. Dữ liệu cũ giữ `video_view` cho tới khi backfill |
| L04 | Chưa phát hành | Hai DAG con chạy song song cùng UPSERT `campaign_metadata`, có thể để lại hai dòng cho một campaign. dbt join làm **nhân đôi `spend`** ở cả hai mart | Tìm bảng metadata được nhiều DAG con chạy song song (`ThreadPoolExecutor`) cùng ghi. Trên BigQuery: nhóm bảng metadata theo khoá UPSERT, tìm nhóm có nhiều hơn một dòng | Giữ nguyên DAG; `stg_campaign_metadata` dùng `qualify row_number()` chỉ giữ một dòng cho mỗi `department`, `account`, `account_id`, `campaign_id`. Raw không đổi |
| L05 | Chưa phát hành | API bỏ hẳn field `actions` khi quảng cáo chưa có tương tác. Cả ngày không dòng nào có thì DataFrame thiếu cột, transform lỗi `Length of values`, DAG con dừng trước metadata và dbt. Dễ gặp ở `today` lúc sáng sớm hoặc tài khoản nhỏ | Tìm `df.get("...", [])` được lặp rồi gán lại thành cột; chạy thử transform với DataFrame thiếu cột API có thể không trả về | `transform_ad_insights.py`, `transform_campaign_insights.py` tạo cột `actions` bằng `None` khi thiếu, vòng lặp sẵn có đổi thành list rỗng |
| L06 | Chưa phát hành | **Lộ `access_token` ra log:** SDK đặt token trong URL, lỗi kết nối in `{e}` kèm URL; `raise ... from e` khiến traceback in lại lỗi gốc, kể cả lỗi 190 có token trong message. Lỗi mạng còn bị coi là không retry | Trong các file extract, tìm `{e}` và `from e`; kiểm tra token có nằm trong URL hoặc params không. Trong log cũ, tìm `access_token=` và `Malformed access token` | 6 file extract: không in `{e}`, dùng `raise error from None`, chỉ in loại lỗi hoặc status, mã và message đã che token; thêm nhánh `RequestException` với `retryable = True` |
| L07 | Chưa phát hành | Metadata không bao giờ retry: DAG đọc `failed_*_ids` / `retryable` từ DataFrame, nhưng extract `raise` ngay. Một ID lỗi làm mất các ID đã lấy và DAG con dừng trước dbt, mart giữ số cũ | Trong DAG, tìm `getattr(df` đọc `failed_*_ids` hoặc `retryable`, rồi kiểm tra extract có thật sự trả về không; tìm vòng lặp gọi API từng ID mà `raise` ngay ở ID lỗi đầu tiên | 4 file extract metadata / creative giữ ID đã lấy, trả ID lỗi tạm thời qua `df.attrs`, bỏ qua ID lỗi vĩnh viễn; DAG đọc `df.attrs` và dừng khi không lấy được ID nào. Response hỏng, vd. trang lỗi HTML (SDK báo `TypeError` hoặc `FacebookBadObjectError`), cũng được retry |
| L08 | Chưa phát hành | Bảng quy đổi thiếu `CONVERSATIONS`, mục tiêu tin nhắn hiện hành. `result` của chiến dịch tin nhắn thành 0 (`unknown`) hoặc lấy nhầm số lead; `messaging_conversations_started` vẫn đúng | So `_MAPPING_GOAL_ACTION` với `AdSet.OptimizationGoal` của SDK đang dùng. Trên BigQuery: tìm dòng có `messaging_conversations_started > 0` mà `result_type` là `unknown` hoặc lead | Thêm `CONVERSATIONS` quy về `onsite_conversion.messaging_conversation_started_7d` ở hai file `transform_*_insights.py`. Dữ liệu cũ sai cho tới khi backfill |
| L09 | Chưa phát hành | Facebook trả trang lỗi HTML lúc trục trặc tạm thời: SDK coi là gọi thành công rồi lỗi khi đọc nội dung, code xếp vào lỗi không retry. DAG con dừng trước metadata và dbt, mart giữ số cũ. Bổ sung cho L07 | Trong các file extract, kiểm tra nhánh retry có bắt lỗi response không phải JSON không; giả lập response HTML với HTTP 200 và 503 | `extract_ad_insights.py`, `extract_campaign_insights.py` thêm `FacebookBadObjectError`, `TypeError` vào nhánh lỗi kết nối, `retryable = True` |
| L10 | Chưa phát hành | `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể tự đổi phiên bản API Facebook (SDK) hoặc lên dbt 2.x (`pip-compile` đã thử kéo dbt 2.0.15) | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit | Ghim `==` 13 thư viện trực tiếp và thêm `dbt-core==1.11.11`, theo đúng bản trong `base.txt` đã kiểm thử; không commit `base.txt`. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L11 | Chưa phát hành | `transform_campaign_insights.py` ghi `None` khi không khớp mục tiêu nên cả cột `result` thành số thực, còn cấp ad là số nguyên. Plugin suy schema từ ngày đầu tạo bảng tháng, nên `result` raw campaign lúc `INT64` lúc `FLOAT64`, và kiểu `result` ở mart campaign đổi theo thời gian. Giá trị không sai | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); trong transform tìm `append(value)` mà không thay `None` bằng 0 | Transform campaign ghi `0` / `unknown` ngay như cấp ad; `stg_campaign_insights`, `stg_ad_insights` ép `cast(result as int64)` để mart luôn là `INT64`. Kiểu `result` ở mart campaign có thể đổi từ `FLOAT64` sang `INT64` |
| L12 | Chưa phát hành | `Dockerfile` chạy `COPY . .` mà không có `.dockerignore`: build bằng `docker build` trên máy chép cả `venv/`, `.git/`, `__pycache__`, `dbt/target`, `requirements/base.txt` và mọi file bí mật bị gitignore (nếu có) vào image. Build context 27.061 mục, image to và có thể chứa bí mật | `Dockerfile` có `COPY . .` mà không có `.dockerignore`; liệt kê file bị gitignore nằm trong thư mục repo trên máy (`git status --ignored`) | Thêm `.dockerignore` dùng chung với `etl_google_ads`. Build context còn 80 mục, vẫn đủ code, `requirements/base.in`, `dbt/` gồm models. Không đổi `Dockerfile` |
| L13 | Chưa phát hành | **Kiểu `spend` lệch giữa các bảng tháng và mart không có đơn vị tiền**, đồng bộ với L14 của `etl_tiktok_ads`. Transform chỉ `to_numeric(...).fillna(0)`: một dòng có `spend` lẻ, thiếu hoặc `-` thì cả cột thành `float64`, thiếu `clicks` thì `clicks` thành `float64`; plugin suy schema theo ngày đầu tạo bảng tháng nên kiểu lệch giữa các tháng. `stg` không cast `spend`, nhánh rỗng lại là `NUMERIC`, nên kiểu `spend` ở mart đổi theo dữ liệu | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); tìm transform không ép kiểu cố định sau `to_numeric`; tìm nhánh rỗng của `stg` có kiểu khác nhánh union; tìm mart có tiền mà không có cột đơn vị | Hai file `transform_*_insights.py` ép `spend` thành `float64`, `impressions`, `clicks`, `result`, `messaging_conversations_started`, `purchase` thành `int64` (làm tròn); `stg_*_insights` cast mọi metric ở cả hai nhánh (`spend` `float64`, còn lại `int64`). 3 file `extract_*_metadata.py` thêm `currency` vào lời gọi `AdAccount` sẵn có (không thêm lượt gọi); `stg_campaign_metadata`, `stg_ad_metadata` lấy `max(currency)` theo tài khoản nên dòng cũ cũng có đơn vị sau một lần chạy; `int_*` và hai mart thêm `currency` cạnh `spend`. Đổi kiểu `spend` mart sang `FLOAT64` và thêm cột là thay đổi data contract (người dùng duyệt). Người dùng dựng lại dataset từ đầu nên không `ALTER TABLE`; nếu giữ dataset cũ thì phải thêm cột `currency` vào mọi bảng metadata trước khi deploy, vì plugin xoá theo khoá rồi mới ghi |
| L14 | Chưa phát hành | `date_start` tính theo múi giờ của từng tài khoản quảng cáo nhưng raw và mart không ghi múi giờ: tài khoản khác múi giờ bị cộng chung theo ngày lệch giờ thực mà không phát hiện được; `main.py` tính MODE theo `Asia/Ho_Chi_Minh` nên `today` có thể hỏi một ngày chưa bắt đầu ở tài khoản khác múi giờ. Đồng bộ với L13 của `etl_google_ads` | Tìm cột ngày lấy theo múi giờ tài khoản (`date_start`, `segments.date`, `stat_time_day`) mà mart không có cột múi giờ đi kèm | Cách làm như `currency` (L13): 3 file `extract_*_metadata.py` thêm `timezone_name` vào lời gọi `AdAccount` sẵn có (không thêm lượt gọi; có trong SDK 25.0.2, giá trị thật chưa kiểm chứng bằng API) và ghi cột `time_zone`; `stg_campaign_metadata`, `stg_ad_metadata` gán `max(time_zone)` theo tài khoản; `int_*` và hai mart đặt `time_zone` ngay sau `year`. Không quy đổi ngày, không đổi cách tính MODE. Thêm cột mart là thay đổi data contract, nên phát hành cùng L13. Bảng metadata đã có phải dựng lại hoặc `ALTER TABLE ... ADD COLUMN time_zone STRING` trước lần chạy đầu (xem lỗi `Cannot add fields` khi chạy L13 trên dataset cũ). Kiểm thử: chạy trọn 2 DAG với API giả, lời gọi `AdAccount` có `name,currency,timezone_name`, metadata có `time_zone`; render Jinja của `stg` với 0 và 2 bảng |

## Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Cách dòng, khoảng trắng thừa, dấu phẩy cuối, thụt lề, nhóm import, docstring 5 ý ngắn gọn | Đối chiếu mục Văn phong code Python ở Phần 1 |
| T02 | Chưa phát hành | Chính tả, câu log, emoji sai trong code và `docs/` | Tìm `extractio `, `Successfull `, `form CLI`, `Writer data`, `🔁`, `due to."` |
| T03 | Chưa phát hành | Đổi `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader`; `{str(e)}` thành `{e}` | Tìm `class internal`, `{str(e)}` |
| T04 | Chưa phát hành | Thêm `from e` cho 15 chỗ `raise` trong `except` ở `main.py` và 3 file backfill, để traceback ghi rõ lỗi gốc | Trong `main.py` và `backfill/`, tìm `raise` nằm trong `except` mà không kết thúc bằng `from e`. Riêng extract có token trong URL thì dùng `from None` (xem L06) |
| T05 | Chưa phát hành | Sửa cấp `parents[...]` ở 22 file để `ROOT_FOLDER_LOCATION` trỏ đúng thư mục gốc repo. Trước đó chạy riêng một file báo `ModuleNotFoundError`; chạy từ `main.py` không bị ảnh hưởng | Tìm `parents[`: file ở gốc phải là `[0]`, file trong thư mục con một cấp phải là `[1]` |
| T06 | Chưa phát hành | Thêm `df = df.copy()` ở `transform_ad_insights.py`, `transform_campaign_insights.py` để không sửa thẳng lên DataFrame của bên gọi | Trong các file `transform_*`, tìm file không có `df.copy()` |
| T07 | Chưa phát hành | Thêm `-> None` cho 8 hàm `main`, `backfill` (3 file), 3 hàm DAG, `dbt_facebook_ads`; viết lại principle docstring 2 từ ở 4 file transform thành 3 đến 5 từ; bỏ khoảng trắng căn thẳng hàng trước `=` ở `_dags_ad_insights.py` | Tìm `def` có `):` mà không có `->`; đếm số từ mỗi principle; tìm `[a-z_]  += ` |
| T08 | Chưa phát hành | Tách `fields` viết thẳng trong lời gọi `api_get` thành biến list ở 4 file extract metadata / creative (8 chỗ); field nằm trong vòng lặp ID được khai báo trước vòng lặp. Field gửi lên API không đổi | Tìm `fields=[` trong file extract |
| T09 | Chưa phát hành | Khối `except` insights ở 2 file `_dags_*_insights.py`: dòng ⚠️ in trước khi xét retry nên lỗi dừng job vẫn hiện ⚠️ và câu lỗi gốc bị in hai lần. Chuyển ⚠️ xuống sau 2 lệnh raise; đổi `extraction` thành `processing` vì khối bao cả transform và load; đồng bộ `non-retryable error`. Lỗi DAG vẫn ghi tài khoản và ngày, lỗi gốc vẫn hiện trong traceback | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; kiểm tra câu lỗi có nêu đúng bước không |
| T10 | Chưa phát hành | Đổi `except:` trống thành `except ValueError:` trong `_infer_df_schema` của `plugins/google_bigquery.py` (thử đổi chuỗi có dấu chấm sang FLOAT64). Trước đó bắt cả `KeyboardInterrupt` và lỗi do bug; kiểu cột suy ra không đổi | Tìm `except:` |
| T11 | Chưa phát hành | Thêm `requests` vào `requirements/base.in`: 6 file extract import `requests.exceptions` trực tiếp (từ L06) nhưng chỉ có nhờ thư viện khác cài kèm. Không ghim phiên bản | So các `import` thư viện ngoài trong code với `requirements/*.in` |
| T12 | Chưa phát hành | Đồng bộ `docs/` với code: `dbt.md` sửa `select` thành `tag:campaign`; `auth.md` bỏ dòng lặp và tên repo cũ `pipeline_recon_ads`; `etl.md` sửa `level`, thêm `AdCreative`, sửa mô tả ép kiểu, bổ sung retry, bảo mật token, cách tính `result`, cluster và khoá `ad_creative`; `dags.md` thêm luồng chạy | So từng câu trong `docs/` với code; tìm tên repo khác và tham số không còn tồn tại |
| T13 | Chưa phát hành | Thêm nhóm `# MacOS metadata` chặn `.DS_Store` vào `.gitignore`. Chưa có `.DS_Store` nào bị git theo dõi | `git ls-files \| grep -i ds_store`; kiểm tra `.gitignore` có chặn `.DS_Store` không |

## Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `required_cols` trong `transform_ad_insights.py`, `transform_campaign_insights.py` chỉ có `date_start`, `date_stop` | Xem mục 8 của Phần 2. Bắt buộc thêm cột có thể làm job dừng oan, vd. ngày 0 impression, 0 spend nhưng vẫn có action do phân bổ chuyển đổi |

Lỗi đã phát hiện nhưng **chưa sửa** nằm ở mục 9 của Phần 2; khi rà soát ETL khác, kiểm tra cả các lỗi đó.
