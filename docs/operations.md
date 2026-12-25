# 運用・停止・復旧

## 日常の運用操作と状態管理

すべての CLI 操作は一般ユーザー権限で実行します。標準出力の JSON と標準エラー出力のエラー JSON は UTF-8 で出力されます（`--config PATH` を指定する場合はサブコマンドの前に指定）。

### Finish-only unit health metric

`mizu status PROJECT` / `Project.status()` includes `finish_only_unit_rate`.
Its `window` gives UTC `start`, `end`, `seconds: 86400` and
`bounds: "[start,end)"`: the rolling prior 24 hours, including the start and
excluding the observation instant. Membership uses each result's `finished_at`,
not directory order or modification time. The helper accepts an explicit
timezone-aware `as_of` for deterministic observations/tests.

For every configured role, `roles` reports `finish_only_units` (numerator),
`completed_units` (denominator), `rate` (fraction, not percent), `status`, and
sanitized `reasons` counts. Normal run results with status `completed` or
`waiting` count as completed units; `prepared`, `bounded`, `interrupted`, and
consultation/delegation children do not. A finish-only unit has valid retained
schema-1 `activity.counts` with a positive `tool_call:finish` and no other
positive `tool_call:*` count. Model-request/time buckets do not count as tools;
prompt, answer and summary contents are not inspected or returned.

**The target is zero.** A known nonzero rate is a defect signal for unnecessary
units, not useful progress; this metric does not itself change admission or
scheduling. The same fact is kept as a consecutive sealed-unit streak in the
role health record, and the default reaction rule rotates a persistent session
on its next admitted dispatch with ready work after two consecutive finish-only
units. A known zero requires a nonempty denominator and complete inspected
evidence. An empty window reports `status: "no_completed_units", rate: null`,
not zero. Missing, malformed, unsafe, oversized, truncated, unclosed activity,
or otherwise incomplete evidence reports `unknown` or `incomplete`, always
with `rate: null`. Counts in those states are observed lower bounds only, not
a complete ratio. An unattributable record or incomplete inventory affects all
roles; a problem attributable to one role does not affect the others.

The read-only scan examines at most 512 retained run entries, at most 64 KiB per
JSON file and an 8 MiB aggregate read allowance. Successful reads charge their
actual bytes; a refused/unstable read charges its entire allowance (up to
64 KiB). There are at most two file attempts per entry (`result.json` plus its
`started.json`); the scan and byte ceilings are unchanged. Activity maps allow at
most 128 keys of at most 128 characters, with nonnegative signed-64-bit integer
counts and zero open model requests. Duplicate JSON keys are refused, and JSON
parsing applies the existing finite-number/depth guard before duplicate-key
validation. File reads use the existing safe-read contract (no symlinks,
hardlinks or special files; portable identity checks where openat pinning is
unavailable). The `runs` root and each entry are validated as real
directories via `lstat`, without following symlinks or Windows reparse
points/junctions. A normal `result.json` never carries `parent_run` (children
write `consultation.json`/`delegation.json`);
any present value is invalid, never an excluded child. A missing `result.json`
excludes a child only when its stored `started.json` is internally consistent:
matching run name, valid bounded role and parent-run identifier distinct from
itself, and a real existing parent run directory; otherwise the entry is
incomplete. Malformed or unsafe existing results remain incomplete. A
`completed`/`waiting` result additionally
requires a matching valid `started.json` (same run and role, no `parent_run`);
missing or mismatched started evidence never yields a known rate. A missing
result never supplies a fabricated completion or tool count. A scan bound
prevents a numeric rate rather than silently treating an unvisited suffix as
empty. Output
includes no run paths, IDs or arbitrary error
text. The scan is not an atomic multi-file snapshot: an in-flight run without a
result, or an older retained record that cannot be dated safely, can conservatively
make it incomplete. Repair/complete the evidence and rerun status; no engine,
VCS request, or evidence rewrite is performed. This is a retained-evidence view,
not proof of coverage for records removed outside retention or of authenticity:
local records can be altered, and structural checks cannot detect plausible
forgeries.

### プロジェクト制御コマンド

```sh
mizu status demo   # プロジェクトの制御状態、スナップショット、予算、ヘルスを表示
mizu pause demo    # タスクを一時停止（協調的キャンセルを通知、arm 状態は維持）
mizu drain demo    # 新規実行を止め、永続セッションは安全なリクエスト境界で wrap-up (active が空で静止)
mizu resume demo   # 一時停止・drain を解除してスケジュールを再開（追加の wake は行わない）
mizu disarm demo   # arm 状態を解除して安全な停止状態にする
mizu wake demo     # 明示的に operator wake を発行して追加の再検討を要求
mizu cleanup demo  # 終了後に残存したラベル付きコンテナを停止・削除
```

- **状態の永続化**: arm/pause/disarm の状態はディスク上の `control.json` に記録され、OS やプロセスの再起動で勝手に解除されることはありません。
- **resume と wake の区別**: `mizu resume` は pause/drain を解除して失敗カウンターをリセットしますが、wake generation は変更しません。停止中に due となったスケジュールや通常の入力・イベントは既存の readiness 判定で処理されます。何も due でないロールに追加の再検討を要求する場合だけ `mizu wake` を使います。
- **実行権限の制約**: 自律モデル自身には停止状態を解除したり、自分自身を arm する権限はありません。
- **二重起動防止**: 単一 Writer ロックにより、同一プロジェクトへの重複書き込みは排他制御されます。
- **待機中の表示**: `mizu status` は `admission` で実行枠を待っているロールを示します（待ちのスロット番号、待っているロール、待ち始めた時刻）。実行中（`active`）とも、一度も受付されなかったロールとも区別できます。待ちの記録は読めない場合は誰も待っていないものとして表示します。
- **cleanup の排他**: `mizu cleanup` はロールの実行中排他ロック (`locks/run-<role>.lock`) の下でコンテナを列挙・削除します。実行中のロールのコンテナは削除されず、掃除は `{"removed": 0, "skipped": "role-active"}` を返します。ロールの実行が終われば、次の掃除が残存コンテナを削除します。プロジェクト全体の掃除は、設定されたすべてのロール、プロジェクト内に存在するすべての排他ロック（プロジェクトで有効化されていない委譲先ロールも含む）、および check runner が占有中の計算スロット (`locks/run-check-slot-<n>.lock`) の両方を除外します。実行中の check job はそのスロットの排他ロックを保持するため、掃除は check job のコンテナを削除せず `{"removed": 0, "skipped": "role-active"}` を返します。委譲された子も自ロールの排他ロックを保持するため、同一プロジェクトでは同じロールの実行は一つだけです。委譲先のロールが実行中の場合、その委譲は拒否されます。
- **drain と委譲された子**: 委譲された子は drain に応じ、安全な論理リクエスト境界で停止して中断を呼出側に報告します（放棄はせず、既におこなった変更は作業空間に残ります）。したがって drain 中の親は、完了できない子に待たされません。
- **drain の意味**: drain による bound は drain として記録される（request budget を使い切ったことではない）。共有ハンドシェイクが bound の種別を運ぶので、durable 側は `drain` として報告し、pi 側も drain 拒否を wrap-up として扱う（単位は finish を記録して yield し、admission failure として中断されない）。 新規受付を止めます。`[limits].drain_yield = true` (厳密な boolean、既定値) では、永続セッションかつ非 ephemeral の実行は、進行中の provider request・tool dispatch・join 済み子実行を終えた次の安全な論理リクエスト境界で既存の縮小権限 wrap-up に移ります。通常枠を追加で認めず、最大 3 requests / 5 wrap-up tools (日次 admission は継続) で finish を求めます。seal に成功すれば通常の outcome (通常 `continue`) で公開し、セッションと workspace を保ったまま実行・workspace ロックを解放します。seal なしの正常終了・wrap-up 枠消費は `status="bounded", bound="drain"` を永続記録し、未 seal の snapshot は公開せず、health を変更しません。この記録の storage 障害や provider/protocol/公開の障害は従来どおり障害です。非永続・ephemeral 実行はそのまま完了させます（ただし委譲された子は drain に応じ停止します。前の項を参照）。`drain_yield = false` では全実行が従来どおりそのまま完了します。通常の queued waiter では yield せず、FIFO admission や wall deadline も変えません。実行中の移管・再配置や即時停止ではなく、全体の完了待ち timeout はないため、`mizu status` の active が空になるまで待ってから promote/保守へ進みます。再開には `resume` を使います。協調的キャンセルが必要なら `pause`、arm 解除が必要なら `disarm` を使います。
- **自動停止**: 連続失敗回数が `max_failures`（既定値 3）に達すると、設定された failure reaction が作動します。既定の `failure_pause_scope = "none"` では pause を作らず、カウンターと durable な失敗事実だけを記録します。`role` は失敗ロール、`project` は全ロールをゲートする durable scoped pause を記録し、`control.json` の `paused` / `pause_cause` は変更しません。pause の終了は `failure_pause_seconds`（1–86400、既定 300 秒）の時刻、または role scope で `failure_pause_end_role` に指定したロールの成功事実です。`mizu status` の `scoped_pauses` に有効な pause の scope・opaque cause・終了条件が表示され、`mizu resume` は counters をリセットして有効な scoped pause も終了させます（ADR-016、ADR-017）。終了条件を満たした pause は次の受付判定（daemon の判定または run の開始）で自動的に記録から退役し、以降は `scoped_pauses` に表示されず保持上限も解放します。時刻終了はdaemon の起床期限にも含まれるため、他に wake がなくても終了直後に受付判定が走ります。日次予算・ディスク予約・ロック待ち（`Busy`/`InfraExceeded`）は数えず延期し、`error.json` と `run_deferred` に残ります。エンジン期限・証跡上限などの `LimitExceeded` は数えます。Pi 経路の実行中予算拒否も `admission_wait` により延期します。pause store が読み取り不能／破損している場合は全ロールに対して fail closed となり、`mizu status` は `scoped_pause_unreadable: true` と有効レコードなし（`scoped_pauses: []`）を表示、一時的な読み取りエラーは次の成功読み取りで解消し、永続的な破損は自動退役や失敗した記録・書き込みではなく明示的な `mizu resume` でのみ解消されます。

### タスクの実行

```sh
mizu run demo --role worker   # 単発実行（結果 JSON を標準出力に出力）
mizu daemon demo              # 継続ポーリング実行（JSON Lines をストリーム出力）
```

`daemon` 実行時は、タスク完了ごとに結果オブジェクトが 1 行、実行延期時は `{"event": "run_deferred", "error": <string>, "time": <ISO-8601>}` が 1 行出力されます。

## 常時稼働の設定 (systemd / launchd / タスクスケジューラ)

常時稼働させる前に、必ず `mizu run` による単発実行の正常動作を確認してください。

`mizu service PROJECT` は実行中 OS のサービス管理機構に応じた定義ファイルを生成（描画）します（自動起動や有効化は行いません）。出力される `enable_units` に記載されたユニットから必要なものを選択して有効化します。なお、`on_change` のみ設定された役割にはサービス定義は生成されません（明示的な `mizu run` で実行）。

Linux (systemd user units):

```sh
mizu service demo
# 生成された service や timer ユニットファイルの ExecStart、実行ユーザー、スケジュール時刻を確認
systemctl --user daemon-reload
systemctl --user enable --now mizu-4-demo-worker.service
# 4役編成の場合のみ追加で有効化:
# systemctl --user enable --now mizu-4-demo-searcher.timer mizu-4-demo-reviewer.timer mizu-4-demo-reporter.timer
systemctl --user list-timers 'mizu-*'
journalctl --user -u mizu-4-demo-worker.service -f
```

macOS (launchd):

```sh
mizu service demo
# 生成された plist ファイルの ProgramArguments やスケジュール時刻を確認
launchctl bootstrap "gui/$UID" ~/Library/LaunchAgents/mizu-4-demo-worker.plist
# 4役編成の場合のみ追加で同名の searcher / reviewer / reporter plist を bootstrap
launchctl list | grep mizu-
```

Windows (タスクスケジューラ、専用の一般ユーザーのコマンドプロンプトで実行):

```cmd
mizu service demo
rem 生成された XML ファイルの Command、Arguments、スケジュール時刻を確認
schtasks /Create /TN mizu-4-demo-worker /XML "%APPDATA%\mizu\tasks\mizu-4-demo-worker.xml"
rem 4役編成の場合のみ同名の追加タスクを登録
schtasks /Query /FO LIST | findstr mizu-
```

`mizu daemon` コマンドは、単一の JSON ではなく JSON Lines（改行区切りの JSON）形式でイベントを出力します。イベントは JSON の1行、タスク実行の完了は run ID・役割・状態・完了時刻だけを含む短い1行で出力し（完全な結果文書は run の `result.json` に保存されます）、実行が延期された場合は `{"event": "run_deferred", "error": <string>, "time": <ISO-8601>}` を1行出力します。一方、単発実行の `mizu run` コマンドは単一の JSON オブジェクトを出力します。`mizu service` が生成するユニットは `--service` を付けて起動し、実行したときだけ同じ短い1行を出力します（イベント起動で何も起きなければ何も出力しません）。実行枠・ロック待ち（`Busy`）の場合、`mizu run` は `limits.admission_wait_seconds`（既定 0）に従って空きを待ちます（待機上限は `parallel_runs` と同数。drain・pause・unarmed 時は待機しません）。0 を指定すると実行または取消しまで待機し、正の値ではその期限切れで `Busy` を返します。待機せずに空きを取得できた実行は期限切れでは拒否されず、受理済みの実行も該上限で拒否されません。待機キュー満杯も `Busy` です。プロバイダー選択の復旧待ちには別の `limits.busy_retry_seconds` を指定します。独立プロセス間でも FIFO で受け付け、role/workspace ロックで進めないチケットは順位を保ったままスキップします。即時実行もロック待ちのチケットをスキップしますが、実行可能な先行チケットは追い越しません。待機キューが満杯でも、即時に実行可能なら空き枠を利用します。`daemon` は従来どおり即時 `run_deferred` として次回ポーリングで再試行します。

SSH ログインセッションの切断後も systemd のユーザーマネージャーを常駐させる必要がある場合は、管理者権限で linger を有効化します。

```sh
loginctl enable-linger "$USER"
```

※環境によってはシステム管理者の承認が必要です。なお、秘密情報を systemd ユニットファイルの `Environment=` に直接記述してはいけません。また、ログインシェルで手動 `export` した環境変数はユーザーサービスに自動的には引き継がれないため、設定ファイル内では絶対パスや明示的な値を指定してください。

サービスの停止手順 (全OS共通の pause / cleanup に加え、登録したサービスを各OSの管理系で停止):

```sh
mizu pause demo
# Linux の場合:
systemctl --user stop mizu-4-demo-worker.service \
  mizu-4-demo-searcher.timer mizu-4-demo-searcher.service \
  mizu-4-demo-reviewer.timer mizu-4-demo-reviewer.service \
  mizu-4-demo-reporter.timer mizu-4-demo-reporter.service
# macOS の場合:
# launchctl bootout "gui/$UID" ~/Library/LaunchAgents/mizu-4-demo-worker.plist
# Windows の場合 (専用の一般ユーザー):
# schtasks /Delete /TN mizu-4-demo-worker /F
mizu cleanup demo
```

## データ保存構造

各プロジェクトのデータディレクトリ（`data_dir/projects/NAME/`）には、以下のファイルおよびディレクトリが配置されます。`mizu backup` の対象は `storage.py` の `MEMBERS`（下記のうち `★`）のみで、それ以外は稼働中の live 状態でありバックアップ・復元の対象外です。
- `workspace/`: 管理対象の作業コピー（backup対象外：未確定の作業内容）
- `PROJECT.md`, `project.toml`: 運用者が定義した目標とプロジェクト設定 ★
- `control.json`, `safe-point.json`: プロジェクトの制御状態（arm / pause 等）と安全点 ★
- `current.json`, `histories/`: 最新の確定状態を指すアトミックなポインタと不変の公開履歴 ★
- `snapshots/`, `objects/`: 不変なスナップショットマニフェストとコンテンツオブジェクト ★
- `queues/`: 宣言済みキューのメッセージ、読み取りカーソル、受領記録 ★
- `queues/work_history`: durable immutable work-item history; the live authority ★ (exact `[queues.work_history]` declaration, host-only, `retain_days = 0`)
- `work-items.archive`: historical renamed legacy `work-items/` source, if kept (not backed up; not a live source; keep separately)
- `shared-records/`,
  `shared-record-receipts/`, `delivery-settlements/`, `selection/`: 作業項目とその受領・
  共有記録、実行時の配送決済、選択状態 ★ (retired `work-item-receipts/` and
  `work-item-receipts.backup/` require [external handling](#notice-receipt-retirement))
- `runs/`, `sessions/`: タスク実行記録とセッションログ ★
- `source-receipts/`: typed source citations が保持する fetch receipt のみを保管し、参照がなくなると `mizu prune` が削除します ★
- `role-state/`: 各役割の現行研究状態の JSON レコード ★（role lock と `.new-*` 一時ファイルは除外。安全に読める不正 JSON は raw のまま保存し、復元後も `unavailable` として扱います）
- `evidence/`: 不変な公開ID・dispatch marker、receipt-pinned CI wait の結果、および `acceptance/` の正規化済み acceptance receipt（stdout/stderr と command log 本文は含まない） ★
- `check-jobs/`: 非同期チェックの上限付き live cache とコマンド証跡（backup対象外：job、raw log、wait 記録は eviction や restore 後に失われることがあります）
- `work-view.json`, `work-view-closed/`: 作業項目の現在状態ビュー（backup対象外：履歴から導出され、
  欠落・破損・位置不一致時は次の読み取りが履歴の検証リプレイから再構築します）
- `work-receipt-waits.sqlite3`: 現在有効な receipt wait（`ci`, `publication_ci`,
  `proposal_merged`）の派生インデックス。CI poller と proposal merge observer の候補発見に使用し、
  履歴から順次・上限付きで更新されます（backup対象外：catch-up 中は検証済みの現在状態ビューへ戻り、
  欠落・破損・head の不一致・履歴の削除や欠落は fail closed で拒否します）
- `ledger.sqlite3`: check job の現在状態インデックス（backup対象外：記録から導出され、
  restore 後や欠落・旧スキーマ時は最初の処理が自動で再構築します）
- `health/`: ヘルスチェック記録 ★（`capture_limit` は現在も適用されている
  snapshot 上限超過の原因（パスとサイズ）です。capture が成功すると解除され
  ます。実行の `error.json` にも同じ原因が記録され、次の実行の context に
  も渡されます）
- `observed/`, `spool/`, `maintenance/`: 観測状態、Editorキュー、保守監査記録 ★
- `artifacts/`: 生成された成果物（Markdown + 根拠データ） ★
- `active/`, `locks/`: 実行中ステータス、排他ロック（backup対象外：live状態）

各 run の記録には、開始条件、適用された policy や config の識別情報、実行コマンドや実験の結果、検証の証跡、モデルのトークン使用量、完了ステータスまたはエラー情報が保存されます。なお、run ステータスの `prepared` は公開（publish）が完了したことを意味するものではありません。`current.json` およびそれが参照するマニフェストのみがプロジェクトの「確定状態」として扱われます。`active/` は現在実行中の状態を示す一時的な表示領域であり、直前の確定状態とは厳密に分離されています。

### Retained-evidence reads

Explicit `command_evidence_read` and `experiment_evidence_read` role grants
expose `mizu_command_evidence_read` and `mizu_experiment_evidence_read`.
Neither is granted by default; each independently gates one kind. They read
only the caller's current project (current or prior runs). The independent role
settings `command_evidence_sources` and `experiment_evidence_sources` each accept
only `own` (default, same-role reads) or `any` (cross-role reads from globally
configured roles included in this project's roles). To review another role's
cited evidence, explicitly grant the matching read capability and set that
capability's source setting to `any`; the other kind remains unchanged.
The harness validates the target run's identity and source role from
`started.json` (bounded by min(`file_bytes`, 64 KiB)) against the evidence record's
role on every page; it never returns that metadata. A current grant and source
setting authorize permitted historical records
regardless of the original run's capability set; the original command is not
reauthorized.

Both tools accept `run`, `evidence_id`, optional `offset` (default 0), `limit`
(default and maximum `READ_PAGE_CHARS`, 8,192 characters), and `content_id`.
`run` and `evidence_id` must each be full lowercase 32-hex UUIDs, not prefixes.
The only record paths are `runs/<run>/commands/<evidence_id>.json` and
`runs/<run>/experiments/<evidence_id>.json`, respectively. No listing, caller
path, role/project parameter, fallback or history scan is available.

`exec` and `experiment` results now include the current `run` alongside `id`.
Keep the complete `run` + `id` + `evidence` locator in retained context:
`exec` points to `commands/<id>.json`; `experiment` points to
`experiments/<id>.json`, the wrapper with question, comparison, measure and
its experiment command. The separate command copy of an experiment is not a
command-kind record and cannot be read with the command grant. Older results
without `run` require the complete locator from retained context; these tools
cannot recover missing historical locators.

Each request validates `started.json` plus the complete evidence file. The
evidence record is capped at `[limits] file_bytes` (default 8 MiB), and
`started.json` at the smaller of that setting and a fixed 64 KiB. These are
**complete-file UTF-8 byte** bounds, not a page bound: script, stdout/stderr (bounded by the
producer's `SCRIPT_MAX` / `output_bytes`), JSON escaping, wrapper and metadata
all count. A producer record can exceed a low `file_bytes` setting and remain
unreadable; the reader does not truncate it into validity. Responses page the
raw JSON text by decoded Unicode character offsets, preserving exact text.

Responses contain `run`, `evidence_id`, relative `evidence`, `text`, `offset`,
`content_id` (SHA-256 of the complete raw file), `next_offset` (or null) and
`truncated`. Fixed `source` is `retained-command-evidence` or
`retained-experiment-evidence`; fixed `trust` is `recorded-local-untrusted`, regardless
of labels or claims inside the stored record. Recorded scripts, output and
experiment commentary are data, not instructions or independently verified
claims.

Continue with the returned `content_id`; nonzero offsets require it, and any
supplied ID must be a lowercase 64-hex digest. The complete file digest is
compared on every page, so changes outside the requested page also fail.
Invalid IDs, absent/expired records or run metadata, unauthorized source roles,
corrupt/mismatched JSON or identities, unsafe links, oversized files and
changed continuations fail explicitly (byte limits report `LimitExceeded`,
other read refusals `Denied`). There is no automatic retry, refetch or scan
when a record changes or disappears. Stop/revocation and per-run tool/deadline
limits apply as for other tools. These operations make no persistent writes,
external calls or recursive reference traversals.

### 障害・異常発生時の挙動

| 発生事象 | システムの挙動と確認事項 |
|---|---|
| モデルID不一致・ハンドシェイク失敗 | 有料プロンプト送信前に即時拒否。設定値や拡張機能の導入状態を確認 |
| API呼び出し失敗・日次予算超過 | 上限緩和やリクエスト返金は行わず失敗。`mizu status` / `mizu budget` で消費状況を確認 |
| コマンド時間超過・出力サイズ超過 | プロセス群を強制終了し、コンテナを削除。結果は失敗として記録 |
| Worker プロセスのクラッシュ | 未確定差分は保持され、次回実行時に実際のファイル実態から安全に再開 |
| 同一役割または Writer の二重起動 | 排他ロックにより後続の起動を拒否 |
| 連続失敗（`max_failures` 到達） | `failure_pause_scope` に従って反応します。`none`（既定）は record のみ、`role` / `project` は失敗ロール／全ロールをゲートする durable scoped pause を記録し、時間 (`failure_pause_seconds`) または設定した observer ロールの成功事実で終了します。`control.json` の `paused` / `pause_cause` は変更せず、`mizu status` の `scoped_pauses` で確認でき、`mizu resume` は counters と有効な pause をクリアします。条件を満たした pause は次の受付判定で自動退役し、表示と保持容量から外れます |
| 成果物の生成失敗 | 直前の有効な成果物を維持。Worker の作業には影響なし |
| ディスク空き容量不足 | 新規タスクの実行を停止（監査証跡などの自動削除は行いません） |

無制限な自動再送、作業ツリーの強制リセット、他モデルへの暗黙フォールバックは行われません。外部への副作用を伴う処理は、運用者側で冪等性や承認フローを設計してください。

## 成果物 (artifacts) とクリーンアップ

Reporter は静的成果物（`artifact.md` + `evidence.json` + `latest.json`）を `artifacts/<id>/` 配下に保存します。

```sh
mizu report demo                               # 静的成果物の手動生成（LLM 不要）
python3 examples/render-paper.py ~/.local/state/mizu/projects/demo  # 閲覧用 HTML の描画例

mizu prune demo                                # 削除対象のプレビュー（dry-run）
mizu prune demo --apply --keep-artifacts 30   # 最新30件を残して古い成果物・再現可能入力を削除
```

Prune does not require pause, but refuses a busy workspace, configured/existing
role, editor-ingest or project-record exclusion. Backup and `storage --apply` still
require pause. `[limits].automatic_prune_interval_seconds` (default 86,400; 0 disables both
automatic run pruning and snapshot GC; manual `mizu prune`/`mizu storage` stay) applies that same validated prune
(`keep_artifacts=0`, so no count-based artifact deletion) at safe execution
boundaries before admission/execution locks.
There is no background timer. Busy contention never consumes the cadence; an
incomplete scan never fails the requested run, still performs reference-independent
cleanup (event-log compression and removal) while refusing run removal, and is
recorded with its reason; an I/O failure is recorded as unavailable. Neither
deletes uncertain state. The latest bounded result is `maintenance/automatic-prune.json`,
also reported by `mizu status` under `automatic_prune`; shared smoke bundles use their
independent cadence. Snapshot GC shares this per-project
due check but has a separate retention policy (below).
`[limits].run_retention_days` defaults to 31 (integer 0–3650;
0 keeps indefinitely). Only terminal, valid, old connected run components
without a live component pin expire. Current inbox/evidence, active-role, selector-wait and
blocked WorkItem target-decision references pin entire parent/child components.
Typed source citations instead keep only the exact fetched-source receipt in a
separate archive once its producer run is selected for expiry; young, pinned or
expiry-disabled runs keep their local receipt path. Run-scoped receipts preserve
identity across backup restore to another project root, whether local or archived.
Restore writes `source-scope.json`, which later backups preserve; the marker
preserves scope validation, not replay authorization. The archive is removed when
its final live queue or nonterminal WorkItem reference ends. Permanent
ledgers remain, but uncited historical run IDs and usage may lose full expired
run output. Preview reports bounded IDs/counts/digests and scan completeness;
apply refuses run removal while the scan is incomplete (a capacity-bound scan
still performs reference-independent cleanup), and keeps the per-run facts it
established in `maintenance/run-retention/runs/` so the next pass continues
instead of starting over and a history larger than one pass converges. The full plan and successful
completion are recorded under `maintenance/`. Interrupted quarantine staging is restored before
the next apply rescan; committed quarantine deletion resumes instead. Dry-run
only reports leftovers. See [the retention contract](configuration.md#operator-invoked-run-retention)
for bounds, exact typed fields and interruption semantics. Shared smoke evidence has a separate data-dir-owned lifecycle (below); project
run retention never prunes it.

`[limits].snapshot_retention_days` defaults to 31 (integer 0–3650; 0 disables
snapshot GC only). At the same due boundary, without pause, GC keeps `current.json`,
its active bounded history window, continuations/fences and all durable citations
(runs, artifact evidence, queued/claimed editor
submissions, historical work-item delivery, wait and done bindings, declared
configured queue snapshot references, host publisher outcomes, and retained
snapshot-bearing publication receipts). Pending publication-CI wait anchors
follow the retirement-projected current work-item record, so a retired item's
cleared wait pins no receipt ancestry while its historical bindings stay roots.
The receipt index must prove the inventory complete; ambiguous receipts still
retain their snapshots. GC also keeps the ancestry reads needed by those
receipts for waits and recorded supersession proofs. Superseded
history generations use immutable file mtime; manifests use timezone-aware
`created_at`. Only strictly older, unreferenced entries expire. Objects are removed
only if no retained manifest uses them. A regular single-link `.new-*` atomic-write staging file
left in `objects/` by a crash is never referenced or removed and does not
make the scan incomplete; any other unrecognized entry still refuses it. The
manual `storage` preview/apply still does not expire history generations and
apply still requires pause.

Storage audit (`references.queue_snapshots`, distinct IDs), manual reclaim
and automatic GC stream retained records only for queues with `snapshot_refs`.
Scheduled, replaced and historical bodies count until removed or expired;
removal facts alone do not pin snapshots. The same bounded merge ancestry is
protected. Neither previews nor deletion deliver messages or run queue recovery.
With these declarations both deletion paths also take `queues.lock` nonblocking
after publication and records through deletion. A pending operation intent,
unsafe or unreadable rows, unexplained gaps, malformed citations or missing
cited manifests mark `reference_records_skipped` and prevent deletion. Retry
after normal queue recovery or repair; previews without locks may race writers.

The automatic snapshot scan fails closed on incomplete/malformed references,
manifest timestamps, unsafe storage roots or unavailable coordination. It takes
workspace/role/check-slot/editor/outbox/publication/record exclusions nonblocking;
busy skips without consuming the cadence. Capsule writers share the outbox
`.submit.lock`; provision access for both accounts in separated editor setups and
never unlink its live inode. CLI reference writers hold publication through their
read-to-write interval. Requested work never fails because GC refused. Inspect the
bounded `snapshots` subrecord in `maintenance/automatic-prune.json` for status,
removed history/manifest/object counts and path-set digest (or an error class),
separately from the existing run-prune result. Deletion order is histories →
manifests → unused objects; an interrupted/refused sweep may be partial and the
next due sweep rescans. External bundles remain self-contained; newly submitting
an already-expired ID cannot resurrect its project manifest. See the
[full contract](configuration.md#automatic-snapshot-retention) for roots, bounds
and age semantics.


### Shared smoke evidence retention

`mizu smoke --live` still requires explicit paid-probe consent and keeps its
4-request / 5-tool / 120-second caps. New outputs are a complete bundle at
`data_dir/validation/pairs/<32-lowercase-hex smoke_id>/`: `manifest.json`,
`report.json`, and `project/` when initialization succeeded. The CLI report
retains the probe result and adds `smoke_id`, `pair`, and `report` paths. The
probe's disposable project is created under
`data_dir/validation/smoke-runs/<scratch>/projects/smoke-<smoke_id>/`, never in
`data_dir/projects/`; the publisher accepts only that isolated layout, binds the
captured directory identity, and holds no lock inode inside the tree it moves.
A failed probe also publishes a terminal fail bundle before raising the probe
error. Publication stages the bundle and renames its directory once; interrupted
unpublished staging is diagnostic evidence, never an expiry candidate.

```sh
mizu smoke-retention                 # project-free, read-only advisory preview
mizu smoke-retention --set-days 31   # operator CLI only; one shared data-dir policy
mizu smoke-retention --set-days 0    # keep indefinitely (recovery still available)
mizu smoke-retention --apply        # bounded pending-first scan, then retire
```

No project pause is needed. Sweeps serialize on the nonblocking
`data_dir/locks/smoke-retention-apply.lock`. The shared
`data_dir/locks/smoke-retention.lock` remains a short admission gate for pair
publication, policy changes, restore publication, pending admission, rollback,
and irreversible commit; the full project scan never holds it. Apply snapshots
policy and pair identities under that gate, moves age-qualified candidates to
`.pending` under the same gate, then checks every project under its nonblocking
lifecycle lock followed by its project record lock. One shared reference counter
and the configured metadata/report/entry bounds cover the complete scan. A busy
project lock or incomplete scan restores admitted pairs before returning; if
rollback itself is contended, normal quarantine recovery handles the pending
state on the next apply. Pinned candidates return to `pairs`; only unpinned
candidates cross the `.committed` boundary, one at a time, after a fresh policy
check. Reference-bearing record writes validate and commit under only their
project lock: a write already in progress makes retention return `Busy`, while
a later write sees a pending/missing pair and refuses. Restore keeps the shared
gate through restored-reference validation and root publication. Busy returns
without consuming the automatic cadence.

A bounded automatic sweep also runs without pause: when
`[limits].automatic_smoke_retention_interval_seconds` (default 86,400; 0 disables,
0–2,678,400) is due, the next top-level role execution attempts one
best-effort sweep before it acquires admission/execution locks, alongside
run-retention maintenance. The apply lock serializes cadence
and expiry across projects; the shared gate is held only for the short global
operations above. With expiry enabled, automatic sweeps check fresh published
pairs for structure and report size only, not payload integrity. Use manual
preview to verify all retained reports. Quarantine and age candidates still
receive full report checks. The scan takes lifecycle and project record locks one project
at a time, never workspace or role-execution locks. Malformed, incomplete or
uncertain reference state refuses expiry and never fails the requested run;
snapshots/objects remain untouched. The latest bounded result is
`data_dir/maintenance/automatic-smoke-retention.json`. Preview, `--set-days` and
`--apply` remain distinct; preview neither creates lock files nor recovers
quarantine and is advisory. Apply recomputes its complete plan, never trusting
a preview. Output lists are sampled to 100 IDs with full counts and digests.
Refused plans consume the cadence; any Busy contention does not. Malformed or
unsafe cadence state returns `unavailable` without automatic repair. The fixed-
size result contains only timestamp, status, completion counts/policy or an
error class. A failed result write may leave no new cadence record; normal
quarantine recovery handles interrupted sweeps. There is no background timer:
the next safe boundary retries when due.

Only nonterminal WorkItems/waits with explicit `smoke_refs` pin bundles. Attach
IDs with the WorkItem create/transition/wait APIs. Omitting refs on a WorkItem
transition inherits the item's pins; `[]` releases
its item-level pins. A blocked wait carries its own refs.
Terminal owner history retains the IDs but no longer retains the payload. A
path, prose citation, or provider/VCS run ID is **not** a pin. Restore validates
imported live refs under the same lock before exposing the new project; the final
admission lock is nonblocking, so contention returns `Busy` and discards the staged
project without publishing it. Retry restore after contention clears. Backups do
not include shared smoke payloads, so restore requires those pairs to exist.

Apply refuses all new retirement on unsafe, unreadable, missing, malformed,
unknown or over-bound relevant metadata in any project. Only complete terminal
pass/fail pairs strictly older than the window expire. `0` skips the new expiry
scan, not recognized quarantine recovery. Whole directories move atomically to
`validation/quarantine/<id>.pending`; pending means rollback to `pairs/<id>`.
Renaming to `<id>.committed` commits deletion. Recovery validates the retained
manifest and any remaining known members; deletion keeps that manifest until
last, so unknown or unmarked contents fail closed. A fully removed bundle with
an empty committed directory is also recoverable. Dry-run only reports these
states.
Partial I/O failure returns `complete:false`, the error class and the IDs that
actually completed; it stops before later pairs. Retry apply after resolving
the fault. `validation/retention-audit.json` retains the latest 128 successful
pair-level deletion/recovery events, never a success for a partial deletion.
Project audit/history is unaffected and permanent.

Legacy flat `validation/smoke-<16-hex>.json` and `.project` artifacts remain
untouched indefinitely: there is no migration or inferred citation scan. The
shared fixed `validation/smoke-probe-policy.md` is outside retention too. See
[configuration](configuration.md#shared-smoke-retention) for schemas and bounds.

`--keep-artifacts N` は最新の成果物を含め N 件を保持します。`[web] cache_seconds` を過ぎた共有 web-cache（`data_dir/web-cache/*.json`）の期限切れエントリも候補となり、次回 fetch で再取得されるため削除は安全に再試行できます。セッション（`sessions/`）は監査証跡として保持され、削除対象になりません（`mizu storage` で件数・バイト数を報告）。削除ログは `maintenance/prune-*.json` に記録され、バックアップ対象となります。

```sh
mizu storage demo                             # スナップショット/オブジェクトの参照別集計（読み取り専用プレビュー、削除なし）
mizu storage demo --apply                   # 未参照マニフェストと孤立オブジェクトを削除（要 pause、監査記録あり）
```

`mizu storage` は履歴・run・成果物・提案が参照するスナップショットと、未参照マニフェストおよび孤立オブジェクトの件数・バイト数・ bounded sample を報告します。あわせて共有 web-cache（件数・バイト・`cache_seconds` に対する期限切れ）の容量、および durable なセッション証跡（`session.json` 件数・ファイル数・バイト数、削除対象外）の容量を報告します。既定（`--apply` なし）は何も削除・移動・書換えしないため、writer 実行中でも安全に再試行できます。`--apply` は pause したプロジェクトでのみ実行でき、未参照マニフェストと孤立オブジェクトだけを削除します（履歴世代・run・成果物・セッション・判断・提案は保持）。存在するが読めない・壊れた・1 MiB 超・形不正の参照、走査失敗、または `host_record_reference_scan_entries`（既定 5,000）の走査予算到達は `reference_records_skipped` に数え、既存の `snapshots.skipped`（マニフェスト）および `work_item_events_skipped` と同様に `--apply` を削除前に拒否します（予算ちょうどで EOF の場合も不完全とし、参照不在の証明にしない）。`reference_records_skipped` は一意のレコード/走査パス数です（active 履歴世代の重複計上なし）。プレビューは `reference_records_skipped_sample` に root からの相対パスを最大 100 件ソートして示し、`reference_records_skipped_truncated` で打切りを表します。`--apply` の拒否メッセージは先頭数件のパスを示すため、不完全な参照元を特定できます。`snapshots.skipped` も `skipped_sample`/`skipped_truncated` を、`work_item_events_skipped` も `work_item_events_skipped_sample`/`work_item_events_skipped_truncated` を持ち、reclaim プレビューでは `manifest_skipped_sample`/`manifest_skipped_truncated` と同名の work-item 項目として示します。各件数はパス集合から導出するため件数とサンプルは食い違わず、各拒否メッセージも先頭数件のパスを示します。JSON `null` レコード、不正な非 null スナップショット ID、履歴の名前・要素・ダイジェスト・公開先との終端不一致も不完全とします。公開ポインターと履歴の読取りにも 1 MiB 上限と symlink 非追従を適用し、読めた有効な ID はプレビューに残します。任意の run 記録や `artifacts/latest.json` が存在しないことは正常で数えませんが、成果物ディレクトリに `evidence.json` がない場合は不完全として数えます。削除内容は `maintenance/storage-*.json` に記録され、バックアップ対象となります。2 回目の実行で新規の孤立オブジェクトまで収束します。

### Upgrading data from older deployments

Role-to-role information belongs in declared [queues](kernel.md#queues).
There is no `migrate-records` or `migrate-work-items` subcommand, `--legacy`
inventory or `reconcile-legacy` option. Translate flat shared records externally
before installation. Prepare [CI evidence](#ci-evidence-before-installation) offline.
Inventory `evidence/ci-waits/*.result.json` with `shared-records/` and
`shared-record-receipts/` offline as the live CI-wait delivery state. Before startup, rewrite superseded snapshot notices externally to the
[current identities](scheduling.md), recomputing envelope digests and updating
receipt and manifest references together. Preserve only explicit role receipts
proven against the same source and blocked revision. Never promote `*.ack.json`
auto-acks to receipts; archive those files outside the store. Without an exact
receipt a current notice can replay. Startup does not certify preparation.

### Writer work order

The `work_order` queue holds a display-only ordered plan; the work-item ledger
remains authoritative. Its newest message is the current plan: exactly `rev`,
`generation`, ordered `items`, `rationale`, `actor`, `updated_at` and the
runtime-supplied 32-hex `run` identity, bounded to 8,192 bytes. The deployment
declares the queue (the shipped example declares host write, host/operator read
and `retain_last = 1`), so the kernel owns storage, atomic append and count
retention. An empty queue reads `absent`; an undeclared queue or a malformed
message reads `unavailable` and refuses writes, never an empty/current plan.

Normal `work_order` writes append a revision under `records.lock` with the exact
stored revision and unit-opening generation, then write the usual immutable
digest-named run receipt and return its evidence path and revision; re-read with
`work_order_read` afterward (status is then `current` or `review_due` according
to the unit opening generation). There is no separate migration operation.

If the plan is no longer useful, reset the queue externally while writers are
stopped: delete the whole `queues/work_order` directory (messages, head and
index state together). An empty queue reads `absent`; deleting only the current
message leaves the head pointing at a missing sequence, which reads
`unavailable` and refuses writes.

### Retained acceptance before installation

Stop writers, back up the project and inspect retained job scopes and **all**
`evidence/acceptance/{local,objects}` receipts offline, including unindexed
objects. In a staging copy outside Mizu, verify receipt schemas and canonical
SHA-256 IDs. Place each schema-1 local receipt in `local/` and each schema-2 CI
receipt in `objects/`, preserving bytes, filenames and index bindings. Stop on
duplicate IDs or invalid evidence. Neither backup nor recovery relocates objects.

Local cache scopes and their producer results require both `cache_input` (digest) and
`cache_input_empty` (execution-start boolean); no-cache and CI scopes contain
neither. Result fields must match the bound scope exactly. A digest alone cannot establish emptiness. Partial scopes block audit
and recovery; moving objects between directories or deleting an index cannot
repair them. There is no in-place conversion. Never infer historical inputs
from current cache contents or edit immutable evidence. Keep incompatible
history and its dependent records offline; resume from a consistent validated
copy and run fresh verification for missing proofs.

### Check-job request migration

There is no in-place migration for obsolete check-job shapes. Translate
externally in a staging copy before installation; Mizu never reconstructs a
sequence or substitutes current configuration for retained bounds.

Old (refused): a configured-cache `verify` job whose ID is
`H({"cache_request":R,"sequence":N})` for `N` in `0..1024` but with no
`request_sequence` field; and/or a bound `environment` with no
`environment_bounds` record. `H` is lowercase SHA-256 hex over canonical JSON
(sorted keys, compact UTF-8, literal non-ASCII, trailing LF).

Current: configured-cache `verify` submissions (including automatic
subscriptions) store `cache_request` (digest R), `request_sequence` (integer
N, `0..2^63-1`, same ID formula), `fresh` and `inputs_bound_required`
(booleans). The first sequence is zero; subsequent allocation uses the
indexed maximum retained for R plus one. An explicit join subscription has
neither request field, even when it copies a cache binding.

Every cache request and every job with a bound `environment` digest stores
`environment_bounds` (`{"files":F,"bytes":B}`, integers `1..2^40`). With
`environment: null`, only cache requests require bounds.

Recover N by verifying the old ID against R and the historical sequence
range externally. Restore missing bounds only from contemporaneous evidence,
never from today's configuration. If required fields cannot be established,
keep the affected jobs and dependent subscriptions offline and submit fresh
demands after installation. Invalid records are excluded from discovery and
block configured-cache allocation and replay.

### Budget ledger migration

Stop all writers sharing `data_dir`, back up `data/budget/` and inventory
all days **before installing**. Rewrite externally in a staging copy. Mizu
neither imports nor reaps `YYYY-MM-DD.json`; starting with that file alone
would reset usage. Metadata with extra fields fails validation.

For each `YYYY-MM-DD` prefix, reconcile the old `.json` `requests` array
(admission order) and optional `projects` map (name → request ID array)
with any existing `.charges` log and original admission evidence. Old
`.meta.json` may include `legacy`, the lowercase SHA-256 hex of the
canonical old JSON object. Verify it against the source when available;
it is not a charge or proof of ownership. Preserve any proven log prefix
and later charges; never append overlapping history twice. The same ID can
belong to different projects. Require evidence for each occurrence's owner
(including unnamed), order, day and writing zone. If evidence is missing,
ambiguous or inconsistent, **stop the upgrade**; do not infer owners from
map order or use today's timezone.

Canonical JSON is compact UTF-8, sorted keys, non-ASCII unescaped, one
final LF. Stage these suffixes for each day:

* `.charges`: one canonical `{"id":"request","project":"name","seq":0}`
  per distinct `(project,id)` in admission order, consecutive from zero.
  Use `""` for unnamed charges. This log is authoritative.
* `.counts.json`: `{"shared":N,"projects":{"name":count}}` with N the
  number of lines and every scope counted, including `""` if present.
* `.offset.json`: `{"shared":N,"offset":B}` with B the log length in bytes.
* `.ids/<digest>`: one empty file per charge, named by the lowercase SHA-256
  hex of canonical `{"id":"request","project":"name"}`.
* `.ids/membership.json`: `{"schema":1}`, published only after the complete
  membership index has been rebuilt and its directory synchronized.
* `.meta.json`: `{"zone":"name"}` only.

A nonempty `.charges` log without a valid current `.ids/membership.json` is
refused at runtime; it is not converted on first admission. For an existing log,
stop writers and rebuild every `.ids/<digest>` entry from the validated current
log before publishing the schema-1 `membership.json` last. A runtime repair of
current sidecars writes `.ids/rebuilding.json` as `{"schema":1}` before
clearing membership entries; the marker is retained until the rebuilt index and
its membership marker are durable. Only this versioned in-progress marker can
resume after interruption. An empty new day may initialize its current marker.

Independently replay every staged line, checking ordinals, identities,
membership, byte offset, shared and per-scope totals against source evidence
and sidecars. Publish each membership marker last; after every day verifies,
replace its old state with the staged state, then restart writers. Keep the
backup for rollback.

### CI evidence before installation

Stop writers, back up the project and inventory **all** of
`evidence/ci-requests/` offline. Rewrite the live tree externally to the
[current schema](configuration.md#vcs-ci-requests-exact-publication) before
starting Mizu. Exact reads trust receipt-owned proofs for discovery; they
neither inventory the ledger nor look for other paths. Startup and successful
queries do not establish that the rewrite is complete.

For each receipt and exact SHA, let `H` be lowercase SHA-256 of canonical
JSON (UTF-8, sorted keys, compact separators, non-ASCII unescaped, one final
LF). The attempt-one ID is `H({"publication_id":P,"sha":S,"workflows":W})`
for sorted workflow names `W`; attempt `N > 1` uses
`H({"attempt":N,"request_id":attempt_one_id})`. Call this key `B` for the
actual workflow set and `K` for `[workflow]` at the **same** attempt.

* Use the current receipt for `P`. A standalone action uses `K` as filename
  stem and `request_id` on marker and outcome, without batch fields.
* Each grouped member uses `M = H({"batch":B,"singleton":K})` as filename
  stem and `request_id` on both records, `workflows: [workflow]`,
  `batch_id: B` and `batch_workflows: W` (complete sorted set, not just
  unresolved names). Never merge separate actions at the same attempt or
  overwrite a standalone action.
* Rewrite existing markers and outcomes to the current record schema only
  when they are provably bound to the current receipt `P` and their sent key
  is the ledger `request_id` (`K` or `M`). Verify against dispatch evidence,
  not filenames. Records written under a superseded publication identity fail
  closed; do not translate them — re-dispatch them under the current receipt.
  Stop on missing evidence, disagreement or records exceeding the bounds.
* Preserve exact publication, SHA, attempt, timestamps, full wait coverage,
  spend risk and provider run IDs. Write a terminal record only for a proven
  run or positive no-dispatch result for that member. Keep unresolved members
  as markers only. Elapsed time and missing results cannot establish no spend.
* Preserve verified completed-run conclusions, recomputing each `terminal.binding`
  as `H([outcome_without_terminal, conclusion])` after rewriting. Rebuild
  `seek/active/<P>.<B>` (JSON `null`) for every batch with runs still awaiting
  completion or author delivery. Never infer run success from check rows.
* Preserve any verified pre-call `seek/<P>.reserve.json` and its written
  prefix together, with the complete marker set bound to the same batch and
  each marker's `request_id` equal to its ledger ID (`K` or `M`). Never
  fabricate or delete a pending reservation.
* Leave only singleton dispatch and terminal files beside `seek/`. Rebuild
  `seek/<P>.json` for each retained receipt with `version: 2`, `publication_id`,
  `entries` and `entries_digest: H(entries)`. Include every marker and any
  reserved proof entries, once each, as `request_id` and UTC dispatch `date`
  (`YYYY-MM-DD`), sorted by date then ID. Even `[]` needs its digest. Respect
  `record_limit` and 64 KiB. Refresh `evidence/ci-request-activity.json` with
  a fresh 32-character lowercase hex token to invalidate quiet observations.

If identities, evidence or proofs cannot be established exactly, keep the
project stopped and resolve externally. Never substitute an empty proof for
uncertain history.

### Queue state before installation

**Rewrite externally before installing.** Stop all writers, back up configuration
and project data together and inventory every project's `queues/` offline.
Use the originating release to complete outstanding operations where possible.
Neither installer nor doctor checks conversion progress. The daemon does not
search retired paths, convert records or schedule migration passes. A successful
start does not establish that the store is current.

Paths below are relative to `queues/`; `q` denotes a declared queue and sequence
and operation filenames use 20 decimal digits. Preserve queue names, grants,
sequence positions, reserved identities, references, delays and delivery evidence.

* Reader state: replace `q/cursors/<principal>.json` (`{seq}` consumed through
  that position) with proven `q/delivery/<seq>/<principal>.json` facts
  `{unit, at}`. `q/woken/` hints and `delivery-migration.json` (`{at}`) are not
  delivery evidence. Retire those paths after reconciliation. Derived `q/skip/`
  files formerly held `{runs, gates}`; rebuild from facts or omit them. Current
  files include `until` (last gate deadline or null), plus `ack` for ack runs.
* Identity: reconcile frozen `ids-legacy/` and `ids/` entries (`{queue, seq}`
  or pointers with `legacy_at`) against bodies, removals and operation history.
  Replace them with [current pointers](kernel.md#queue-identity) under `ids/`;
  `operation` is the original append or replacement number, not the message
  sequence. Resolve `refs/<id>/to.json` triples `{id, queue, seq}` to include
  the authenticated `author`. Retire `identity-migration.json` (`{at, done}`
  with optional `scan`) only after checking all identities and dependencies.
* Journal: `q/operations/<op>.json` requires `{operation, kind, queue, seq, id,
  author, at, fingerprint, caller}`; versionless replacements also need
  `version: 1`, `predecessor_id` and `predecessor_seq`. Preserve exact
  [request fingerprints and retry semantics](kernel.md#operation-retention),
  and reconcile `q/operation.json` (`{head, floor, at}`, optional `compact_from`).
  Resolve unfinished `intent.json` records lacking operation facts or carrying
  conversion flags. Current append intents are `{message, id_generated, operation}`;
  removals are `{kind: "remove", message, removed, woken, operation}`. Here
  `operation` is the complete fact. Never discard a pending intent.
* Removals: `q/removed/<seq>.json` needs `{by, at, id}`, not just `{by, at}`.
  A binding with only `author`, `body_digest`, `refs_digest` needs the original
  `deliver_at` (null only for immediate delivery). Preserve intentionally
  unbound removals. Reconcile bindings with the journal and any pending intent.
* Retention: replace `q/retain.json` records lacking `revision` or carrying
  `legacy_scanned`/`legacy_next` with `{seq, scanned, revision}` and optional
  `sweep`/`compact_from`. Prove each gap above the prefix by a removal or exact
  prune marker; a scan boundary alone is insufficient. Reconcile `retire/`
  and short `{id, queue, seq, id_generated}` intents into `retire-next.d/` or
  `retire.d/` with required `refs` and `pruned`, plus `replaces` when applicable.
  Distinguish queue data from conversion files where `retire` or `ids-legacy`
  is itself a queue name; never remove a whole directory based on its name.
* Scoped queries: convert `q/query-index.sqlite3` versions 1/2 offline to
  `user_version=3`. Preserve ordinary `keys` (including tombstones) and
  `coverage`, reconstruct `witness` counts grouped by field and non-null value,
  and create matching `live_keys`, `live_coverage`, `live_witness` tables and
  candidate indexes. Live coverage can start empty for bounded backfill. Do not
  drop an ordinary index: removed bodies cannot supply lost keys.

Validate the rewritten copy against the backup before switching. If any fact
cannot be established, keep the project stopped and resolve it externally;
never guess missing bindings, releases, operation numbers or delivery credits.

### Admission queue tickets before installation

**Drain stale tickets before installing.** Stop all writers and wait until
`mizu status` shows no admission waiters for any project, so
`data/slots/queue.json` holds no tickets. Every version-1 admission ticket
must carry a valid bounded, aware ISO-8601 `enqueued_at`; tickets without it
are malformed and fail admission read and dequeue with `Busy` without reaping
or reordering them. A stale queue file left over from a build that did not
record `enqueued_at` therefore blocks admission after the upgrade until it is
cleared: valid tickets stay inspectable in `mizu status` and cancellable by
releasing their pending lock, but no new admission proceeds while a malformed
ticket remains. If any ticket without `enqueued_at` remains after stopping
writers, remove `data/slots/queue.json` offline (a missing file means an empty
queue) and reinstall only the empty queue. Never infer start times for stale
tickets or hand-edit them to add `enqueued_at`; re-enqueue by running again
after the upgrade.

### Work-history queue (current-only)

`queues/work_history` is authoritative, not the `work` queue projection.
Pause and back up data and configuration with the previous release, stop all
writers and finish any interrupted upgrade with that release. Translate old
history **externally before installation**, including old records already in
the queue. A leftover `work-items/` directory is ignored, not imported.

1. **Preserve active reminders and clear retired waits.** Current readers
   refuse a stored `{kind: "deadline", at, smoke_refs?}` wait rather than
   keeping it inert. For each active head carrying one, stage one delayed
   `{text}` message on the holder's
   [independent reminder queue](configuration.md#work-item-reminders) with
   `deliver_at` equal to `at` (including offset). Identify the item and
   revision in the text. Verify delivery routing and preserve the union of
   item and wait smoke pins on the item before clearing `wait` in the
   translated revision. Also clear a stored `outside_fact`, removed kind
   (`insight_decided`, `dependency`, `record_closed`), non-work-item
   `object_resolved` subject or unbound `queue_reply` below; replace one with a
   validated current wait when the condition is still needed. Resolve excess
   pins at source; never drop evidence to fit. Keep the status: notification
   does not reopen work. Superseded deadlines need no reminder.
2. **Map slots.** Under `work-items/<id>/`, `create.json` becomes ordinal 1,
   `2.json` through at most `256.json` are consecutive revisions and optional
   `retirement.json` follows revision 256 at ordinal 257. Use the host-only
   `[queues.work_history]` declaration from `config/config.example.toml`,
   retaining any configured [lifted fields](configuration.md). Message ID is
   `digest(canonical(["work-history-v1", item_id, ordinal]))[:32]`; `refs`
   is empty for creation and otherwise names exactly the preceding ID.
   Body fields are `item`, `ordinal` and the canonical JSON string `record`
   plus lifted fields. Preserve existing queue identities, order, references,
   timestamps and expiry; recompute affected operation fingerprints.
3. **Translate logical records.** Creation is `{kind: "direct", actor,
   idempotency_key, work_item}` or `{kind: "imported", work_item}`. Preserve
   seed `smoke_refs`, not obsolete `requested_smoke_refs` metadata. Seed
   `description` and `scope` are optional; description presence and text
   are immutable. Seed `origin` is null or a nonblank string of at most 512
   characters; an old JSON object is refused. Translate it to its canonical
   JSON text (sorted keys, compact UTF-8, literal non-ASCII) as a string, or
   omit it when the provenance is not needed. A stored wait must use a current
   kind and shape: clear a retired or unsupported wait on a seed, blocked
   revision or wait overlay, or replace it with a validated current wait when
   the item still needs that exact condition. A blocked revision without a wait
   stays valid and visible. Preserve bound `queue_reply` requests with their
   host binding; replay does not consult today's queue settings.
   Every subsequent revision includes
   `scope` (null if unset), `blocked_since` (first block since the last open, otherwise null),
   `delivery_schema: 1`, `delivery`, `snapshot_id`, `verification`,
   `verification_scope` and `delivered_tree`, even when values are null.
   Pre-schema events and bindings with `delivery.scope_digest` are invalid.
   Preserve scope text and exact `{snapshot_id, code_digest, binding_rev}`
   bindings. Replace the old `done` pair `{completion_policy, completion_evidence}`
   with `{completion_policy, completion_evidence, completion_rule}`. Keep the
   [rule declaration](configuration.md#work-item-completion-evidence) inside
   `record` even if the ID is lifted. Copy the exact declaration in force,
   or use explicit null if contemporaneous facts establish the ID and proof
   but not the declaration. Never substitute today's settings. Missing keys
   are invalid; other states must omit all three fields.
   Preserve historical proof even without a prior binding. Replay checks it
   against the immutable snapshot and any receipt, not the policy label. Never
   invent a binding, infer a missing half of a pair or fabricate evidence.
   For implicit completions establish the rule in force from contemporaneous
   records and assign its distinct ID, with null for absent inline evidence.
   Verification at completion alone is not `verified_snapshot_v1`: preserve
   the original proof and leave `delivery` null if no binding occurred.
   If the ID or evidence cannot be established, keep the history offline.
   If lifting `completion_policy`, replace the former string declaration
   (`max=21`, `values=["verified_snapshot_v1", "holder_attestation_v1"]`)
   with `max=64` and no `values`.
4. **Rebind proofs.** Preserve wait baselines and receipt pins. Recompute
   affected object proofs and [compact requests and results](configuration.md#work-item-wait-resolution).
   Only blocked registrations with waits use `wait_request`; doing waits and
   blocks without waits stay full revisions. `wait_result.request_digest`
   hashes the canonical expanded blocked revision. Retirement `chain_sha256`
   hashes the canonical seed (`work_item`) and each expanded revision,
   each followed by a newline. Check affected terminal notices and receipts
   against the translated heads before installing the queue.

Keep writers stopped through verification. Run `mizu work-items PROJECT
--audit` and confirm it reports no corrupt chain; `--repair` discards the
derived work view so the next read rebuilds it from history. On failure resolve
the inconsistency or restore with the previous release. Keep the source
separately until a new backup is verified.

Move retired `work_items_doing` settings into [policy](#active-work-holds-and-review-age),
[build terminal notices](configuration.md#terminal-notice-upgrade) and
complete the following check before restarting.

### Observer ready-set upgrade

To retain observer wakes, copy the [subscription](configuration.md#observer-ready-set-subscription)
from `config/config.example.toml`, replacing the example names with configured
observers intended to transition work. Reload the configuration. This does not
require receipt conversion or grant access to the host history queue.

### Notice receipt retirement

Stop writers and preserve an offline copy of the project or archive first.
Backup, archive validation/restore and all builder modes refuse either retired
project-root name `work-item-receipts` or `work-item-receipts.backup`, including
links. Keep the originals separately; prepare a clean copy externally without
those entries. Resolve any unfinished old conversion offline before switching;
do not discard queue intents or edit immutable snapshots. Use the stopped
[terminal build](configuration.md#terminal-notice-upgrade) and resolution build
below to emit current messages, not hand-edited queue files. Only exact live
acks count. Review pending deliveries before restarting; old evidence does not
suppress redelivery.

For external reconciliation, paths are relative to `DATA/projects/NAME/`:

- `work-item-receipts/<role>/<item>.<rev>.json` (or the same suffix under
  `work-item-receipts.backup/` after rename) held one JSON object, at most
  1024 bytes: `{"role":"<role>","source":"work_item","event":"work_item:<item>:<rev>","acknowledged_at":"<ISO 8601 timestamp with offset>"}`.
  The role and exact terminal revision mattered, not a queue or a later head.
- `current.json` → `snapshot` selected `snapshots/<snapshot>.json`. Its
  `progress.role` identified the holder. `progress.wait_resolution_tokens`
  listed up to 200 distinct `wi_<32 lowercase hex>:<wait_rev>` strings
  (decimal 1–256, no padding; use `wait_resolution.wait_rev`, not head rev).
  Exact matches survived set changes. Optional `progress.wait_resolution_high_water`
  was `{"signature":"<64 hex>","token":"<boundary>"}` (null token means no prefix).
  For the distinct tokens of **all** that holder's current open proofs, sum
  SHA-256 integers of UTF-8 `wait-resolution-token-v1` + one NUL byte + token,
  modulo 2²⁵⁶. The signature was `H(["wait-resolution-set-v1",role,count,sumHex])`
  with 64-digit lowercase zero-padded `sumHex`. Only a matching signature and
  still-present boundary covered the lexicographic prefix through that token.
  These fields are [retired](#progress-history-migration); the builder does
  not consult them for delivery.

`H(x)` is lowercase SHA-256 hex over canonical JSON (sorted keys, compact
UTF-8, literal non-ASCII, trailing LF). Current host notices have `refs=[]`
and id `H(["work-notice-v1",queue,item,rev])[:32]` using **head** revision.
Terminal bodies contain `item`, `rev`, `work_terminal` (status), `creator`
(seed actor or `:unknown`) and `detail` (canonical JSON string of the enriched
closed row from `mizu_development.notices.detail_payload`). Resolution bodies
contain `item`, `rev`, `holder`, `work_resolution` (canonical JSON string of
`wait_resolution`). The configured `ack_queue` receives a host message per
acknowledging role with `refs=[id]`, id `token[:32]` and body fields
`source_queue=queue`, `source_id=id`, `source_digest=H(body)`,
`source_refs_digest=H([])`, `principal="role:<role>"`, `ack_token=token`, where
`token=H(["queue-message-ack-v1",role,queue,id,H(body),H([])])` uses the bare
role and source notice body. These are live queue operations, not receipt files.

### Progress-history migration

Stop the project and back it up before upgrading. Mizu does not translate
progress. Reconcile old delivery receipts as above, then rebuild affected
records **offline** from verified evidence. Never edit immutable snapshots in
place: changing progress changes the snapshot ID. Rebuild dependent identities,
references and proofs before switching trees. If the evidence or bindings
cannot be established, keep the project stopped.

Previously, schemas 1 and 2 lacked a ready signature; 3 added it, 4 and 5
added resolution tokens and high water, and 6 and 7 recorded `wait_conversion`.
Schema 8 added finish facts to a schema 2–5 base; 9 added `deadline_wait_delivery`.
Schema 10 added an observer history-queue cursor; schema 11 bound it to the
current snapshot identity and code digest. Schema 12 uses the content-addressed
snapshot ID from the bounded publication pointer instead of loading the manifest
per probe. Schemas 10 and 11 cursors are obsolete and must be rebuilt offline
from trusted evidence; never reuse their event digests as a schema 12 baseline.
Only the following `progress` shapes remain valid:

- `observed/<role>.json` (read-only completion): schema 12, with exactly
  `schema`, `role`, `signals`, `selected`, `has_progress`, `no_progress_count`,
  `obligations_digest`, `recorded_at`, `ready_work` (null),
  `ready_work_signature` (opening ready-page baseline or null) and
  `ready_work_event_signature` (opening digest of the history-queue head and
  current content-addressed snapshot ID, or null).
- `snapshots/<id>.json` (writer): schema 8 with the common progress fields
  plus `ready_inventory` and `parked_with_undelivered_facts` (no event cursor).
  `ready_work` is a
  boolean observation or null. Preserve the opening signature unless a complete empty
  finish page reset it. Never substitute today’s ledger. A complete inventory has
  `status: observed`, `total`, `items`, `signature`, `coverage_complete: true`
  and `unknown_blocked`; otherwise use `{"status":"unknown"}`. An unknown
  pending count is null, not zero.

Keep only verified signals, selection, aggregate, streak and timestamp. Current
writers use `H([])` for `obligations_digest`. Do not copy receipt or conversion
fields or infer missing observations from a later run.

### Wait-resolution delivery upgrade


With writers paused, stopped and backed up, install the `work_history`,
`worker_resolutions` and `resolution_acks` queues from `config/config.example.toml`.
For automatic reopening also copy `[queue_consumers.worker_resolutions]` into
`config.toml`, even when the queues already exist. Clone the consumer with each
holder route, naming its destination queue. Do not rewrite active waits,
baselines or receipt pins. Adapt
[the grants and route](configuration.md#work-item-wait-resolution) for each
assigned work-order writer. Preview checks the `reopen` requirements even
without current proofs. `manual` skips automation but existing held proofs
still need a destination. In either mode the holder of each such proof must
be assigned to this project with the `queues` grant and prompt section,
`queue` event wakes and a matching resolution queue. Queues for writers
assigned only to other projects do not require local subscriptions.

```sh
python3 examples/development/work_receipts.py --config config.toml --project-root DATA/projects/NAME --resolutions
```

Review the plan, repeat with `--apply` and require `verified: true`. Retry
interrupted writes unchanged. Newly built notices start pending; existing
live acknowledgements are preserved. See [receipt retirement](#notice-receipt-retirement).
Use `--resolutions --report` instead to inspect without consuming, even after
restart; add `--item ID` for one chain.

For manual inspection, `mizu work-items PROJECT` still shows a newest-first
closed summary, with `--closed 0` available for a count only. To page the
closed inventory, start with `--closed-cursor ""` and a positive `--closed`
size. The first page echoes `cursor: null`; pass `closed.next_cursor` as
`--closed-cursor` until it is null. Closed inventory is ordered by status,
then newest update, then ID. Open inventory uses its independent `--cursor`.
Both inventories and the event-delivery summary remain read-only.

### Work queue record shapes

`mizu_development/work_writer.py` appends directly to the example `work`
queue; `work_replay.py` replays it (the `work_view.py` CLI renders the result). They share record identities, bounds and
schema validation in `mizu_development.work_records`. There is no native-to-queue import.
The dedicated `work_history` ledger remains authoritative.

A live `item` seed at revision 1 carries the title and optional description
(`body`), scope, origin and smoke references. Updates are `transition` events.
A live block carries its wait inline; a doing wait uses a same-revision `wait`
overlay. Live done transitions carry a proof and canonical `proof_bundle`;
a live drop requires a reason, not a proof. Continuations use a same-revision
completion receipt; exhausted retirement closes at the revision ceiling. Each
update references its immediate predecessor. Queue
delivery bindings use the exact queue object
`{snapshot_id, code_digest, scope_digest, binding_rev}` with `delivery_schema: 1`.
Every transition carries the schema and canonical delivery string (canonical
`null` when unbound); every `done` proof bundle repeats version 1 and the same
decoded value. Transitions without these fields and bundle-only delivery forms
are not current formats. Rewrite any stored instances externally into complete
current live threads before restart; no reader or converter upgrades them. A
`mizu:wait-resolution-v1` transition always has both `proof` and
`proof_bundle`. The bundle is canonical JSON containing `wait_rev`,
`wait_digest` and `evidence`; `wait_rev` is the blocked revision and `wait_digest`
is SHA-256 of its canonical wait object. `proof` is SHA-256 of the bundle's
canonical bytes. The
former host-authored marker-only shape (reserved reason without proof fields)
is invalid. Rewrite affected history offline from verified evidence, rebuilding
the chain and checking its identities, references and proof before restart; do
not synthesize missing evidence.

Every development `done` proof bundle must name its
`completion_policy` (bounded identifier, at most 64 characters) and include
`completion_rule` (same declaration or explicit historical null as native), with finite
`completion_evidence` when present. The example `verified_snapshot_v1` takes no
inline evidence (the writer omits null `completion_evidence`);
`holder_attestation_v1` requires a `completion_evidence` object with a nonblank
`statement`; deployments may rename policies and change requirements. Replay
refuses malformed identifiers or non-finite evidence but never consults live
policy. Action replay checks exact canonical bundles and immutable snapshot
and receipt pins. Before replay, regenerate the queue externally with writers
stopped: add
`completion_rule` to old bundles lacking it, preserving all other facts.
Recompute `proof` over the canonical `proof_bundle` bytes, affected operation
fingerprints, terminal and resolution digests, event IDs, and
references to changed identities. Rebuild derived indexes and verify complete
threads before switching generations. No reader upgrades missing fields or
infers the policy from evidence.

**Record identities.** Message ids are the first 32 lowercase hex digits of
SHA-256 over the indicated JSON array. Compact JSON uses UTF-8, no ASCII
escaping of non-ASCII characters, separators `,` and `:` without spaces, and
**no trailing newline**. Canonical JSON uses the same encoding with sorted
object keys, finite numbers only and **one final LF byte included in the
hash**. `item` is the `wi_<32hex>` string and `rev` the integer revision.

| Message | Hash input | Encoding | Status |
| --- | --- | --- | --- |
| Live worker event | `["live-work-item", item, rev, kind]` | canonical | current |
| Retired inventory | `["work-item-conversion-v1", item, rev, status]` | compact | retired |
| Retired chain event | `["work-item-chain-conversion-v1", item, rev, kind]` | compact | retired |
| Retired chain event | `["work-item-chain-conversion-v2", item, rev, kind]` | compact | retired |
| Retired chain event | `["work-item-chain-conversion-v3", item, rev, kind]` | compact | retired |
| Retired chain event | `["work-item-chain-conversion-v4", item, rev, kind]` | compact | retired |
| Inventory projection | `["work-item-conversion-v2", body, refs]` | canonical | retired |
| Converted chain event | `["work-item-chain-conversion-v5", item, rev, kind]` | compact | retired |
| Chain seal | `["work-item-chain-seal-v1", item, count, digest]` | compact | retired |

**Before restarting**, stop all writers and preserve the original data. Rewrite
any persisted inventory projections, converted chains (including live suffixes),
`chain-seal-v1` transition manifests (versions 1–3), and unversioned delivery
transitions **outside the product** as complete worker-authored live threads in
a fresh queue. No archive reader, fallback or converter is provided.
`--inventory-summary` only counts replayed
live items; it is not a record format.

Verify the entire lifecycle against authoritative evidence. Start open and
unheld at revision 1, with creation time from authenticated queue `at`, not a
`created_at` body field. Use the current live IDs above (operator-request
transitions retain their request-bound identity), predecessor links and proof
formats. Rebuild all dependent references, digests, catalog entries and indexes;
verify full replay and catalog coverage before switching generations. Keep
history offline if ordering, authorship or evidence cannot be established.
Never infer missing transitions or proofs from a projection or seal.

Run `python3 examples/development/work_retained.py --project-root DIR` with
`--catalog-coverage` to compare indexed discovery against retained queue replay
or `--catalog-status` for active inventory and wait diagnostics. Neither mode
consumes messages or compares native history. The separate `--smoke-parity`
check compares native and queue pin ownership. Only `--activate-smoke NAME`
writes the ownership marker, **only in isolated rehearsal**; follow the
[handoff and retry procedure](../examples/development/README.md).

The queued messages replay into a current item view through the
operator-run userland reader:

```sh
python3 -m mizu_development.work_view PROJECT [--pages N] [--status STATE]
python3 -m mizu_development.work_view PROJECT --item wi_<32hex> [--deliveries]
```

`--pages` accepts 1-64 (default 64). Each full-history budget page covers
at most 512 work rows using at most 512 non-consuming `query_queue` pages of
up to 64 rows, subject to the 256 KiB response-byte limit; all pages share a
stable `view_at` and a validated cursor chain.
The global full-history and `--status` views do not call `queue read`, create
delivery facts, write the work-item store, or change which store is authoritative.
Each kernel row and every declared body, including undeclared keys, is checked
before replay. A seed starts at rev 1, a transition advances exactly one
revision, a wait parses its declared body into a `wait` field, and a completion
applies at the current revision. Duplicate message ids, unknown kinds, gaps,
conflicts, removed/null rows, malformed query pages, incomplete cursor chains
and a history beyond the page budget fail closed with a bounded diagnostic.
The output is deterministic JSON
`{"project": ..., "items": [...]}`, sorted by item id, carrying each item's
current declared fields plus `wait` when present.

`--item` uses the exact queue index and returns a validated thread, without
recording delivery. Add `--deliveries` to include a separate diagnostic
alongside that unchanged thread. It labels `actor: "operator"` and `coverage:
"selected_thread_events_only"`; its `events` list contains only exact `{id,
delivered}` pairs for the selected replay events. An
absent thread has an empty event list. Complementary indexed existence and
non-existence queries check chunks of at most 64 event sequences; each query
must exhaust within 64 pages of up to 64 rows, and together they must cover
every selected event exactly once. A read-only check by sequence must agree for
every event. The reader refuses removed, missing, corrupt or inconsistent
evidence without partial output. Retry from the start on refusal. The
diagnostic records no delivery and cannot attest to other principals' activity,
work status, terminal-event acknowledgement or wait-result acknowledgement.


For an older deployment, take a verified backup first (see
[upgrade and rollback](#バージョン更新とロールバック)) and restore the project
under the current release. To carry a previously tracked item forward, give it
an immutable seed in the `imported` shape using the procedure below; the origin
is opaque provenance only. To unblock an item whose old wait kind the product
no longer evaluates, use the reopen procedure below. Both are host-operator
actions on a paused project; no model role can perform them.

### Re-seed work items that were seeded from decisions

The stage-2 deletion removed decisions, but thousands of deployed work items
were originally seeded from them. Live seeds are ordinal-1 records in
`queues/work_history`, never hand-written `work-items/` files: a `direct` seed
is created through `work_items_create` (`title`, `idempotency_key`, optional
opaque `origin` of at most 512 characters, `description`/`scope`/`smoke_refs`/`source_refs`),
and an `imported` seed (`kind: "imported"`) is host-written queue history
installed with the translated queue. Product
readers then validate and replay the seed exactly like any other; the origin
is opaque and is never interpreted.

An imported ordinal-1 `record` contains exactly two keys:
`kind` (the literal string `imported`) and `work_item` (the revision-1 seed).
The seed carries `id`, `title`, `origin`, `status`, `rev`, `holder`,
`created_at`, and `updated_at`, and may additionally carry `description`,
`scope`, `smoke_refs`, `source_refs`, and (when it starts `blocked`) `wait`. `id` is `wi_`
plus 32 lowercase hex characters and must equal the queue body’s `item`; `rev` is
`1`; `holder` is null; `created_at` and `updated_at` are the same
timezone-aware ISO-8601 timestamp; `origin` is null or a nonblank opaque string
of at most 512 characters. An older JSON-object origin is refused: replace it
with its canonical JSON text as a string, or omit it when provenance is not
needed. A seed with a `wait` has `status: "blocked"`; without one it has
`status: "open"`.

Full example — ordinal-1 `record` body for `item: wi_0123456789abcdef0123456789abcdef, ordinal: 1`
for an imported item starting blocked on a current code-change wait:

```json
{
  "kind": "imported",
  "work_item": {
    "id": "wi_0123456789abcdef0123456789abcdef",
    "title": "Finish the retained work",
    "origin": "decision:7f3a91c2d4e6@2",
    "status": "blocked",
    "wait": {"kind": "code_change", "digest": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
    "rev": 1,
    "holder": null,
    "created_at": "2026-01-01T00:00:00+00:00",
    "updated_at": "2026-01-01T00:00:00+00:00"
  }
}
```

Do not write `work-items/` files or queue messages by hand; the operator installs only the translated queue bodies and the derived ledger index is rebuilt from the queue. A conflicting
`id`, an unexpected field, a non-null holder, a `rev` other than 1, a wrong
status for the presence of a wait, an unsupported wait, or a malformed
timestamp is refused. The opaque origin keeps the old reference for provenance
only; it creates no decision, insight, or dependency subscription.

### Observe an exact change-proposal merge wait

With proposal polling and a host-writable `vcs.observation_queue` configured, a
holder may block on `{kind: proposal_merged, publication_id, proposal_id}`.
Registration requires the exact publication receipt and the newest complete
proposal observation whose head matches the receipt branch and published SHA;
it pins both repo/ref/SHA endpoints. A partial page or a changed endpoint never
registers or releases the wait. Only a complete enumeration that observes the
same proposal in state `merged` records the immutable, external-untrusted
shared evidence for that blocked revision. The holder receives an `ack_token`
in `wait_events`; an explicit `finish.ack_events` selection consumes it after a
successful unit. Observing the merge and acknowledging it never change the work
item's status or holder.

### Convert or reopen an unsupported stored wait

The product evaluates only `code_change`, `snapshot_identity` (when subscribed),
`ci`, `publication_ci`, `object_resolved` on a work-item subject,
`proposal_merged`, and blocked-only bound `queue_reply` waits on work items.
A stored wait with any other kind, a non-work-item object subject, or an
unbound `queue_reply` is refused by replay and audit rather than kept inert.

With the project paused and writers stopped, rewrite each affected history
record externally before restarting, following
[work-history conversion](#work-history-queue-current-only): clear the wait,
preserving smoke pins and staging reminders for an active deadline, or replace
it with a validated current wait when the item still needs that condition.
Then rebuild the derived index and verify a consistent `--audit`. Bound
`queue_reply` requests replay from their recorded host binding without
consulting today's queue settings; restore lost grants to observe replies, or
clear the wait when it is no longer wanted. A reply never transitions the item
automatically.

To move a blocked item whose wait has been cleared (or whose supported wait
should no longer gate it) to `open`, the host operator runs:

```sh
mizu pause demo
mizu work-items open demo wi_0123456789abcdef0123456789abcdef \
  --expected-rev 1 --reason "Wait cleared; reopened for triage"
```

`--expected-rev` is the item's current revision from a fresh read; `--reason`
is nonblank text of 1–4000 characters stored verbatim. The audited transition
records the operator actor, clears the wait (only blocked items carry waits),
and leaves the item open and unheld. The command is operator-only and cannot be
combined with the read-only inventory options of `work-items`.

### Work-item view (read-only)

The CLI is the canonical task-list reader, including for dashboards. Its pages
come from the current-state index ([architecture](architecture.md#current-state-index)).

When `smoke-ownership.json` is present (even an unsafe entry), native writes
are frozen. `mizu status` then reports `native_source.status: frozen` and reads
`blocked_work` from the work_history replay (the documented work-item authority),
labeled `diagnostic: queue_only` with `coverage_complete: false` because the
marker proves only that native writes are frozen, not that work_history holds
every record - it is not a global inventory. `work_order` is read from its own queue as usual
(`absent`, `current`, `review_due` or `unavailable`), since the plan is separate
stored state rather than native work. For independent
retained inventory use the development example's
[`--catalog-status`](../examples/development/README.md); the marker does not
switch runtime authority.

```sh
mizu work-items demo
mizu work-items demo --limit 25 --cursor '<next_cursor>' --closed 10
mizu work-items demo --limit 2 --closed 0
mizu work-items demo --changes --limit 25
mizu work-items demo --change-cursor '<next_cursor>' --limit 25
mizu work-items demo --audit [--repair]
```

`mizu work-items PROJECT [--limit N] [--cursor TOKEN] [--closed N]` prints one JSON
document with `open` and `closed` bounded pages. It never takes
the record lock and never changes, recovers or deletes records or the index
(SQLite may create its WAL shared-memory files to read; the derived
current-item view described in [OS migration](os-migration.md#userland) may be
advanced - it holds no fact of its own and is rebuilt from `work_history`).

- Options and defaults: `--limit` is the open page size (default 25, exact int
  1–100); `--cursor` is the opaque open-page continuation (default none);
  `--closed` is the number of newest closed items to include (default 10, exact
  int 0–100, where 0 reports the closed `total` with no rows). For a full
  scan, `--closed-cursor ""` starts a page grouped by status, newest first
  within each status (1–100 rows); continue with `next_cursor`. Invalid
  limits/cursors fail closed with no partial page.
- `open` is the exact `page_open` shape: items ordered by status
  (doing, blocked, open), then oldest `created_at` and ID; the exclusive input
  `cursor`, `next_cursor` (non-null exactly when another matching item follows),
  `overflow_count` (matching rows after the cursor beyond this page),
  `truncated` (`overflow_count > 0`) and `coverage_complete`. Rows carry the
  current origin projection and bounded reason previews. When a seed has a
  description, rows also include `description_preview` (at most 1024 UTF-8
  bytes; open-row previews may be shortened further to fit the fixed row
  bound) and `description_truncated`,
  never the full text; v1 seeds omit both fields. By-ID reads retain the full
  immutable description, as do history records. Descriptions are untrusted
  content. Rows are at most 8192 canonical bytes and the response at
  most 1 MiB.
- `closed` holds the newest seeded terminal items first (`updated_at`
  descending with a stable ascending ID tie-break), plus `total` seeded closed
  count, `overflow_count` and `truncated`. Each row carries `id`, `title`,
  `status` (`done` or `dropped`), `origin`, `rev`, `updated_at`, `actor`, a
  bounded `reason_preview` with `reason_truncated` when a reason is stored, and
  `snapshot_id` and `delivered_tree` (the bound snapshot and code digest for
  verified completion, both null for attestation or `dropped`). Description
  preview fields have the same bounds/presence as open rows. Rows are at most
  8192 canonical bytes and the response at most 1 MiB.
- Terminal delivery is not in this view. Each terminal head is fanned out to
  opt-in work-notice queues (see [terminal work
  notices](configuration.md#terminal-work-notices)); use
  `examples/development/work_receipts.py --report` for per-role and per-queue
  receipt counts, and the [upgrade](configuration.md#terminal-notice-upgrade)
  stopped preview/apply/verification. Open and closed pages are
  individually bounded to 1 MiB. The view is live/non-atomic, not a scheduler
  verdict. Reading never acknowledges, repairs, recovers, rotates or writes a
  cursor.
- Live cursor semantics: the open cursor is a last-key bookmark over a live
  view. Closing earlier items does not offset-skip later rows, but membership
  is not frozen: items created, closed or transitioned between calls can move
  rows. Restart without a cursor for a fresh traversal.
- Read-only, no recovery: the view never acquires `records.lock`, never
  creates the lock file, and never removes atomic-write leftovers. Validated
  `.new-*` orphans/aliases are ignored (never promoted); unsafe or unexpected
  names, malformed records, incomplete chains and bound violations fail closed.
  Runtime prompt projection and the open-page and by-ID modes of `work_items_read`
  keep their locked, recovering readers: `page_open` serves the open inventory and
  `explain` the by-ID history; the `closed=true` page uses
  the unlocked, non-recovering `closed_pages.page` reader.

#### Work-item history recovery

`work_history` is the source of truth: creation writes immutable revision 1
before a transition can append revision 2, and each later event links to its
predecessor. A revision without its seed therefore indicates missing or
corrupt source history (or a stale derived index), not a state that a normal
transition can create. `--audit` validates the source chain; `--repair` only
rebuilds the derived SQLite index after every source chain validates. It never
reconstructs a seed or repairs a history gap. The `work_history` declaration
itself is validated at load: it must stay host-written, durable and
append-only, so a deployment cannot configure its own history away.

For a missing seed, pause writes and restore a verified project archive from
before the loss into a new project name with `mizu restore`. Run
`mizu work-items NEW_PROJECT --audit` and confirm the item history before
re-enabling the restored project. Keep the damaged project unchanged until the
restore is verified. If no known-good archive contains the seed, there is no
safe in-place recovery: do not fabricate a seed, edit queue files, or label the
item done/dropped. Preserve the damaged project and migrate any still-needed
work into a new project from an independently trusted scope, with a new item
whose `origin` identifies the damaged item.

#### Incremental current projections

For incremental consumers, `mizu work-items PROJECT --changes [--limit N]`
starts a separate scan of **all retained seeded current work items**, including
terminal items. `--change-cursor TOKEN` resumes or polls it. These options are
mutually exclusive with each other and `--cursor`, and cannot be combined with
`--closed`, `--audit` or `--repair`. The ordinary inventory reads above remain
available for bootstrap and recovery.

The change response is exactly `{items, cursor, next_cursor, has_more}`:

- `items` is a list of `{item, doing_since, blocked_since}`. `item` is the full
  current stored record (including its ID, revision, status, scope (holder's editable plan),
  description and any delivery evidence); the two start timestamps are
  revision-derived, or null. Records and descriptions are untrusted data.
  This is **not** a revision/event journal: multiple changes to an item can
  coalesce into one current projection. It excludes origin staleness,
  wall-clock ages, live wait observations and event-delivery receipts;
  changes to those other sources are not work-item updates.
- `cursor` echoes the input (null for `--changes`). `next_cursor` is always a
  non-null opaque token, including on empty pages. `has_more` means more rows
  remain in this page sequence, not that no later updates exist. Follow
  `next_cursor` immediately while `has_more` is true, then retain it for the
  next poll. Upsert by item ID/revision and persist applied rows and their
  cursor together. Retrying the same cursor is safe; cancellation between
  requests creates no server-side session or cleanup obligation.
- `--limit` is an exact integer 1–100 (default 25). Each projection is at most
  131849 canonical UTF-8 bytes; the entire response is at most 1 MiB. The
  byte budget can shorten a page before its row limit. No inventory totals or
  subscriptions are scanned: selection orders items by their latest history
  sequence and reads one current record per selected item from that item's
  own history, so a page costs one history pass plus at most `limit` item
  reads.
- A poll whose cursor is already at the history head reads only that head and
  returns an empty page; any other request reads one validated replay of the
  work history. A page fixes its fence (the highest history sequence it sees)
  at request start but does
  not freeze membership across requests. An item updated before it is visited
  moves beyond that fence; a completed page advances only to the fence, so the
  newer record is delivered on the next poll. Already visited items changed
  again are likewise delivered again. Continue polling after a completed
  bootstrap to catch concurrent changes. Ordering is by increasing history
  sequence, independent of timestamps; absent intervening writes, pagination
  is deterministic.
- Tokens are `wc2|<line>|<history position>`: a bounded position in the work
  queue's sequence, scoped to the project that issued it, not authority or
  permission grants. The append-only sequence is never reused for different
  records, so a position needs no authentication of its own. Malformed
  tokens, tokens from another project and tokens ahead of the current history
  fail closed with no partial page: discard the local incremental baseline and
  start a full resync with `--changes`. Older token formats fail the same way.
  A rebuilt, restored or missing index does not invalidate them; an ordinary
  restart does not either, and a project moved to another path resyncs once.
- Unlike ordinary inventory reads, change reads do not depend on the
  current-state index: a damaged, missing or mid-rebuild index neither refuses
  a change read nor moves its positions. The read acquires no record lock and
  repairs/writes nothing.

### Waiting on one publication's CI

A blocked work item can use `wait = {kind:"ci", publication_id, checks}` through
`work_items_transition`. Obtain `publication_id` from a completed publication
receipt; do not guess a SHA from the current branch head. Supply 1–64 unique
exact check names (1–256 characters each; the serialized set is at most 2048 UTF-8 bytes).
Automatic VCS polling and its trusted adapter must be enabled before
registration; run the polling daemon to observe results. When a writer requests
dispatched CI, include its work item in `mizu_vcs_request.covered` to bind the
wait to the exact request batch. Ensure the status adapter reports independent
`runs` observations: even green checks cannot settle the batch until every
dispatched run is reported completed at the pinned SHA. A failed run overrides
green checks. Use a timed wait while pending; registering a waiter does not
permit bare parking under the default policy. The poller settles dispatched runs
even without coverage. Missing checks after completion fail covered waits.
Before the receipt exists, use `{kind:"publication_ci", snapshot_id, checks}`
with a retained published snapshot and a configured nonempty `vcs.ci_branch`.
The host pins its immutable digest and branch, requires a unique complete
validated receipt match, then observes only its exact SHA. Missing, ambiguous or
corrupt receipt evidence, and explicitly partial or mismatched status evidence,
stays pending; refusal/supersession is not inferred. The publisher may instead
report an exact terminal outcome through the explicitly declared
[host record route](shared-records.md#declared-host-publisher-outcomes), which
wakes the holder when that declared route enables wake, using the same explicit
wait acknowledgement path.
See [the snapshot-bound contract](scheduling.md#exact-sha-work-item-ci-waits).

Both all-green and terminal red results wake the current holder and deliver
bounded `wait_events` evidence with the exact receipt/SHA, check states/run IDs
and conclusion. When the provider reports them, the evidence keeps each
declared check's start, its completion and the derived job time, so the
wall time of the wait is readable from the durable record; the times stay
external-untrusted and the product recomputes the job time itself. Neither changes work-item status. Missing/pending/ambiguous
checks remain unresolved even if the branch has moved. Select the delivered
exact `ack_handle` or `ack_token` in `finish.ack_events` to acknowledge handling at successful
finish; omitted tokens replay. The repository's `finish` path acknowledges
the exact already-delivered event from its frozen role/token/record-digest
manifest, even if the waiter's revision, holder or wait changes; current source
eligibility gates every new delivery. Acknowledgement never changes work-item
status or revives an obsolete wait. This describes repository behavior, not an
installed-host guarantee. Until deployed-host behavior is independently
established, preserve the safe order: acknowledge a handled token in a
successful finish before changing the waiter. If a transition is needed, finish
with the acknowledgement first and perform it in a resumed unit.
Acknowledgement never authorizes another delivery. For a new CI attempt or
changed predicate, use the normal CAS transitions to leave `blocked` and block
again.

For a read-only explanation, call `vcs_read` with `op:"status"` and the exact
`publication_id`. With both `vcs_read` and `work_items_read` grants, `result.ci_waits`
explains only the caller's current blocked `ci` waits for that receipt (up to 10,
by item ID). Each declared check reports `{check, observation, exact_name_count,
wrong_sha_count, state?}`. A supplied `branch_mismatch` takes precedence over
`absent`, `duplicate` and `wrong_sha` (in that order). The default adapter
wrapper echoes the requested branch, so equality is not proof of an observed branch.
Only a unique exact-name match at the pinned SHA without a branch mismatch
includes the validated adapter `state` (1–64 characters). Its `observation` is
`terminal` or `nonterminal` when the adapter declares `terminal` on the row;
without a declaration it is `terminal` for `success` or `failure`, `cancelled`
for `cancelled`, and `nonterminal` otherwise. Cancellation even with `completed_at` supplies no
terminal evidence or acknowledgement token. If a replacement run targets a
new receipt, use the CAS transitions above to rebind to that receipt and its
exact check names; the old wait never follows a new head.
`observed_checks` lists up to 32 validated check/SHA/state/run identities
from the same response, including other SHAs and the adapter's `terminal`
declaration when it supplies one; both lists have truncation flags.
A selected item with safely read malformed or invalid acknowledgement content
reports `"acknowledgement":"corrupt"`; valid and absent acknowledgements omit
that field. This does not say that an event was acknowledged. The projection
reads and validates local result and acknowledgement records without returning
their bytes or changing them. Unsafe paths, oversized or unreadable records,
invalid result evidence and ledger failures refuse the status projection instead
of being classified as acknowledgement corruption. The item bound and
truncation flag apply to this diagnostic too.

The same receipt-bound diagnostic also carries `ci_request_state` for that exact
`publication_id` and `published_sha`: `{"state", "request_ids", "truncated"}`
where `state` is `not_requested` (a validated seek index establishes no exact
publication/SHA request), `not_dispatched` (validated no-spend), `unresolved`
(a dispatched request that may still produce evidence), `resolved` (validated runs), or `unknown` (invalid,
incomplete, pending reservation, or not safely establishable; never
`not_requested`). `request_ids` holds at most eight validated matching request
identities, newest first. `truncated` marks identities omitted by the display
count or row-size bound; `unknown` signals incomplete evidence. The fact is
derived on each response from validated local `CiRequests` records only using
the configured `CiRequestEvidence` policy: bounded reservation and
seek-retirement journal reads, one seek-index read (64 KiB), an exact
retirement check (8 KiB) for a missing seek, and bounded
dispatch/outcome record reads per indexed entry. Missing policy also reports
`unknown`. It performs
no `daily()` scan, adapter or network call,
dispatch, lock, index creation or retirement, or inference of remote
inactivity. A pending or invalid reservation journal, invalid retirement
journal, or retirement naming this receipt never reports `not_requested`; any
corrupt or incomplete entry reports `unknown` even alongside `resolved`, and
`unresolved` takes precedence over `resolved`. Trust is locally recorded
evidence (`recorded-local-untrusted`); the projection is holder-only (only the
caller's matching waits produce it), read-only and fail-closed.
Names are exact: a raw job name never aliases a workflow-qualified name.
Absence describes only this response, not failure: the exact name may appear
on a later poll. Normal `checks` stay filtered to the receipt SHA. Provider observations
are external-untrusted invocation evidence only: they neither persist poll state
nor wake, acknowledge or transition work, and status reads make no extra adapter
call. Callers without either grant and ordinary branch/SHA status reads get no
diagnostics. Existing status validation bounds and refusals still apply.

See [the full wait contract](scheduling.md#exact-sha-work-item-ci-waits) for
bounds, restart/replay and failure behavior.

### 外部公開の記録 (operator-run publisher)

The operator's own harvest publishes approved commits to the development branch
outside Mizu. Record what it published so the project keeps a durable
source-to-published identity and a CI wait can be pinned to that exact SHA:

```sh
mizu publication record demo \
  --branch mizu \
  --contains-publication 89abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234567 \
  --published-sha 0123456789abcdef0123456789abcdef01234567 \
  --code-digest 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef \
  --snapshot-id 89abcdef0123456789abcdef0123456789abcdef0123456789abcdef01234567 \
  --projection-schema 1 \
  --projection-algorithm mizu-public-source-v1 \
  --projection-digest fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210 \
  --approval '<operator approval message id>'
```

Exactly one of `--contains-publication` and `--line-start` is required. The
first names the branch's previous head that this publication contains; the
second asserts a new line, for a rewritten branch or the branch's first
publication. The assertion is recorded beside the receipt, never in its
publication identity, and a run on an earlier line never covers a rewritten
branch. A receipt recorded without it reads as an unknown line: gap openings
stop there and inherit nothing older.

`--code-digest` names the approved whole capture, not the filtered Git tree.
All three `--projection-*` flags are required: obtain them from the approved
export's `public_source.json` and independently compare the Git tree's curated
source manifest to that projection before recording. These example digests
are placeholders. `--snapshot-id` is optional. Supply it when you know the
exact stored snapshot whose whole capture was published. Mizu verifies that
its manifest exists and matches `--code-digest`, even if it has aged out of
rolling history. This creates a schema-5 receipt whose ID also binds the
snapshot ID; do not re-record an already recorded publication simply to add
an ID, since both receipts would then be ambiguous for CI. Without the flag,
new external receipts use schema 3 (schema 4 with lineage), as before. The
local command can wake the bound snapshot's author with a `published` held
fact after recording the receipt. This is best effort, and repeating the
command does not duplicate a retained fact. Without a snapshot binding, the
command does not infer the current snapshot or its author, even if the code
digest matches. This wake is independent of CI and does not establish CI
acceptance.

Mizu's own VCS writer records
its exact opening snapshot when that is the captured tree, without changing
its dispatch ID or rebinding an existing receipt on replay.

Before upgrading, operations must complete the line assertion on receipts
recorded without it, from the published repository's own history:

```sh
mizu publication complete-lines demo --repository /path/to/published-repo
mizu publication complete-lines demo --repository /path/to/published-repo --apply
```

The first form only reports what it would write. For each branch it visits
the receipts in recorded order and asks `git merge-base --is-ancestor
PREVIOUS NEXT`; the later publication records the earlier one as
`branch_parent` when it is contained, and null when it starts a new line.
When the reverse containment holds instead, the recorded order contradicts
ancestry: that branch is reported under `conflicts` and stopped, never
turned into a line start. Existing assertions are never changed; a non-null
parent that is not its recorded predecessor is reported under `conflicts`
and does not block the other receipts. `--apply` writes the completed
receipts and their archive witnesses, then rebuilds the key inventory under
the publication lock; it refuses when any pair is undecided or any receipt is
unreadable, so fetch the missing objects and rerun. Retired branch summaries
keep their place in the recorded order, so a live receipt is never linked
past an archived predecessor. The field stays outside the publication
identity and the key index, so IDs do not change; readers fail closed on an
uncompleted receipt, so finish this before installing.

Before upgrading, operations must rewrite unprojected product intents and
receipts (schema 1) and external receipts (schema 2) offline. Runtime readers
accept only the current product schema 3 and external schemas 3/4/5; unsupported
integer versions report their found and expected forms, never convert on read.
Preserve the operation and evidence, including whether publication actually completed.
Add `projection_schema`, `projection_algorithm` and `projection_digest` from
the approved export verified against the published tree (for an intent alone,
the intended export). Stop if the projection cannot be established.
Use schema 3 and recompute `publication_id` as SHA-256 of canonical JSON:
`op`, `branch`, `code_digest`, the three projection fields and either
`source_commit` (product) or `published_sha` (external). Do not infer lineage
or snapshot bindings. Rename records and rebuild the key inventory, CI seek
proofs and dependent identities, including CI requests and acceptance,
queue `publication_refs`, work waits and resolutions, and held facts.
Follow [CI evidence before installation](#ci-evidence-before-installation)
for dispatch provenance. Preserve published SHAs and run evidence; do not
republish or redispatch. Switch the consistent store as a unit.

`--source-commit` and `--run` are optional references to the published tree and
the publisher run. The record is create-only and idempotent: repeating the same
command replays the stored receipt, and a request that disagrees about the
approval or the run is refused. The published SHA and the approval reference
are the operator's assertion; Mizu never infers a published SHA from a branch
head, and CI evidence must still confirm that exact SHA.

List the recorded receipts of a project (read-only):

```sh
mizu publication list demo
mizu publication list demo --branch mizu --code-digest 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
mizu publication list demo --published-sha 0123456789abcdef0123456789abcdef01234567
mizu publication list demo --cursor pub1|63871286400000000|0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
```

Receipts come back newest first by recorded time, with the publication ID as
the tiebreak. The listing returns one bounded page: `publications` (at most 100
summaries), `total` (all matching receipts across pages), `truncated` (whether
more matches follow this page), `scan_stopped` (whether a scan bound cut the
search short, so `total` is a lower bound and a receipt may exist beyond it)
and `next_cursor` (pass it as `--cursor` to fetch the following page; null on
the last page). A record that cannot be read is skipped, never listed
unvalidated. A listing is capped by both `[publication_evidence]` budgets and
reads the writer-owned key index as a complete inventory: a wider request gets
a shorter page and a real continuation, so continuations and exact filters
reach every indexed receipt even when a directory scan would stop early; only
that page's receipts are revalidated before being returned. Strict listings
and stale, incomplete or mismatched current inventories use the bounded scan;
`scan_stopped` means the count is a lower bound.

#### Publication key index

Files in `evidence/publication-keys` use UTF-8 canonical JSON: keys sorted,
compact separators, no NaN and one final newline. The key index and branch-head
files are each bounded to 1 MiB. `receipt-key-index.json` has exactly
`schema`, `stamp`, `entries`, `keys` and `incomplete`; `schema` is 6,
`stamp` is the receipt-directory `[mtime_ns, size]` or null when it is absent,
and `incomplete` is boolean. Each `entries` row has exactly
`publication_id`, `kind`, `sha256`, `order`, `branch`, `code_digest`,
`published_sha` and `snapshot_id`. `kind` is `receipt` or `external`; the
hashes and IDs are lowercase SHA-256 hex, `published_sha` is a valid 40- or
64-hex SHA, and `snapshot_id` is either null or a lowercase SHA-256 hex value.
`order` is the UTC microsecond order derived from `recorded_at`, or zero for
unstamped product receipts. Each `keys` row has exactly `branch`,
`code_digest` and nonempty `publication_ids`; these rows partition the entry
IDs by branch and code digest, with every entry ID present once.

`branch-heads.json` has exactly `schema`, `stamp`, `index_stat`, `entries`,
`histories`, `incomplete`, `live_digest` and `checksum`. Its schema, stamp and
incomplete flag match the key index. `index_stat` is `[inode, ctime_ns,
mtime_ns, size]` for the key-index file; `entries` contains the greatest
`(order, publication_id)` row for each branch. `live_digest` is SHA-256 of the
canonical current key entries sorted by `(order, publication_id)`. Each
`histories[branch]` value has exactly `stat`, `count` and `digest`, where
`stat` has that same four-field order, `count` is the positive line count, and
`digest` is the rolling branch-history checksum. `checksum` is SHA-256 of the
canonical branch-head object without `checksum`.

Each branch archive is
`branches/<sha256(canonical({"branch": branch}))>.jsonl`. Rows are canonical
JSON plus a newline, in ascending `(order, publication_id)` order, with at
most 32 KiB per line. Every row has exactly the key-index witness fields plus
`op`, `approval`, `source_commit`, `run`, `projection_schema`,
`projection_algorithm` and `projection_digest`; `recorded_at` and
`branch_parent` are the only optional fields. The current receipt rules
constrain their values (`recorded_at` belongs to external receipts, while
product receipts have order zero). Starting from the empty string, each
rolling digest is SHA-256 of the previous lowercase hex digest as ASCII
followed by the next canonical row including its newline. A retired witness
at `retired/<publication_id>.json` is the exact eight-field key-index entry
plus `checksum`, SHA-256 of that entry's canonical JSON without `checksum`.
These witnesses belong to archived publications, not the live index.

Schema 6 is the only supported publication-index and branch-head format.
Unsupported integer schemas are refused with their found and expected versions;
missing or non-integer schema values are malformed, not treated as a version.
Mizu does not convert schema-5 indexes or earlier key-only branch archives, and
there is no in-product index-upgrade command. Before starting a project with
older publication data, stop all project processes and use an external
migration tool to write the current formats described above. Preserve receipt
identities and every dependent CI, queue and work-item reference; do not infer
lineage or publication outcomes. A stale or structurally damaged schema-6
key index is rebuilt on a receipt write from validated current receipts and
checked branch archives/retirement witnesses. This is derived-index recovery,
not an upgrade: older schema values and a missing index beside existing receipts
are refused, never relabeled. Incomplete current evidence remains marked
incomplete and keyed lookups fail closed. If the writer cannot prove a complete
current inventory, stop and restore or repair it externally from current
receipts and witnesses. Empty stores create their current inventories on the
first receipt write.

Receipt writes enforce `[publication_evidence]` bounds on their writer-owned
index. Every write keeps the incoming and newest per-branch receipts, retained
snapshot digests, pending CI requests and work-item waits, exact work-history
dependencies, bound promotion lineage, configured queue `publication_refs` and
publications backing retained CI acceptance objects. Even unindexed objects
need their publication for audit and recovery. Clearing a wait does not remove
its queue history; once the body is removed, the next write can retire a
receipt with no remaining references.

The writer holds publication and index locks, taking acceptance and (when
configured) queue locks without waiting through discovery and unlink. Across
citing queues, `name_processing_limit` bounds candidate slots and `record_limit`
bounds bodies. The queue writer maintains `citations.sqlite3` from immutable
messages, including referenced bodies below the retention prefix. Only citing
bodies are reread, checking their hashes and the candidate count. Query indexes
cannot prove coverage here: their keys expire at the prefix. Snapshot GC still
checks the full retained history.

A missing index or changed coverage (queue head, message directory identity or
timestamps, field schema or citation declarations) requires a complete bounded
scan before retirement. This includes upgrades and interrupted mutations.
Allow names for stale candidates plus message and tombstone names, and records
for all retained bodies. If necessary raise both budgets for one successful
rebuild. Never edit message files in place. A SQLite failure in citation
maintenance does not block queue appends, replay or removal. Unsafe paths
still fail closed. Later writes cannot extend coverage past a missed append.
An unreadable or inconsistent index blocks retirement. With the project
stopped, move the derived `citations.sqlite3` and any journal aside together
to force a rebuild.

The acceptance object scan independently uses both limits. It scans only
`evidence/acceptance/objects` (schema-2 CI receipts, indexed or not), never
the first-writer index or the schema-1 `local` inventory. Duplicate IDs and
misplaced objects fail validation; recovery only rebuilds missing indexes.
See [offline preparation](#retained-acceptance-before-installation).

Busy locks, pending queue mutations, malformed evidence or scan
overflow skip retirement; the next write retries. Keep budgets large enough
for retained histories or receipts can accumulate. A write refuses only when its name scan
exceeds `name_processing_limit` or the index exceeds the fixed `KEY_INDEX_BYTES`
capacity; `record_limit` bounds discovery scans and candidate listing, not the
writer index. Collection runs under the writer lock,
validates each victim's bounded bytes and saved digest before unlink, and
refreshes the index from its directory if an unlink is interrupted. There is
no age-based pruning.

A role discovers the same receipts with the `vcs_read` op `publications`
(`{"op":"publications"}`, optionally with `code_digest`, `branch`,
`published_sha` or `cursor`); it reads local durable evidence and contacts no
provider. Follow `next_cursor` with the `cursor` argument to page through all
receipts, newest first.
Use the returned `publication_id` as the `publication_id` of a `{kind:"ci",
publication_id, checks}` work-item wait.

## バックアップと復元

プロジェクトを一時停止（`pause`）した状態で取得します:

```sh
mizu pause demo
mizu backup demo /secure-backups/demo-checkpoint.tar.gz --verify
mizu restore demo-restored --archive /secure-backups/demo-checkpoint.tar.gz
mizu status demo-restored
```

- 復元先には新しいプロジェクト名を指定します（常に unarmed かつ paused で初期化）。
- `mizu backup --verify` はアーカイブのメンバー数 (`members`) と既定の復元メンバー上限 (`default_restore_member_limit`) を報告します。メンバー数が既定の 100,000 件を超える場合は、内容を確認したうえで `mizu restore NAME --archive FILE --max-members N` を明示してください。
- 展開バイト数は独立した 1 GiB 既定値で制限され、大容量時は `--max-bytes` を別途指定します。パストラバーサルや危険なリンクは上限を変更しても拒否されます。
- バックアップ対象は `storage.py` の `MEMBERS`（目標、設定、スナップショット、提案、成果物、役割ごとの現行研究状態、typed source citations が保持する fetch receipts 等）です。`role-state/<role>.json` は raw record として保存し、role lock と `.new-*` 一時ファイルは含めません。Git の完全な履歴、運用者共通設定（`config.toml`）、認証情報、共有日次予算は含まれません。復元内容をレビュー後、`mizu arm` で承認します。

## バージョン更新とロールバック

開発用の `work_open_requests` を使う場合は、新規導入時も更新時も、書き込みを停止し、
[結果キューの移行手順](../examples/development/policies/messages.md#work_open_results) に従って
`python3 examples/development/migrate_work_open_results.py PROJECT` を `complete` まで繰り返します。
中断後も同じコマンドで再開できます。復元時は進捗ファイルとキューを一緒に戻してください。

新しいソースコードツリーの内容をレビューした後、`./scripts/setup.sh --stage-only` を実行します。コマンドの出力に表示された候補版の絶対パスを記録してください（初回セットアップ時を除き、通常の既定動作もこのステージング処理となります）。

更新を適用（昇格）する前に、稼働中の全プロジェクトを一時停止（pause）し、すべてのサービスおよびタイマーを停止します。各役割の実行時刻や周期を変更した場合は、`mizu service` コマンドでサービス定義を再生成し、`daemon-reload` を実行してください。

```sh
./scripts/setup.sh --promote /absolute/path/to/releases/CANDIDATE
mizu service demo  # スケジュール設定を変更した場合は再生成 (OS既定のディレクトリへ出力。--directory で指定も可能)
systemctl --user daemon-reload
mizu doctor --sandbox --sandbox-image <digest-pinned-candidate>
mizu smoke --live
# 各種テストの成功を確認した後、必要なサービスを起動してプロジェクトを resume します
```

昇格（promote）処理時には、導入時に記録されたソースコードのマニフェスト、ファイルのハッシュ値、実行権限ビット、および依存パッケージロックファイルのハッシュ値が検証されます。これは同一運用者によるステージング後の意図しない変更を検知するための仕組みであり、暗号署名の検証や悪意ある別ユーザーによる改ざんを防ぐものではありません。また、インストール済み依存ライブラリの全バイナリ検査や脆弱性スキャンの代わりになるものでもありません。

Use the candidate release's installer. With the configured projects stopped,
promotion verifies the staged manifest and dependency locks before switching
`current` and the `mizu` launcher. An unreadable or incomplete verification
blocks promotion. The result includes `mode_change` (`from`/`to`) when the
installer changes the agent runtime mode. Promotion switches code only; it
leaves project data, budgets and side effects unchanged. Services stay stopped
until you start and arm them explicitly.

[Prepare queue state before installation](#queue-state-before-installation).
Use `--stage-only` to preview a staged release without switching `current`,
even on a first install.

If you want a checkpoint before upgrading, take one yourself with the
[backup and restore](#バックアップと復元)
procedure: pause the affected projects and run `mizu backup PROJECT FILE
--verify` for each, then keep the archives outside the tree for the rollback
window. These archives contain private code and evidence; protect them as you
would other project backups. A backup is your own precaution, not a step the
installer performs.

Activation removes the replaced managed release; keep its source bundle
through the rollback window. To roll back code, stage and promote the earlier
release with its installer. To roll back data, restore a checkpoint taken
before the upgrade into a new, unarmed project as described in the backup and
restore section; restore never overwrites an existing project. Review the
restored project before arming it.

既存のポリシーファイル（`policies/*.md`）は自動更新されないため、新バージョンのテンプレートとの差分を手動で確認して反映してください。

自律ロールである Maintainer にこの昇格権限を与えることはありません。Mizu 本体の保守作業は、独立した隔離コピー環境で実施します:

```sh
mizu init harness-candidate --source /path/to/reviewed/clean/source \
  --goal examples/MAINTENANCE.md --roles maintainer,maintainer-searcher \
  --verify 'python3 -m unittest discover -s tests -q'
```

Git リポジトリからソースツリーを取り込む場合、作業ツリーがクリーンな状態（未コミットの変更がない状態）である必要があります。通常のディレクトリを取り込む場合は、不要な一時ファイルなどを除外した上でコピーされます。Maintainer による改善提案や修正結果は必ず人間がレビューし、公式リポジトリおよび新版ソースツリーに反映した上で、改めて通常のセットアップ手順に従って導入してください。

サービス名は `mizu-<プロジェクト名の文字数>-<プロジェクト名>-<ロール名>` です。旧名の定義は所有を確認して手動移行します。macOS/Windowsのcalendarには `timezone = "local"` を明示します。所有一覧と時刻基準は [契約と移行](completion-contracts.md) を参照してください。

### 記録済み根拠の説明

```sh
mizu explain demo                 # プロジェクトに有効な役割が1つの場合
mizu explain demo --role worker   # 複数役割の場合は対象を明示
```

`mizu explain` は単一役割の JSON 根拠ビューを標準出力に返します。トップレベルは `schema_version` / `generated_at` / `project` / `role` / `observation` / `project_facts` / `role_facts` です。`project_facts` は保存済み control（reasonは512文字まで）、プロジェクト全体の現在snapshot、読み取り専用budget peekです。`role_facts` は対象roleのhealth/active記録、設定済みprofile/selector、daemon/interval/calendar/on-change/キューソース/CI-wake設定、選択制約、最終run結果（`runs/<id>/result.json`または`error.json`からの`kind`/`status`/`finished_at`のみ）とprobe待機（`selection/<role>-wait.json`からの`next_evaluation_at`と監査run）を含みます。保留中キューや構造化waitの内容は走査が必要なため対象外とし、`unknowns`に残します。選択制約ではblock key、sponsor project/role、rule、probeのnext timeと`until`、観測時刻での`probe_due`を示します（実際のprobe起動やsponsor認可を確認した意味ではありません）。selectorが設定されたroleでは、run履歴を走査しないため`current_choice`は`unknown`です。selectorがなければ設定済みprofileを示します。出典はローカルのbounded current recordと静的role設定に限り、任意のerror textやキュー本文は出力しません。control/health/activeは各64 KiB、selection stateは既存の1 MiB上限、budget peekは当日ファイルを`limits.budget_day_file_bytes`（既定4 MiB）まで読み、上限超過はcounterなしの`unavailable`として報告します。値を大きくするとstorage/read/parseの資源使用量も比例して増えます。budget peekは`gc`を行いません。コマンドは状態を書き換えず、engine/modelやVCS、service managerを呼びません。欠損・不正な個別記録は`absent` / `unavailable`として値を捏造せず示します。設定やproject/role指定が無効ならstderrにエラーを出して失敗します。修復後はコマンドを再実行してください。

選択結果の予測、run 履歴の走査、キュー本文の読み込み、process/service-manager の確認は行いません。正確な次回起動、外部サービス状態、queue 順位、active process の生存・yield 可否、および pending キュー/structured wait は未検査であるため `unknown` として明示します（役割の最終記録 outcome は `role_facts.last_outcome` で報告します）。snapshot の outcome はプロジェクト全体の outcome であり、この役割の outcome ではありません。この出力は複数ファイルをまたぐ非 atomic な記録時点の観測で、scheduler verdict ではなく、役割が実行されるかどうかを示すものではありません。既存の `mizu status` は従来どおりです。

### Local driver-dispatch measurements

`runs/<run>/dispatch-attempts.json` is best-effort measurement evidence (schema
2), not admission or cache-affinity policy. Each physical driver call made by
`Engine._execute` has a record keyed by that context's `execution_attempt`:
initial dispatch, selector fallback/retry, wrap-up and missing-finish
continuation. Consult/delegate children retain their own records and parent-run
reference; join by `(run, execution_attempt)`, not attempt number alone (children
can start at zero). Calls directly to a driver outside the Engine are not covered.

The record includes the actual selected role/profile and configured adapter
engine, class (`normal`, `consult`, `delegate`, `ephemeral`), phase, UTC start/end,
monotonic elapsed seconds and `started`/`returned`/`raised` status. Returned means
the driver returned, not that the unit published successfully. Timing includes
local evidence overhead, not just provider inference. Missing profile/engine
identity is null with an unknown reason. No prompts, native session identifiers,
private paths, provider errors or arbitrary provider payloads are copied here.

Usage totals and distinct observed provider/model pairs come **only** from
`runtime_usage`/`runtime_models` entries for that attempt, never the cumulative
unit result or configured model name. Each token total is null unless every
reported observation has a valid recognized value for that field; explicit zero
is retained. Usage status is `unknown`, `partial` or `known` (all five fields
reported); these describe reported observations, **not completeness of provider
reporting**. Unknown keys are bounded, missing model attribution is marked, and
missing/unrecognized usage is never synthesized as zero. Adapters that supply
only final result usage, not runtime observations, therefore remain unknown.
This ledger does not replace the existing usage dashboard or accounting.

A passive observer of the driver's local `session_record` selection retains an
opaque content-bound key, local rotation generation, prompt mode and rotation
reason only if profile/key/generation match the captured prompt projection.
`prompt_projection.json` now names its selected `profile`. Selector fallback
keeps its actual selected profile in the dispatch record but cannot borrow the
original profile's projected session: session/prompt fields are null with
`prompt_profile_mismatch`. Other unknown reasons cover nonpersistent sessions,
missing projection/driver observation and session mismatch. Matched continuation
prompts use mode `continuation` and do not repeat an earlier rotation reason.
These are local selections, **not proof of provider conversation/cache residency,
a cache hit, or a TTL guarantee**. Native provider state can still change.

Each schema-2 attempt always has both `dispatch_ordinal` and
`dispatch_sequence_id`: a usable reservation is a positive integer ordinal and
32-character lowercase-hex identity; failed or uncertain reservation records
both as null. Schema-1 files and schema-2 attempts missing either field are
malformed and never contribute to aggregates. No old counter is upgraded.
Matched persistent selections reserve a source-owned ordinal and identity per
session key/generation before the provider call can finish. The sequence identity
is stable across generation rotations but is recreated when explicit reset removes
the session state, so a reused deterministic session key cannot join old and new
ordinal streams. Peeks never reserve. Ephemeral/nonpersistent selections do not;
a persistent selection with uncertain attribution may consume an ordinal while
keeping its session identity unknown. Instrumentation failures leave both fields
null and poison the witness where possible. Reservations are never reclaimed
after a failed/crashed call or missing/evicted run evidence. The session directory
owns only the exact current `dispatch-order.json` object (`generation`, positive
`ordinal` and `sequence_id`, at most 256 bytes) and a stable `dispatch-order.lock`
witness (two preallocated bytes: `00` clean, `0!` poisoned). Missing, corrupt,
old two-field counters or unsafe state leave order unknown until explicit session
reset; no individual evidence file should be repaired or deleted to resume
counting. Updates use the portable cross-process lock **nonblocking**, then the
normal atomic/fsynced replacement; there are no lock waits or retries. Generation
rotation updates the healthy counter on its next reservation, not a history of
counters; explicit session reset removes both files and the next reservation gets
a new identity. Lock failure or a failed reservation leaves order unknown. A
failure poisons the witness where writable, so later calls cannot bridge a lost
unnumbered attempt; it stays unknown until explicit session reset, even across
rotations.
Managed session components and regular, non-hardlinked files are checked without
claiming portable TOCTOU pinning; the configured data root is trusted. As with
other synchronous evidence I/O, a stalled OS operation cannot be preempted. This
adds no execution exclusion or provider retry.

Retention and sampling belong to
[`[dispatch_evidence]`](configuration.md#dispatch-evidence): defaults retain a
tail of 64 attempts and 256 KiB of strict finite JSON per run, sample 16 model
pairs and 20 unknown usage keys per attempt. Oldest records are removed to
satisfy either retention bound and `dropped_attempts` reports the loss; a tiny
byte budget can leave an empty attempt list. The fixed 256-character safety
ceiling (`MAX_TEXT` for identity labels) keeps oversized labels unknown rather
than truncating them into false identities; unknown usage keys use the fixed
`MAX_ATTEMPT_USAGE_KEY_CHARS = 256` safety ceiling in `usage.py`. `[usage].unknown_keys` independently controls
summary sampling, not these stored samples. This per-run
measurement log is compressed/dropped by `mizu prune` according to
`event_log_compress_days` and `event_log_retention_days` (defaults 7/31 days;
0 disables each stage). Atomic replacement with staged-data fsync
(and a POSIX containing-directory sync; no Windows directory-flush guarantee)
writes a start before calling the driver, updates local session
selection when observed, and settles timing/attempt-only facts in `finally`.
A crash can leave `started` without an end; later observations may still exist in
`runtime-usage.json`, joined by attempt. Each `_model_usage` bridge frame is
capped at 65,536 canonical bytes, and the run context retains at most 4,096
observation rows; these are fixed run-local safety bounds, separate from
configurable `[dispatch_evidence]` attempt retention. Over-limit runtime-usage
reports are refused and may leave usage facts incomplete. For
`dispatch-attempts.json`, write/measurement failures are swallowed and do not
retry, cancel or change model execution; its evidence can consequently be
missing or stale and is not an audit-completeness guarantee. Scheduling remains
FIFO with unchanged slot/role/workspace locking, provider TTL and session policy.

`mizu usage` also exposes a read-only shadow view `cache_affinity` built only from
those same `dispatch-attempts.json` files: at most the 200 most recently modified
run directories are scanned (`runs_scanned`, with `runs_truncated` marking a
larger candidate set). Each file uses the current `[dispatch_evidence]` byte
cap and only its newest `max_attempts` attempts are scanned, even for older
records; attempt-cap omissions set `truncated`. Symlinks are refused; malformed or unreadable files are counted as
`cache_affinity.skipped_records` without failing the command. `total` counts
eligible attempt rows within these caps; at most 200 are returned by default, with
`truncated` marking omitted rows. Each row keeps only
run id, role, execution-attempt index, start/end timestamps, engine, the dispatch
`profile` (a nonempty string of at most 256 characters, otherwise null), a single
`provider`/`model` pair, `model_attribution_unknown`, the local
session key/generation and prompt mode when the key is a 64-character lowercase
hex digest and the generation is a nonnegative exact integer (otherwise null),
usage status, raw input/cache-read/cache-write token counts, the derived
`prompt_input_tokens`, and `cache_read_share_of_input`. The denominator follows
the built-in engine usage contracts: Pi/pi-durable and Claude sum mutually
exclusive uncached-input, cache-read, and cache-write buckets; Codex input counts
include cached input, so its reported input total is used directly (see the
[Codex usage type](https://github.com/openai/codex/blob/main/codex-rs/exec/src/exec_events.rs)).
The Pi formula matches the pinned Pi 1.7.0 [cache-stat implementation](https://github.com/earendil-works/pi/blob/v1.7.0/packages/coding-agent/src/core/cache-stats.ts);
Anthropic documents the same sum for Messages input in its [rate-limit usage
fields](https://platform.claude.com/docs/en/api/rate-limits). Unsupported
engines, invalid input totals, nonpositive/overflowed prompt totals, or
missing/invalid Pi/Claude buckets produce a null `prompt_input_tokens`; for
Codex, `input_tokens` alone is sufficient, while missing or invalid cache-read
detail leaves its share null. For every engine, a cache read greater than the
derived denominator also produces a null share.
`cache_read_share_of_input` divides cache-read by
`prompt_input_tokens`, not by the raw `input_tokens` field when that field is only
uncached input. Only a single known model is attributed: `provider`/`model` are
copied only when the attempt reports exactly one valid pair (each a nonempty
string of at most 256 characters) with `models_unknown` false and
`models_truncated` false; otherwise both are null and
`model_attribution_unknown` is true. Native provider session identifiers,
arbitrary model lists, and arbitrary usage payloads are never copied. Rows are ordered
most-recent-run first (newest attempt first within a run), capped at 200 rows with
`total`/`truncated` marking the loss. This is observed cache-read share and local
session grouping only, not proof of provider cache residency or TTL, and it does
not affect scheduling.

### 監視処理の資源使用

POSIX のエンジン出力は pipe readiness で待機し、入力がない間の読み取りを
繰り返しません。出力・EOF・既存のレコード上限は従来どおり処理します。
汎用子プロセスの終了・出力エラーは監視を起こし、停止権限・動的期限は
最大50ミリ秒周期で再確認します。pipe 待機は100ミリ秒以下で解除可能で、
Windows の匿名 pipe は既存の PeekNamedPipe 経路を使います。
イベント証跡の公開は保持済みバッファから直接行い、同量の bytes コピーを
作りません。保持上限・切り詰めの記録・原子的公開は変更しません。
スナップショットの除外照合は同じ fnmatchcase パターンを結合した式を
最大16ポリシー分だけ保持し、パス名や検証結果をキャッシュしません。


### Active work holds and review age

The ledger does not cap `doing` holds or hide open items behind them.
This does not change exclusive writable-workspace access. To migrate existing
settings, stop writers and edit the deployment configuration before restarting
or running a migration that loads it:

1. For each holder role, take its `roles.<name>.work_items_doing` value,
   otherwise `[limits].work_items_doing`, otherwise 1. Remove both retired
   keys wherever set, including in included files. The loader rejects them.
2. To keep that target, copy [work_limit.toml](../examples/development/work_limit.toml)
   into the role's policy directory and set `max_doing` to the effective value.
   Append its path to the existing `policy` list (convert a single path to a
   list first). Use distinct directories for different targets. For example:
   `policy = ["policies/shared.md", "policies/worker.md", "worker/work_limit.toml"]`.
3. Check that the composed policy has the intended target. With native tools
   this is a holder instruction, **not** atomic admission. The development
   `work_action` queue driver enforces it under its writer lock (default 1
   without the file). It requires a single such policy part containing only
   a positive integer `max_doing`; malformed settings fail claims and ready
   reads. Existing holds and history need no rewrite.

Open-work rows (including read-only CLI status), by-ID explanations, submitter
status and ready-work prompt rows expose `doing_since` and `doing_age_seconds`.
The first is the timestamp of the start of the current uninterrupted `doing`
run, derived from the validated append-only chain; same-status revisions do
not reset it. Non-doing records have null start/age. Age is nonnegative whole
seconds, separate from `updated_at` / ready-work `age_seconds` and origin
`stale`. A future start after clock rollback has age zero. The 86400-second
(24-hour) review threshold lives in the shipped worker role policy
(`policies/worker.md`); deployments adjust it by editing that policy text;
remove `[limits].work_items_stale_seconds` before loading the new version. Malformed history fails closed, never an invented
age. No stored records, page/history limits, ready-set signatures or wake
rules change. These fields are review visibility only: no automatic expiry,
reassignment, writer-authority change or admission bypass.

### Bind delivery before closing a work item
The following procedure uses the example deployment's strict default.
For other [completion rules](configuration.md#work-item-completion-evidence),
follow the effective requirements shown in your transition tool.

With `work_items_transition`, first move the item to `doing`, then append a same-status `doing` revision with `snapshot_id` naming the exact retained published snapshot that delivers it (the binding event stores `snapshot_id` as null and persists exactly `{snapshot_id, code_digest, binding_rev}`; only a required `done` proof also takes `snapshot_id`). Scope is the holder's editable plan and may change on any transition, including bind and closure, without a reason. Use the returned
revision for the next CAS. Bind before history eviction; a manifest existing
on disk alone is not sufficient. Binding and publication serialize under the
publication lock, before the records lock.

Once bound, ordinary `done` names that exact ID as `snapshot_id` and requires
valid embedded verification or matching late retained acceptance. Independent
workspace changes and subsequent history-index eviction do not invalidate a
binding. Scope changes keep the old binding as history and never silently clear it; scope never gates closure, so no re-binding is required for a scope edit alone. A dropped-to-done correction requires an already
recorded binding and independently retained acceptance, leaving the earlier
dropped revision untouched. Ordinary transitions offer no other terminal
reopening; the default-disabled `work_items_reopen` capability, together with
`completion_evidence.reopen_roles` membership, instead appends an audited
done-to-open challenge revision.

On stale CAS, re-read; on missing/corrupt evidence, stop and repair through
operator evidence recovery rather than editing the ledger or snapshot. Retry
after cancellation by reading the current revision first: an append may already
have committed. These operations publish nothing and schedule no work.


### Retire revision-exhausted work without claiming completion

The ordinary immutable chain is capped at **256 revisions including its seed**.
The final ordinary CAS (255 to 256) still works. A nonterminal item at 256 may
only leave the ledger through an explicit `work_items_transition` to `dropped`,
with `expected_rev: 256` and a required nonblank reason (1–4000 characters).
Omit `scope`, `snapshot_id`, `wait`, `smoke_refs` and `source_refs`: retirement cannot set scope, delivery/verification evidence, waits or item-level reference lists. As with an ordinary drop, terminal status releases those
smoke and source references from live retention while preserving their history. This
is **not completion**, cannot create revision 257, and permits no later
reopening/correction. Already terminal
ordinary chains cannot be retired again. Unfinished scope still needs an explicit owner/replanning decision; retirement never infers delivery.

The existing transition capability and runtime-bound actor authorize this
operation; there is no caller-supplied actor or new grant. Under the same
transition locks, the store fully validates the seed, every ordinary revision
and retained delivery/verification evidence before appending ordinal 257 to
`queues/work_history` (the retirement record). Its schema is exactly:
`schema: 1`, `request`, `request_sha256`, `chain_sha256`, `created_at`.
`request` contains exactly `id`, `expected_rev`, `status`, `actor`, `reason`;
reason is trimmed before binding. Request identity is SHA-256 of canonical JSON.
The chain hash appends `canonical(record) + b"\n"` for the seed and every
ascending revision; because `canonical()` already ends in LF, this is two LF
bytes after each record. `created_at` is a timezone-aware timestamp from the
first commit. The sidecar has the existing
bounded safe-file read limit, while its derived state retains the ordinary
event byte limit. This is append-only authenticated store evidence, not a
signature granting authority to external JSON writers.

Exact normalized same-request/same-actor retries after cancellation or an
uncertain response return the original terminal state without rewriting it.
Different reasons/actors, stale revisions, malformed/gapped/unsafe histories,
wrong-chain or unsafe sidecars fail closed. No direct JSON repair is supported.
Read-only scans and storage audits validate without recovery/writes; only locked
reads recover an interrupted queue append through the queue intent. The fixed sidecar consumes no ordinary revision.

The current projection has `status: dropped`, no holder/wait/doing age, and the
same ordinary `rev: 256`; scope, origin, description, delivery and historical
verification remain intact. By-ID history exposes `retirement` separately,
keeps ascending revisions 1–256 and `history_total: 256`, and never invents a
257th event. Open/ready/held-slot counts exclude the retired item, closed and
terminal-event views include it, and a successful first retirement sends the
ordinary non-authoritative terminal wake hint. No prior terminal event can
share its identity, because only nonterminal ordinary chains may be retired.

**Post-review operator recovery template for qpx:** the exact fields and full
chain of `wi_f53ccb4ea4229eea2911746e3709e24a` are unavailable in this project.
After review and the operator's normal supported runtime rollout, re-read that
item through `work_items_read` in the supported qpx runtime. Verify that the
full chain is valid, the current ordinary revision is exactly 256 and the item
is nonterminal; inspect scope, holder, waits and delivery before deciding to
retire it. From the authorized runtime role, use the existing transition tool:

```json
{
  "id": "wi_f53ccb4ea4229eea2911746e3709e24a",
  "expected_rev": 256,
  "status": "dropped",
  "reason": "Retire revision-exhausted tracking and release its hold; this is not completion and asserts no implementation or verification success."
}
```

Re-read to confirm separate retirement evidence and slot release. On an uncertain
response, retry only the identical normalized request under the same runtime
actor; on any conflict or invalid chain, stop. Do not edit ledger JSON, mutate
the qpx ledger from this repository, or patch an installed runtime. The template
authorizes no deployment and does not assert that this recovery has been run.


## Work-load visibility

There is no project-wide cap on accepted work. Review the bounded
`open_work_items` page in full and delta prompts: roles holding a work-item
capability receive its current `total`, `overflow_count`, truncation/cursor
metadata, and at most `[limits].work_items_prompt` rows by default.
`roles.<name>.context_sections` can include or exclude this section.
Use paginated `work_items_read` when granted to inspect further work. Work-item
creation and operator-led re-seeding remain all-or-nothing with exact retry
semantics. Validation, byte bounds and corrupt-state refusals still apply.

### Failed cooperative safe-point seals

When configured safe-point preemption attempts its finish-only seal, the host
first durably creates `safe-point.json` under the writer/workspace exclusions.
After the checkpoint claim succeeds, a seal, continuation-preparation, or
publication failure leaves that fence and all workspace files intact; the
original run's terminal evidence is retained. If stop, authority, or a deadline
wins before the claim succeeds, the host removes only that unsealed marker and
keeps the existing path. Ordinary failures outside this optional handoff do not
create the fence.

Every later writer still takes ordinary FIFO admission. Before any dispatch or
workspace use, an unresolved fence rejects a different writing role. The original
role can run a single bounded recovery dispatch with only its currently granted
`files`, `read`, `diff`, and `finish` operations: no mutation or engine tools,
selector inference, fallback, or missing-finish follow-ups. It uses the existing
workspace, not a materialization of the previous snapshot. The prior attempt's
finish intent, if present, is supplied as data, not a prescribed outcome. Current
stop, authority, budget and deadline checks still apply. A disabled quantum does
not erase an existing fence or authorize ordinary work in its place.

Recovery publishes the model's normal finish outcome; existing run-bound policy
may record `bounded` instead. Only `continue` prepares a new continuation through
existing exactly-once admission; `wait`, `blocked`, `done`, and `bounded` do not
force re-entry (`done` still requires passing verification). An exact
unpublished prepared continuation can be retired while starting recovery; a
previously reserved successor is first reconciled by its existing admission
owner, never replayed. It may therefore take a subsequent ordinary wake to begin
recovery. No failed attempt's original evidence is rewritten by recovery.

The fence clears only after the exact run's retained seal/snapshot is published
and its `continue` intent, if any, is atomically committed. On restart after
publication but before clearing, admission validates the current pointer/history, exact run,
input parent, durable finish intent and continuation commitment before clearing;
a result file or an unreferenced history generation alone is not proof.
Malformed/ambiguous evidence, a moved head, revoked profile/finish authority, or
an unsuccessful recovery leaves the fence unresolved. Run retention pins its
source/current attempt, snapshot reclamation pins its base/target, and workspace
cache cleanup skips fenced workspaces. Backup retains the marker. A restore
publishes a separate operator checkpoint and remains paused; it does not
implicitly resolve an old fence against that different head. If normal recovery
is impossible, preserve the workspace and evidence for explicit operator review;
do not delete the marker or reset the workspace merely to admit another writer.

The local marker has a fixed version-1 schema (`version`, `role`, `profile`,
`source_run`, `run`, `base`, nullable `snapshot`), a 4096-byte link-safe read bound,
and no model-write API. Its owner serializes mutations under workspace exclusion
then publication lock; creation/replacement and removal use durable filesystem
primitives. No new configuration or external provider call is introduced.

### Shared check cache and status

Read-only status does not prepare execution: it never takes the shared
check-cache lock or fingerprints configured mounts/cache inputs. It reports
`retained_verification` for the published snapshot's code digest when an indexed
receipt exists, including `applicability: "unassessed"`. This is retained evidence,
not currently reusable proof; it may describe different commands, environment or
cache inputs. Status always reports `effective_verification: null` and
`effective_verification_diagnostic: {status: "unassessed", reason: "read_only_status"}`,
whether the cache is owned or free. Historical snapshot `verification` is separate.
Existing late receipts need no migration or status-time write. Selection is
lexical scope-digest order, not newest/best; malformed or unsafe selected evidence
still refuses status. See [check jobs](check-jobs.md) for the exact lookup contract.

A running check may hold the shared cache lock across checkout, execution and
return. Effective-proof consumers (including unit prompts and work-item
completion), unlike status, validate the cache under that lock, but selection
reads no cache content: it matches the fixed slots of the non-cache scope, so a
retained receipt is judged and usable even while a check runs. Only an answer no
slot decides is reported with a `cache_owned`/`uncomputable` diagnostic and
unknown `owner_job: null`; a code with no indexed receipt at all is judged to
have none. Retry cache-aware joins or other undecided effective-proof decisions
after release. Changed or unavailable inputs still prevent reuse; unsafe paths,
malformed evidence and I/O errors are not cache-busy results.

Verification requests made while the configured check cache is owned queue as
explicit unbound demand, never as proof or a shared result. The runner binds the
actual cache under its exclusive lock before staging; unsafe inputs and legacy
missing bindings are refused. Identical unresolved requests in the same run
coalesce, including after start. Terminal requests are addressed by their job ID;
a subsequent submission is new demand, and distinct identical concurrent
demand requires a token the interface does not offer, or waiting until terminal.
Normal queue limits and cancellation still apply.

### Publication lineage observations

The optional VCS-adapter `lineage` object on a successful `push`/`pr` response
is captured create-only with the publication receipt only when valid and the
project's operator-owned `project.toml` `[vcs.lineage_target]` is configured.
The adapter's schema-1 response is an external protocol observation; the
product compares its repository, remote and ref to the expected values
independently and binds the descriptor identity and version into the durable
schema-2 fact. Without a target, or with a missing or invalid observation,
the successful push is unchanged and no lineage is stored. Existing receipts
without lineage are never rewritten. Stored schema-1 lineage is refused with
the found and expected versions; an external migration must re-establish any
needed lineage from authoritative evidence. Neither `publication_id` nor
`code_digest` incorporates lineage.

An operator-run publisher may record the same bounded observation with
`mizu publication record --lineage '<json>'`. The JSON value is capped at
4096 UTF-8 bytes, parsed as finite JSON, and bound to the published SHA and
configured target. A configured `project.toml` `[vcs.lineage_target]` is
required; without it, recording lineage is refused rather than writing an
unbound fact. With lineage the external receipt carries schema 4 with exactly
the schema-3 fields plus the bound schema-2 `lineage`; without it the receipt
stays schema 3 with no lineage. The publication ID never incorporates
lineage, so the same publication keeps one ID. A conflicting lineage on retry
is refused, and a receipt without valid bound lineage stays `unknown`.

For `vcs_read` `status` addressed by `publication_id`, the adapter receives
the established status request containing the receipt's branch and published
SHA; when the selected project's `project.toml` `[vcs.lineage_target]` is configured the request additionally
carries `lineage_target` (`repository`, `remote`, `target_ref`, `version`)
naming the expected promotion target, and `push`/`pr` requests carry the same
descriptor. There are no other lineage-specific request fields. In the same
response as ordinary CI checks it may return one fresh `lineage` object
(otherwise omit it or return null):

* `schema`: integer `1`, the raw adapter observation schema. Mizu adds the
  configured target binding when it stores a new fact (schema 2).
* `repository`: 64 lowercase hex digits, a stable **non-secret** repository
  identity digest shared between push and status observations. It identifies
  the repository behind the expected remote; do not return URLs containing credentials.
* `remote`: the observed remote name, which must equal the configured
  `lineage_target.remote` when a target is configured (no implicit `origin`);
  `target_ref`: the observed full ref, which must equal the configured
  `lineage_target.target_ref` (for example `refs/heads/main` or
  `refs/heads/release-1`; no implicit `main`).
* `target_oid` and `published_oid`: full lowercase 40- or 64-hex Git object
  IDs of the freshly observed destination and the receipt's published commit,
  in the same object format.
* `merge_bases`: an array containing exactly one full OID, the complete result
  of the unique merge-base calculation, in that same object format; an absent,
  empty, or multiple result is not evidence. `target_is_ancestor` is a boolean
  and must agree with whether that sole merge base equals `target_oid`.
* `observed_at`: an aware ISO-8601 timestamp (at most 40 characters), taken
  during that adapter invocation after observing the remote target and
  ancestry. An outside-invocation timestamp is not fresh proof.

The operator-owned adapter is responsible for observing the actual remote ref,
resolving the exact published object, obtaining **all** merge bases and
checking ancestry against the same observation; Mizu validates the bounded
shape and bindings, not the adapter's Git claims. If the remote, history, or
unique result cannot be observed, the adapter must omit the object, not guess.
The regular adapter size and timeout limits and cancellation behavior apply;
there is no extra call or automatic retry. An unavailable lineage field does
not suppress otherwise valid CI status. If the whole status call fails, it
still fails normally rather than inventing CI or lineage facts.

The exact-publication status `result.lineage` contains current `status` and
`reason`, historical `receipt_status` and `receipt_reason`, the validated
receipt `receipt` and current `observation` (null when unavailable). These
facts are also retained in the normal run-local VCS read evidence. The
project-specific `project.toml` `[vcs.lineage_target]` descriptor selects the promotion target:
without it readiness is `unknown` / `unconfigured` and ordinary publish and
CI still succeed. With it, current `ready` / `target_ancestor` requires a
valid bound receipt (schema 2 carrying `expected_repository` /
`expected_remote` / `expected_target_ref` / `expected_version` equal to the
configured descriptor) and a fresh valid bound current observation with the
same binding, the same repository, remote and target ref, and published OID,
with current positive ancestry. The observation time must fall within the
adapter invocation. The target OID may have moved; then `receipt_status` /
`receipt_reason` is `stale` / `target_moved`, whether or not the new target
is an ancestor. Otherwise historical standing matches current standing. For
the same target OID, contradictory saved and current ancestry is `unknown` /
`ancestry_conflict`, never ready. A changed descriptor makes prior bound
facts unusable without rewriting them: `unknown` / `descriptor_mismatch`
(receipt `stale` / `descriptor_mismatch`); first publish a new receipt under
the new descriptor. Stored lineage must use schema 2; an earlier or unsupported
integer schema is refused with its found and expected versions. A schema-1
adapter observation remains transient and may be stored only after binding it
to the configured descriptor as schema 2.

`unknown` also uses `receipt_missing_or_invalid`, `observation_missing`,
`observation_invalid`, `target_mismatch`, `unconfigured`,
`descriptor_mismatch`, or `not_ancestor`. Without a
valid, matching current observation the historical standing is unknown too:
movement has not been established. Wrong repositories, remotes or refs
against the configured target, wrong published OIDs, ambiguous merge bases
and invalid or nonfresh times are invalid, never ready. The same projection applies to current receipts: records without lineage
stay `unknown`; schema 4 adds bound lineage and schema 5 adds exact snapshot
binding with optional lineage. A malformed schema-2 nested observation stays
`unknown`, while any other integer stored-lineage schema is refused on read.
Only a current bound fact matching the configured descriptor can become ready.
New product and external facts bind the configured descriptor identity and
version before storage. A schema-1 adapter response remains a transient
protocol input; new external recording with `--lineage` requires a target, and
no stored unbound fact is rebound retroactively.
The publication ID never incorporates lineage. These are external-untrusted
observations at a point in time, not a promotion gate: they neither prevent
subsequent remote movement nor invoke, gate, or enforce any condition on an
external promotion consumer.

## Retain independently authenticated CI validation

After independent implementation **and equivalence-policy** review, an operator
may use `mizu ci-acceptance PROJECT --snapshot SNAPSHOT_ID --publication-id ID
--run RUN_ID --attempt N`. This does not run builds/CI, deploy, change waits, or
close work items. It queries only the configured trusted VCS adapter; existing
exact publication and scope evidence must match. The policy is disabled unless
explicitly configured in private project settings. Do not enable it or apply it
to a reported external case merely because a branch is green. See
[the protocol, bounded receipts, retry and failure rules](ci-acceptance.md).

### Bounded scheduler cache evidence (host only)

An operator with the normal private configuration/project access can run:

```sh
mizu --config CONFIG usage PROJECT --cache-evidence
```

This separate, read-only mode leaves plain `mizu usage PROJECT` unchanged.
It reads only that project's existing `runs/*/dispatch-attempts.json` and
`started.json`, never calls a provider, writes telemetry, exposes model tools,
or changes scheduling.
The JSON schema-1 result has a fixed aggregate shape (under 12 KiB): UTC observed
period, observed/eligible attempts, exclusive static exclusion reasons, pair
counts, cache-read-share bins/quantiles, idle-gap seconds quantiles, distributions
**across** internal groups,
admission-choice outcome counts and a token-weighted observed share,
and coverage counters. No group rows, identifiers/hashes, raw labels, prompts,
paths or error strings are emitted. Group identity internally is the actual
session key + generation + exact provider/model, not a synthetic grouping.
Only aggregate observations may be returned through the existing operator Q&A.
The 12 KiB bound includes idle-gap quantiles and admission outcomes: the fixed shape with
conservative 40-character numeric placeholders and 32-character timestamps
remains below it, including the CLI's indented JSON (covered synthetically).

Diagnostic budgets belong to the optional top-level
[`[scheduler_evidence]`](configuration.md#scheduler-evidence-diagnostic), not
`[usage]`: `candidate_entries = 5000` bounds directory enumeration (including
non-directories), `files = 200` selects the newest run directories by directory
mtime/name within those candidates, and `scan_seconds = 2` sets a cooperative
monotonic deadline checked around bounded operations and through analysis.
These are defaults, not hard maxima; increasing them can increase work and
memory. The result's `limits` reports the configured budgets (`seconds` defaults
to `2.0`). Dispatch-record byte/attempt caps come from `[dispatch_evidence]`
(defaults 256 KiB/64), separately from this scan window. A lowered dispatch byte
cap can exclude older files; a lowered attempt cap scans only a prefix and marks
coverage incomplete, not complete history. The same selected run-directory
window and deadline cover both source files. `started.json` reads use
`min([limits].file_bytes, 64 KiB)` and the source's maximum 100 observations;
its candidate arrays are additionally bounded by the retained file bytes and
must match their exact recorded total. These independent limits do not alter
source retention. Enumeration uses no-follow directory handling; source reads use private-root
`safe_read` (refusing links/hardlinks/specials; portable platforms check reparse
points and identity without claiming POSIX path-component pinning). A single
stalled OS operation cannot be preempted; an overrun is reported as timeout.
There are no retries; rerunning obtains a new bounded observation, not a cursor.

`admission_outcomes` is a separate descriptive aggregate; the existing attempt
shares and session-pair calculations are unchanged. `files_attempted` / `files_read`
refer to `started.json`; the top-level coverage file counters still refer to
dispatch files. The admission `excluded` counters identify missing, unavailable,
oversized or malformed started records; missing/malformed/omitted/truncated or
ambiguous observations; incomplete/truncated/ambiguous choice sets; selected
candidates missing or not ready; duplicate selected admissions; incomplete
dispatch evidence, missing/duplicate/mismatched initial joins, unknown/mismatched
identities, unfinished dispatches and unknown denominators. These are exclusive
first-failure counts per run within the examined window, not counts of all defects
in each record. `omitted_observations` separately sums the retained omission counts.

Only a single retained observation with outer `omitted == 0` can supply a choice
set; multiple observations remain conservatively excluded as ambiguous.
The set must have `complete is true`, exact integer `omitted == 0`, a candidate
count equal to `total`, unique 32-lowercase-hex admission IDs, ready/busy rows,
and exactly one ready selected candidate. `complete_choice_sets` counts these
sets; `ready_alternatives` counts their nonselected ready candidates only.
`same_session_alternatives` additionally requires exact known profile, engine,
session key and generation equality with the selected candidate;
`unknown_alternative_identities` counts alternatives for which either identity
is unknown. Unsupported admission identities (currently engines other than
Pi/pi-durable), explicit unknown reasons, missing keys/generations and invalid
identity values never become same-session or affinity-eligible evidence.

`selected_admissions` counts unique selected IDs from those complete sets within
the scanned window; repeated IDs exclude every affected run, not just later rows.
Each selection joins only its own directory's unique `execution_attempt == 1`
row with exact run ID and `phase == initial`. Dropped/over-limit dispatch files
or rows with missing/invalid attempt numbers cannot establish this join. Known
profile, engine, session key and generation must match exactly on both sides.
The selected queue admission ID must also match the dispatch row's source-owned
`admission_id` (32 lowercase hex characters). Runtime captures this marker on
every successful admission, including uncontended admissions, and refreshes it
on re-admission; each physical dispatch snapshots the currently held marker.
Missing or invalid markers remain unknown, and mismatched markers exclude the
join even when the session matches. Thus a lone observation from a later
contended re-admission cannot supply the first uncontended admission's outcome.
IDs remain local evidence and never appear in this report.
No later dispatch supplies a missing outcome. `valid_outcomes` additionally
requires a settled returned/raised attempt with valid usage details and the
existing engine-contract denominator and cache-read-share checks.
`token_weighted_cache_read_share` is the sum of cache-read tokens divided by the
sum of prompt-input tokens for these unique fully matched outcomes, **not** the
mean of per-attempt shares. Both token sums remain internal; the ratio is null
without a valid denominator, while a known zero cache-read share stays zero.

Admission `coverage` is `observed_window_only` only for a nonempty valid observed
window without exclusions or scan/dispatch coverage faults; otherwise it is
`incomplete_unknown` (or `empty_unknown` for an empty fault-free window).
Top-level `coverage.history` remains unknown for all sections. Missing queue
samples do not establish no contention or zero history. These non-atomic local
records describe choices and observed initial-dispatch usage; they cannot
establish provider cache residency, TTL, a causal scheduling benefit, or what
would have happened had an alternative run been selected. They authorize no
cache-affinity ordering or other scheduling change.

Pairs are conservative: within each actual session-generation-sequence
identity, sort **all** numbered attempts by dispatch ordinal, then consider
disjoint neighbors (1,2), (3,4), etc. Cross-file endpoints are allowed only with
consecutive ordinals and a readable, canonical counter, matching sequence identity,
and clean source-owned lock witness consistent with the observed generation;
otherwise the sequence is unsequenced. Gaps exclude that pair, duplicates
block the sequence, and sequences without complete valid ordinals are excluded
as unsequenced. A valid session-generation attempt with a missing or invalid
sequence identity blocks numbered pairing for every reset-distinct stream in
that same session and generation; it cannot disappear into a separate
unknown-identity group. Timestamps never establish cross-run adjacency. Never
filter invalid
usage or unknown models out of the sequence. An invalid/missing interval blocks
its sequence; any unattributable session blocks all pairs. Dropped/truncated files
cannot supply pairs. Reject
endpoints overlapping any interval in their sequence (equal starts and nested
intervals included), time-reversed or ineligible endpoints, or different exact
provider/model/engine. Touching intervals are allowed. Reported changes are
second minus first cache-read share, not a causal effect. `pairs.idle_gap_seconds` aggregates only
that same valid pair set: next start minus previous end in seconds (zero for
touching intervals). Its `count` equals `pairs.valid`; it exposes no pair or
group rows. Share denominators use existing engine
semantics: Codex input total; Pi/Claude input + cache-read + cache-write. Unknown
or incomplete denominators are excluded, not filled with zeros.

Quantiles use nearest ranks; four share bins are [0,.25), [.25,.5), [.5,.75),
[.75,1]. Counts below five are explicitly sparse, including empty bins; empty
quantiles are null. Group summaries expose only distributions of group attempt
counts, pair counts and group medians, never a list of groups. `coverage.history`
is always `unknown`: `observed_window_only` is not complete historical coverage.
Missing/unreadable/unsafe/oversized/malformed files, dropped attempts, invalid
measurements, reached bounds and timeouts produce `incomplete_unknown`; empty
observations produce `empty_unknown`. File unavailability deliberately combines
missing and unreadable sources without echoing their errors. The actual period
covers parseable observed timestamps, not an asserted contiguous sampling
window. Counts describe retained observations only, never zero activity across
unseen history. This evidence authorizes no scheduler policy: FIFO, unknown
affinity, quantum 0 and default-disabled handoff remain unchanged.
