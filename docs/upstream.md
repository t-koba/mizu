# 現行エンジンの調査と実装契約

2026-10-03 に Pi 1.0.0、Codex CLI 0.160.0、Claude Code 2.1.288、
Python Agent SDK 0.2.163 の公開仕様と配布物を確認した。2026-10-06 に公式
stable の Pi 1.0.4 へ追随し、adapters/pi の両 Pi 依存を 1.0.4 に固定した。2026-10-11 に Pi 1.1.0（2026-10-07 公開）へ追随し、adapters/pi の両依存と
adapters/pi-durable の3依存を 1.1.0 に固定した。
2026-10-19 に Pi 1.3.0 へ追随し、adapters/pi の2依存と
adapters/pi-durable の3依存を同じリリースに固定した。2026-10-31 に Pi 1.4.0 へ追随し、
adapters/pi の2依存と adapters/pi-durable の4依存（Chord を含む）を 1.4.0 に固定した。
2026-11-02 に Pi 1.5.0 へ追随し、同じ依存を 1.5.0 に固定した。両 lock は既存 lock を
入力に含めた trusted materialize で再生成した。先行する 1.4.0 の両 lock との差分では、
非 Pi パッケージの解決版は次のみ変更した: pi lock は undici 8.10.2 → 8.12.3、
minimatch 11.0.3 を追加（`@isaacs/nonrecursive-glob-match` 1.0.3 を伴う）、ws は 8.22.0 のまま;
pi-durable lock は ws 8.22.0 → 8.21.0、undici 8.10.2 → 8.12.3、minimatch 11.0.3 を追加（同上）。
2026-11-20 に最新 stable の Pi 1.5.2（2026-11-10 公開）へ追随し、同じ依存を 1.5.2 に固定した。
両 lock は trusted materialize で再生成し、承認済み offline npm cache から `npm ci` で実装物を
install して SDK・durable・replay の各 gate を通過させた。両 lock で非 Pi パッケージの解決版の
変更は `grok-mermaid` 0.2.3 → `lovely-mermaid` 0.3.3 のみ（1.5.1 の Mermaid 描画拡張に伴う）。
1.5.1 と 1.5.2 の差分をレビューし、Mizu が使う公開入口に契約破壊がないことを確認した（詳細は下記 Pi 節）。
2026-11-20 に同日公開された最新 stable の Pi 1.6.0 へ追随し、両 adapter の Pi 依存を同じリリースへ固定した。
両 lock は trusted materialize で再生成し、承認済み offline npm cache から `npm ci` で実装物を
install して SDK・durable・replay の各 gate を通過させた。非 Pi パッケージの解決版の変更は
pi lock で `@google/genai` 2.21.0 → 2.32.0、`@types/node` 26.6.3 → 26.6.6、`openai` 7.19.0 → 7.59.0、
`undici` 8.12.3 → 8.12.4、`ws` 8.22.0 → 8.23.0、pi-durable lock で `@google/genai` 2.21.0 → 2.32.0、
`@types/node` 26.6.4 → 26.6.6、`openai` 7.19.0 → 7.59.0、`undici` 8.12.3 → 8.12.4 である
（`undici` 8.12.4 は 6 件の GHSA 勧告を修正）。1.5.2 と 1.6.0 の差分をレビューし、Mizu が使う
公開入口に契約破壊がないことを確認した（詳細は下記 Pi 節）。
2026-11-27 に最新 stable の Pi 1.7.0 へ追随し、両 adapter の Pi 依存を同じリリースへ固定した
（adapters/pi の2依存、adapters/pi-durable の4依存（Chord を含む））。両 lock は既存 lock を
入力に含めた trusted materialize で再生成し、承認済み offline npm cache から `npm ci` で実装物を
install して SDK・durable・replay の各 gate を通過させた。1.6.0 の両 lock との差分では、非 Pi
パッケージの解決版の変更は両 lock で `@google/genai` 2.32.0 → 3.6.1、`@types/node` 26.6.6 →
26.6.11 であり、さらに pi-ai 1.7.0 が固定する `@aws-sdk/credential-provider-node` 3.972.82 が
pi-ai 配下に nested で追加された（既存の 3.972.84 はそのまま）。1.6.0 と 1.7.0 の差分を
レビューし、Mizu が使う公開入口に契約破壊がないことを確認した（詳細は下記 Pi 節）。1.7.0 coding-agent の破壊的変更は install telemetry
（`enableInstallTelemetry` / `PI_TELEMETRY`）の削除だけで、Mizu はこれを使わない。1.6.1 で
`showCacheMissNotices` が per-notice の設定へ置換されたが、Mizu はこれも使わない。
pi-durable 1.7.0 に変更はなく、1.6.1 の tag 付き park / wrap / hook 結果 / signal / `CommitResult` の形も
adapter が使わない（変更のない `submit(draft, context)` 形式のみを使用）。新たな terminal session の
resume、画像生成、provider の既定モデル変更、prompt caching は、Mizu がモデルを明示固定し
これらの機能を使わないため影響しない。
実行物のバージョンは証跡であり、
Mizu が旧実行物を判定・変換・拒否するための条件ではない。内部の設定・bridge・保存記録には
世代番号を持たせない。

## Pi

[1.7.0 の変更履歴](https://github.com/earendil-works/pi/blob/v1.7.0/packages/coding-agent/CHANGELOG.md)、
[公開 SDK](https://github.com/earendil-works/pi/blob/v1.7.0/packages/coding-agent/docs/sdk.md)、
[拡張 API](https://github.com/earendil-works/pi/blob/v1.7.0/packages/coding-agent/docs/extensions.md)、
[RPC](https://github.com/earendil-works/pi/blob/v1.7.0/packages/coding-agent/docs/rpc.md)
を参照した。v1.0.1 から v1.0.4 の差分を評価し、Mizu が使う公開入口
（`ModelRuntime`、`createAgentSession`、`runRpcMode`、設定・拡張・型）に
契約破壊がないことを確認してから固定した。v1.0.4 から v1.1.0 の差分も同様に評価した：
`agent_settled` が `aborted` を送出するようになり、`src/mizu/pi.py` の既存の防御的検査が
有効になる。`server_busy` の再試行、長期プロンプトの費用計上修正、出力上限の入力見積り
（4→3.5 文字/token）は Mizu が記録する数値に影響する。対話的・端末機能の追加は対象外とした。
v1.3.0 ではモデル切替時の reasoning replay と一時的な service-unavailable retry が変わる。
pi-durable / Chord の公開契約も含め、実配布物の SDK 検査と
`tests/pi-reasoning.test.mjs` の実 serializer・模擬 provider による replay gate で確認する。
Pi 1.4.0 の `pi-durable` は `TaskRuntime.sleep()` を削除し、新しい sleeping task 状態と API を導入するが、
Mizu の launcher は `TaskRuntime` / task graph API を使わず、既存の root submission / resume 契約のみを使用する。
1.4.0 の実パッケージを使った replay と durable 契約テストは通過した。
Pi 1.5.0 はツール引数の検証を `@earendil-works/pi-schema` へ移し、TypeBox 固有機能
（`Type.Refine()`、`Type.BigInt()`、`Type.Undefined()`、codecs、`Format.Set()`）を
ツール引数に適用しない。両 adapter は `Type` を組み立てず、bridge が渡す JSON Schema を
そのまま Pi に渡す。pi-schema の coerce により数値文字列の変換や単一値の配列化が起きるが、
Python の `protocol.validate` は従来どおり厳密に再検証する。明示的な
`additionalProperties:true` のみ意図的に開いたオブジェクトとして保持し、それ以外の
`additionalProperties:false` と `required` は維持し、未知の型は adapter で fail-closed に拒否する。

Pi Durable 1.4.0 の [変更履歴](https://github.com/earendil-works/pi/blob/v1.4.0/packages/durable/CHANGELOG.md)では、
SQLite open 時に schema v2 へ自動移行し、移行後の DB は 1.3.0 以前から開けないとされる。
Pi Durable 1.5.0 はこの SQLite schema v2 を変更しないが、`pi.live` を v3、`pi.tool` を v3 へ進める。
1.4.0 以前の Harness は新しい task を `task_too_old` として扱うため、1.5.0 が書き込んだ store は
前方のみで、1.4.0 以前への downgrade は保証しない。Mizu は file-backed SQLite のみを利用し、
移行は製品コードでは行わず、運用環境で最初に開く時に発生する。`store_compat` は既存会話を
継続する identity として 1 のまま変更しないが、これは downgrade 互換性を意味しない。
事前バックアップと復元手順は
[release procedure](releasing.md#pi-durable-database-migration-and-rollback) に従う。

1.5.0 は部分応答と実行中ツール出力の保存を `settings.progress.persistWithinMs`（既定 1,000 ms）
まで遅延する。Mizu はこの既定を明示的に維持する。4,000 文字の単一ストリームを実 SQLite で
測ると、既定は 5 commit / 約 408 KB WAL、`0` は 16 commit / 約 606 KB WAL だった。
クラッシュ時は最大約 1 秒のストリーム内容を失うが、launcher は one-shot で、provider usage は
stream 完了時に bridge へ報告されるため、既存のクラッシュ境界を超える会計上の欠落は追加しない。
`0` は保存回数を増やすだけなので採用しない。
1.5.1 は shell からの `pi auth login/logout`、idle prompt cache warming、Anthropic message threads、
Markdown transformer の対象選択などを追加し、2 つの破壊的変更を含む: custom `GrepOperations.readFile`
は context 行に対して呼ばれなくなり、ツールが全無効の session で OpenAI 互換モデルが空の `tools`
配列を送らなくなる。Mizu の launcher はこれらに依存しない。1.5.2 は消えた folder の session を
現在の folder へ fork できるようにし、Anthropic OAuth の Claude Code バージョン表記を修正するのみで、
Mizu の契約に影響しない。
pi-durable は 1.5.1 で `Tx.submission(id)`、会話単位の compaction 設定、JSONL の read-only open などを
追加し、SQLite commit を効率化した。1.5.2 に durable 側の変更はない。いずれも SQLite schema v2 と
`pi.live` / `pi.tool` v3 を変更しないため、移行手順の更新は不要である。
1.6.0 の coding-agent は extension の `render()` が `readonly string[]` を返すようになり、
Component の出力を書き換える extension はコピーしてから変更する必要がある; Mizu の launcher は
extension component を描画しない。find tool の path pattern が探索ディレクトリ基準になり、
`src/*.ts` は `pkg/src/a.ts` に一致しなくなった; Mizu は find tool を使わない。
1.6.0 は provider の既定モデルを GPT-6.2 Sol へ変更するが、Mizu は `models.json` / bundled catalog で
利用モデルを明示固定し、provider 既定には依存しない。
pi-durable 1.6.0 は `pi.tool` を v4、`pi.generation` を v3 へ進める。1.6.0 が書き込んだ store は
前方のみで、古い Harness は新しい task を `task_too_old` としてブロックし、`until` のない sleep を
期限切れとして扱う。SQLite schema v2 自体は変わらないが、1.6.0 で開いた DB は 1.5.x 以前へ
downgrade できないため、1.5.0 の forward-only と同様に downgrade には事前バックアップの復元が必要
（`store_compat` は 1 のまま）。code mode の namespace は名前プレフィクスではなく extension から得る
ようになり、`Extension.namespace`（`ToolNamespace`: `{ name, description, instructions? }`）がその
extension の tool をまとめる。`CodemodeNamespace` とその `prefix`、`namespaceOf`、
`CodemodeToolOptions.namespaces` は fallback なしで削除された。Mizu の launcher は `defineTool` で
bridge tool を直接登録し namespace / exposure を指定しないため影響を受けず、operator の設定も
codemode namespace / prefix を指定しない。`pi.live` は文書名として残る。
1.6.1 の coding-agent は `showCacheMissNotices` を per-notice の設定へ置換し、
`compat.supportsStrictMode`、decision models、codemode の classify での `responseId`、
`blockedKind` を追加した。`after_provider_response` は HTTP error 時にも発火するようになり、
長い RPC 行の再走査が二次時間になる問題も修正した。Mizu は `showCacheMissNotices` を使わない。
pi-durable 1.6.1 は park / wrap / hook 結果 / signal / `CommitResult` に tag を付け、
`submit(tx, draft)` の transaction 形式を `admit` へ改名した; Mizu の adapter は変更のない
`submit(draft, context)` 形式のみを使う。pi-durable 1.7.0 に変更はない。
1.7.0 coding-agent の破壊的変更は install telemetry（`enableInstallTelemetry`、`PI_TELEMETRY`）
の削除で、Mizu は使わない。新たな terminal program の resume、codemode の画像生成、provider の
既定モデル変更は、`models.json` / bundled catalog でモデルを明示固定しこれらの機能を使わない
Mizu には影響しない。長い RPC 行の再走査修正は Mizu の RPC mode に関係するが、コード変更は不要である。
[docs/operations.md](operations.md) が参照する cache-stat の実装は 1.7.0 でも変わらない。
1.7.0 の full-output temp-file 保存失敗の修正は bash tool（`!` コマンド）、外部 editor、`/share` に限る。Mizu の launcher は `noTools: 'builtin'` で `read` / `bash` / `edit` / `write` を無効化し、外部 editor や `/share` も使わないため、この経路は到達不能で対象外である。
agent レベルの自動 retry は profile の `settings.retry` で有効化される。`tests/pi-reasoning.test.mjs` が offline の faux provider で一時的な provider エラー後の `auto_retry_start` / `auto_retry_end` と正常な settlement を検証する。

pi-durable の launcher は Pi 自身の `ModelRuntime` で固定モデルを解決する。
解決元は pi と同じ二つ: 同梱カタログと engine directory の `models.json`。
そのため operator が `models.json` に定義したモデルは ephemeral な各 role と
persistent worker で同じように解決・拒否される（未知のモデルや認証の無い
provider は fail-closed）。ログイン保存 (`auth.json`) も Pi 自身の
file-backed auth store が共有し、環境 API キーと併せて `api_key` と `oauth`
を検証する。refresh token の回転は Pi の `modify` 内で永続化され、プロセス間
lock で write-back する（read-only seed が置換を破棄して共有ログインを
`invalid_grant` で壊す事象は 2026-10-11 に確認済み）。欠落ファイルは
env-only として扱い、読み取りでは作成しない。不正な store は fail-closed で
拒否する。認証が無い provider は durable 側が submission の前に拒否する
（pi 側は同じ session の provider 呼び出しで失敗する）。

管理下の launcher が `ModelRuntime`、`createAgentSession`、`runRpcMode` を使用する。
`stream` / `streamSimple` / deferred fetch、分類、画像生成の公開要求入口に
予約を置く。`complete` と `completeSimple` は stream へ委譲するので二重予約しない。
仮想モデルのルーティング自体は要求として数えず、補助推論と物理モデルの
呼出しが同じ runtime を通る。計測単位は論理モデル要求であり、provider 内部の
HTTP retry を HTTP 要求ごとに計測したとは扱わない。

codemode、tool search、MCP は専用設定で選択し、実際のツール実行には
`engine_tools` の明示許可を必要とする。表示・非表示・active 状態は権限ではない。
`finish` は model-only。構造化結果を返し、adapterの正常settlementにはsealと`agent_settled`の両方を確認する。
通常のwork unitではhostのfinish sealは不可逆で、後続のadapter障害はsettlement失敗として記録し、
最終検証・公開検査を続ける（[完了契約](completion-contracts.md)）。
運用者拡張は信頼された同一プロセスのコードであり、OCI で隔離されたものではない。

## Codex

[app-server](https://learn.chatgpt.com/docs/app-server)、
[設定仕様](https://learn.chatgpt.com/docs/config-file/config-reference)、
[変更履歴](https://learn.chatgpt.com/docs/changelog) と 0.160.0 の
`generate-json-schema` 出力を確認した。必須 bridge は通常の MCP を使い、
実験的 dynamic tools に依存しない。

initialize → initialized → thread/start または thread/resume →
thread を指定した mcpServerStatus/list → turn/start の順に処理する。
MCP 未接続では入力しない。`turn/completed` の状態と seal を照合する。
開始応答より通知が先に到着する順序にも対応する。
要求された入力に無人で答えられなければ明確な失敗として停止する。

累積 token usage は開始時点との差分で扱い、重複・遅延通知を加算しない。
計測単位は turn。内側の全 LLM 要求を要求前予約したという証跡は作らない。
custom provider、reasoning、web search、skills、実験機能は native config へ渡す。
model/provider の固定 allowlist はない。native host shell は無効、Mizu command と
stdio MCP は既存 OCI floor を使い、終了時にrun固有コンテナを回収する。
webSearch / collabAgentToolCall の公開通知もgrantsとsealに照合するが、
通知は要求前フックではなく、既に発生した副作用を巻き戻す保証はない。

実配布物で `approval_policy=untrusted` が現行設定エラーになることを確認し、
標準の要求処理には on-request を使う。Mizu が明示許可した bridge ツールは
native の `approve` に設定する。native `auto` は明示承認と同義ではない。

## Claude

[Python SDK](https://code.claude.com/docs/en/agent-sdk/python)、
[CLI](https://code.claude.com/docs/en/cli-reference)、
[headless](https://code.claude.com/docs/en/headless)、
[変更履歴](https://code.claude.com/docs/en/changelog) と実際の SDK 型を確認した。
コアの依存は標準ライブラリのまま。SDK は専用 interpreter と全依存 hash lock を使う。

公開 `ClaudeSDKClient`、権限 callback、PreToolUse hook、MCP status、interrupt を使う。
PreToolUse は自動承認済みの要求も検査する。`allowed_tools` は実行権限の代用に
しない。`--bare` は subscription 認証に影響するので使わない。
MCP の pending を待ち、connected を確認してから query を送る。
子の tools は親の明示許可集合の部分集合でなければ設定エラー。

固定 Python SDK 0.2.163 の `ClaudeAgentOptions.verbatim_prompts` を必須契約に含め、
launcher で常に `True` を指定する。合成 prompt は `@path` や先頭 slash も含めて
書き換えず literal data として送る。これは runtime 所有であり、汎用 options からの
指定は拒否する。レビュー済み plugin/skill と明示 grant の tool は変更しない。
オフライン fake SDK テストは option と文字列の配線の証拠であり、実 CLI での
展開防止や有料推論を検証したという意味ではない。

`terminal_reason=completed`、success subtype、error なし、seal の全てを要求する。
API 失敗が success subtype を持つ場合も成功にしない。
`model_usage` のモデル別累積値から再開前の値を引く。message や subagent の
内訳をさらに足さない。native 費用推定は別項目であり、分類や token counting
など観測外の補助要求を含む完全な請求額ではない。

## 検証の区分

オフラインの模擬 peer、実配布物の公開 API 検査、実 SDK と模擬 provider の推論、
有料 provider への実推論、実 OCI 隔離は独立した証拠として記録する。
取得・インストール・認証・デプロイは運用者操作であり、work unit では行わない。
MCP が要求する protocolVersion と依存 lock / 実行物 version は外部契約なので残す。
