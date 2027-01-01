# test_support の葉パッケージ分割（設計準備）

状態: 未実装。`session` / `driver` を編集している作業と競合するため、統合後に実装する。

## 問題

`src/test_support` は `driver`、`protocol`、`session` に依存する。`session` や `driver` の
テストが `test_support` を test import すると `session -> test_support -> session`（または
`driver -> test_support -> driver`）の循環になり、MoonBit のパッケージ依存として成立しない。
そのため `session` / `driver` のテストは `FakeClock` などの依存なしフェイクを再利用できず、
同じ時計を各パッケージで重複実装することになる。

## 提案

依存なしの葉パッケージ `src/test_fakes` を追加し、`FakeClock` を移す。

- `src/test_fakes/moon.pkg` は import を持たない（`FakeClock` は `UInt64` の状態だけで完結する）。
- 移す API: `FakeClock` と `FakeClock::new` / `now` / `set` / `advance` / `clock`。
- 既存テスト `src/test_support/helpers_test.mbt` の `FakeClock` テストは
  `src/test_fakes/clock_test.mbt` へ移す。
- `test_support` は `test_fakes` を import し、`pub using @test_fakes {type FakeClock}` で
  既存の `@test_support.FakeClock` API を再公開する。MoonBit 0.1.20261217 でこの構文が
  コンパイル・テストできることを確認済み。
- `test_setup`、`client_session`、`server_session`、`session_driver`、`ScriptedTransport` は
  `protocol` / `session` / `driver` に依存するため `test_support` に残す。

依存方向は `test_support -> test_fakes`、`session` / `driver` のテスト -> `test_fakes` となり、
循環しない。`session` / `driver` のテストは `OJII3/moq-mbt/test_fakes` を直接 import する。
`relay_core` や `replay` など上位パッケージのテストは従来どおり `@test_support.FakeClock` を
使えるため、既存の consumer 側の変更は不要である。

## 実装時の変更ファイル

- 追加: `src/test_fakes/moon.pkg`、`src/test_fakes/clock.mbt`、`src/test_fakes/clock_test.mbt`。
- 変更: `src/test_support/moon.pkg`（`OJII3/moq-mbt/test_fakes` の import 追加）、
  `src/test_support/helpers.mbt`（`FakeClock` を削除し `pub using @test_fakes {type FakeClock}` を追加）。
- 生成物: `moon info` で `src/test_support/pkg.generated.mbti` と
  `src/test_fakes/pkg.generated.mbti` を更新し、`scripts/check-interfaces.sh` で確認する。
- ドキュメント: `docs/architecture.md` のパッケージ表と命名規則に `test_fakes` を追加し、
  `src/test_support/README.md` に葉パッケージの案内を追加する。
- `scripts/list-test-packages.sh` と `scripts/check-interfaces.sh` は `src` 配下の `moon.pkg` から
  自動導出するため、追加の登録は不要（実装時に確認する）。

## 検証

- `nix develop -c moon check --target native --deny-warn`
- `nix develop -c moon test --target native --deny-warn`
- `nix develop -c moon check --target js --deny-warn`（`test_fakes` は全ターゲット対応）
- `nix develop -c moon info` と `nix develop -c bash scripts/check-interfaces.sh`
- `session` / `driver` のテストから `@test_fakes.FakeClock` を import する smoke test を追加し、
  循環が解消していることを確認する。
