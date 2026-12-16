# BurnCloud Supply

## PostgreSQL 渠道准入

新增的 `channel_registry::capacity::Control` 由可信管理端显式启用。原有 `ChannelRegistry`、`PostgresCatalog`、迁移记录及接口不变。网关须显式配置容量控制。旧版本和未启用该选项的部署仍会绕过渠道限制。

1. 使用同一个 PostgreSQL 连接池和 schema 执行 `ChannelRegistry::migrate`、`Control::migrate`。两者分别记入原迁移表和 `_supply_capacity_sqlx_migrations`。独立迁移 0002 为每次派发增加可空的唯一 UUID 和冻结令牌摘要，保留所有已有预留及其状态。
2. 通过原登记接口注册渠道。向 `supplier`、`platform`、`configure` 依次提交供应商和责任人、平台归属、渠道限制。相同版本仅接受相同数据。新增主体或平台可指定正数初始版本。后续版本须逐次加一，允许修改责任人、名称和启停状态。渠道限制仍按更高版本更新。平台的供应商和渠道的平台绑定固定。更换登记账号后须重新确认配置，旧账号的未派发预留不可转移。
3. 用 `status` 查询配置、状态、并发数、预留和已消耗额度。并发上限取物理容量与承诺容量较小值。容量、配额或健康期限缺失时拒绝新派发。任一上级停用时也拒绝。已发出的请求可继续结算。
4. 按渠道、认证客户和请求标识调用 `reserve`，传入最大额度和绝对到期毫秒。只在 `start` 首次成功后发起上游请求。重复预留返回已持久化状态。重复派发会失败。未派发时可 `release`，到期的预留在下次渠道事务中回收。
5. 已派发记录保持占用，收到可信凭证后才调用 `settle` 核销实际用量。确认未消耗时可核销 0。超过预留、结果不明或提交响应丢失时先查询 `state`，保留未决占用，禁止自动重发。未知结果需人工核实。

需要根据上游回执核销时，预留 1 个请求单位，用 `start_bound` 替代 `start`。传入该次派发的规范小写 UUID 和原始冻结令牌。令牌只保存 SHA-256 摘要。换渠须使用新的派发 UUID。已绑定记录拒绝 `settle`。未绑定的旧记录不能补猜派发标识。

已核实派发的请求用 `settle_bound` 核销 1，只有确定未发送时才核销 0。金额为零本身不能证明未派发。核销必须匹配渠道、客户、请求号、派发 UUID 和冻结令牌。已核销记录仅接受相同结果，同值重试不重复写入。收据真实性、上游身份、价格和租约由调用方验证。

与钱包一起提交时，在同一业务库和同一受租约保护的事务上调用 `Control::settle_bound_in`。先核查本次冻结、派发和回执，再锁定对应预留。调用失败要回滚事务。函数返回成功后仍要确认外层事务已提交。核销只锁定该预留行，消耗量不超过原预留，其他事务读取旧状态时只会暂时多保留一个并发位。

渠道准入通过登记行排他锁串行处理，并共享锁定上级配置。使用数据库时钟和 READ COMMITTED 事务。新预留与派发写入后、提交前再次检查数据库时钟，若行锁等待跨过预留期限或健康期限则整笔回滚。调用方仍须限制取得许可后的网络派发延迟。配额为渠道累计用量上限，版本变更不会自动清零。单位由可信调用方统一约定。本地实现逐渠道汇总历史，未做高吞吐基准、历史归档、配额周期重置、跨渠道全局去重、身份认证和真实供应商调用。密钥仍只保留引用。

### 运营维护与追溯

启用容量控制后，使用与网关同源构建的 `relay-migrate`。新增独立的 `_supply_registry_sqlx_migrations` 迁移表。首次迁移会短暂锁定供应商与平台写入，将既有记录标为 `baseline`。此标记只证明迁移时状态，无法补录之前的变化。

通过 `relay-capacity` 维护 `supplier` 和 `platform`。平台归属固定，供应商停用时禁止新增平台或重新启用平台。允许继续停用下级、清算已派发的请求。两类主体均保留历史，不开放物理删除。相同内容重放不新增审计记录。竞争更新只接受优先提交的版本，同版不同内容必须先重读。数据库触发器在同一事务记录操作者、前后内容和数据库时间。审计写入失败时整笔回滚。

```sql
SELECT subject, id, revision, event, recorded_at, recorded_by, previous_record, current_record
FROM supply_registry_history
WHERE subject = 'supplier' AND id = 'vendor'
ORDER BY revision;
```

操作者按 PostgreSQL 登录角色区分。应为运营人员分配独立账号，仅对授权账号开放主体表写权限，不授予历史表写入或架构所有权。共享数据库账号不能区分个人，表所有者及超级用户仍能修改架构。网关派发账号只应具备所需权限。

### 隔离 PostgreSQL 回归

在包内 `src/supply` 工作目录执行 `bash ../../bin/postgres cargo test --locked --offline --workspace --all-targets --all-features`。使用离线 Cargo 缓存和 PostgreSQL 17 工具。

| 矩阵项 | 覆盖范围 | 测试用例 |
|---|---|---|
| 5.5-01、02 | 责任人、固定归属、外键及版本、旧迁移兼容 | old_registry_and_new_migrations_coexist_and_preserve_ownership |
| 5.5-11、12 | 供应商、平台和渠道停用，健康期限、登记账号变更 | every_disabled_parent_stops_dispatch_but_not_verified_settlement、health_limits_and_account_replacement_fail_closed |
| 5.5-15、16 | 20 路争用一到三个可分配位置、额度与整数边界 | concurrent_claims_cannot_oversell_slots_or_quota、quota_shrinks_and_integer_boundaries_do_not_reopen_consumed_units |
| 5.5-16 | 16 路同键重试、派发与取消互斥、到期回收及注入约束错误后的事务回滚 | concurrent_replay_reserves_once_and_dispatches_once、concurrent_cancel_and_dispatch_have_exactly_one_winner、deadline_expires_only_pending_requests_and_failed_write_rolls_back |
| 5.5-12、16 | 锁等待跨过预留或健康期限后拒绝派发 | dispatch_rechecks_expiry_after_waiting_on_a_reservation_lock、dispatch_rechecks_health_after_waiting_on_a_reservation_lock |
| 5.5-15、16 | 收据绑定、冲突重放、外层提交时拒绝旧写入的回滚 | binding_is_single_use_and_never_accepts_an_unbound_decision、racing_receipts_agree_on_one_irreversible_outcome、deferred_lease_failure_rolls_back_bound_capacity_and_receipt_together |

## 原仓库模板说明

BurnCloud 各 Rust crate 仓库的模板。仓库根的清单、锁文件和工具链可以直接复制到新仓库。`.github/workflows/ci.yml` 调用 [burncloud/ci](https://github.com/burncloud/ci) 的共享工作流，用来在另一个仓库里跑出真实的检查名。

调用方 `uses` 用 `@latest`。每次 [burncloud/ci](https://github.com/burncloud/ci) 合并到 main 之后，先打 `vX.Y.Z`，再把 `latest` 移到同一个提交。要钉死某一次发布，可以用 40 位完整 SHA，或不可移动的 `vX.Y.Z`。`v1`、`main` 这类其他浮动名仍然禁止。

## 用这个模板新建 crate 仓库

1. 用 GitHub 的模板仓库功能创建新仓库，或把本仓库里提交的文件复制到新仓库根目录。
2. 这些文件放进**默认分支的第一笔提交**。不要靠之后的 pull request 补 `.github/`、`rust-toolchain.toml` 或 `Cargo.toml` 的 `[lints]`，防作弊检查会拒绝。
3. 把包名、说明和库代码换成新 crate 的内容。保持 `edition`、`rust-version`、`[lints.rust] unsafe_code = "forbid"`，并重新生成后提交 `Cargo.lock`。
4. 不引入第三方依赖时，不必提交 `supply-chain/`。一旦依赖来自 crates.io，或其他不是 `git+https://github.com/burncloud/` 的来源，就要 `cargo vet init` 并提交 `supply-chain/`，否则 `cargo vet` 会失败。
5. 工具链继续用仓库根的 `rust-toolchain.toml`，不要改成浮动的 `stable`。

本模板不提交 `deny.toml`。共享工作流会从调用方仓库向上查找；找不到时使用 `burncloud/ci` 里的默认 `deny.toml`。只有策略和默认值不同时才在调用方提交自己的文件，而那个文件一旦提交就受保护。

## 从本模板新建仓库后必须做的设置

下面的设置由新建仓库的人来做。本模板只把要求写在这里，不改组织设置，也不改任何仓库的规则集。

调用方工作流 `.github/workflows/ci.yml` 的名字是 `CI`，不要改成 `Rust`。`uses` 用 `@latest`。检查名里的 `rust /` 来自 job id `rust`。

### 仓库必须公开

仓库必须是 public。GitHub 免费套餐下，私有仓库用不了规则集和分支保护。

### 单仓库规则集或分支保护

规则集 JSON 以 [burncloud/ci 的 `docs/rulesets/crate-main.json`](https://github.com/burncloud/ci/blob/main/docs/rulesets/crate-main.json) 为准。本仓库不复制这份 JSON。

在 `main` 上按那份 JSON 配置本仓库自己的规则集：

- 禁止直接推送，禁止强推，合并必须走 pull request。
- 至少 1 人批准，并且要求 Code Owner 审批。
- 推了新提交之后，已有批准作废，需要重新审批。
- 必需状态检查使用下面实测的 `rust / ...` 名字。每一项的 `integration_id` 都是 `15368`（GitHub Actions）。`rust / resolve` 的结论是 skipped，不要把它设为必需检查。
- `bypass_actors` 使用 `{"actor_type":"RepositoryRole","actor_id":5,"bypass_mode":"pull_request"}`。这是仓库管理员，而且只能在 pull request 里绕过，用来合并改了受保护路径的 PR。
- 免费套餐没有 `evaluate`。规则集先以 Disabled 建立，把 API 读回的内容和 `crate-main.json` 核对一致，再改成 Active。

仓库设置里还要做两件事：外部贡献者的 pull request 在跑 Actions 之前必须先批准；关闭「允许 GitHub Actions 创建和批准 PR」。

这次在私有调用方上实测到的 19 个检查名：

| 检查名 | 设为必需 |
| --- | --- |
| `rust / lint / fmt` | 是 |
| `rust / lint / clippy` | 是 |
| `rust / lint / unsafe` | 是 |
| `rust / test / cargo-test` | 是 |
| `rust / test / doc-test` | 是 |
| `rust / test / cargo-doc` | 是 |
| `rust / test / msrv` | 是 |
| `rust / test / extra-targets` | 是 |
| `rust / test / wit` | 是 |
| `rust / test / proptest` | 是 |
| `rust / test / fuzz` | 是 |
| `rust / test / mutants` | 是 |
| `rust / supply-chain / deny` | 是 |
| `rust / supply-chain / audit` | 是 |
| `rust / supply-chain / vet` | 是 |
| `rust / api / semver` | 是 |
| `rust / api / capabilities` | 是 |
| `rust / protect / protected-paths` | 是 |
| `rust / resolve` | 否。结论是 skipped |

### 审批账号

`.github/CODEOWNERS` 用前导斜杠写出仓库根上的受保护路径。`**/Cargo.toml` 和 `**/build.rs` 覆盖 workspace 成员的清单和构建脚本。`Cargo.lock` 不在里面。

每一行是 `@rustburn` 和 `@ivories`。rustburn 写代码，是仓库所有者，紧急时走管理员在 pull request 里的 bypass。ivories（GitHub id 12606587）负责审批，是 Code Owner。配好后执行：

```bash
gh api repos/{owner}/{repo}/codeowners/errors
```

返回的 `errors` 必须为空。然后再启用上一节的 Code Owner 审批。

### 局限

pull request 的作者可以修改 `.github/workflows/ci.yml`，例如换掉 `uses`，或把 job 改成空的。调用方这份 YAML 挡不住这种修改。`.github/` 已经交给 CODEOWNERS，安全性靠审批账号批准这些改动来兜底。

## 受保护、不能在 pull request 里改的路径

名单来自 `burncloud/ci` 的 `scripts/check-protected-paths.sh`。调用方不传 `protected-paths` 时用这份默认列表。名单匹配的是新增、修改和删除。

| 路径 | 含义 |
| --- | --- |
| `.github/` | 工作流和 Actions 配置，包含本仓库的 `ci.yml` |
| `.cargo/` | cargo 配置 |
| `vendor/` | 厂商化依赖 |
| `contracts/` | 契约文件 |
| `supply-chain/` | `cargo vet` 的审计策略 |
| `clippy.toml` | Clippy 配置 |
| `rustfmt.toml` | rustfmt 配置 |
| `deny.toml` | cargo-deny 配置 |
| `rust-toolchain` | 旧式工具链文件 |
| `rust-toolchain.toml` | 钉死的工具链 |
| `unsafe-crates.txt` | 允许使用 unsafe 的包名 |
| 删除仓库根 `Cargo.toml` | 不允许拿掉清单 |
| `Cargo.toml` 的 `lints`、`workspace.lints`、`patch`、`replace` | 用 TOML 解析后比较，内容变化即失败 |

豁免只在调用方和工作流定义仓库都是 `burncloud/ci` 时生效。本仓库改这些路径会失败。

包名、`rust-version`、`publish` 和库代码不在上面的表里，可以在 pull request 中修改。`[lints]` 不行。

## 本地复现

需要 bash、jq、python3，以及 `rust-toolchain.toml` 里的 `1.100.0`（含 `clippy` 和 `rustfmt`）。在仓库根执行：

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings -W clippy::pedantic -D clippy::allow_attributes_without_reason
cargo test --locked --workspace --all-targets --all-features
cargo test --locked --workspace --doc
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --no-deps --all-features
```

供应链三项需要与 `burncloud/ci` 相同的工具版本：cargo-deny 0.22.0、cargo-audit 0.23.0、cargo-vet 0.10.3。本仓库没有 `deny.toml`，deny 要显式指向 `latest` 上的默认文件：

```bash
git clone https://github.com/burncloud/ci.git .burncloud-ci
git -C .burncloud-ci checkout latest
cargo deny --config .burncloud-ci/deny.toml --manifest-path Cargo.toml check
cargo audit
bash .burncloud-ci/scripts/run-cargo-vet.sh .
bash .burncloud-ci/scripts/check-unsafe.sh .
```

`cargo audit` 在没有 `Cargo.lock` 时会失败，所以锁文件必须提交。没有第三方依赖时，`run-cargo-vet.sh` 用临时空策略运行 `cargo vet`，不需要把 `supply-chain/` 提交进仓库。
