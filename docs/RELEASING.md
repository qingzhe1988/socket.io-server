# 发布流程（Releasing）

本文档说明如何发布新的 NuGet 版本。`1.0.0` 是首个正式版本，`1.2.1` 是当前补丁版本；发布均通过 GitHub Actions Trusted Publishing 完成。

## 1. 版本与仓库约定

- 版本号统一由 `src/Directory.Build.props` 的 `VersionPrefix` 控制（当前 `1.2.1`）；三个包保持同一版本。
- 常规发布应同时更新：
  - `src/Directory.Build.props` 的 `VersionPrefix`
  - `README.md` / `README.en.md` / `README.nuget.md` 中出现的当前版本号
  - `tests/SocketIoServer.Tests/Docs/DocsTests.cs` 中硬编码的版本断言（如 `1.2.1`）
  - `CHANGELOG.md` 增加新版本章节
- GitHub Actions `Publish NuGet packages` 的 `version` 输入仅覆盖本次打包版本（`dotnet pack -p:Version=...`），**不会改动仓库文件**；只有紧急补发时才建议使用，正常发布请先提交版本号变更。
- 已发布到 NuGet.org 的版本不可覆盖/复用；需要修正时发布新补丁版本并在 NuGet.org 上弃用旧版本。
- 当前包 ID：
  - `Qingzhe1988.SocketIoServer`
  - `Qingzhe1988.SocketIoServer.AspNetCore`
  - `Qingzhe1988.SocketIoServer.Redis`

## 2. GitHub / NuGet Trusted Publishing 配置

只需在首次发布时配置，之后无需长期 API Key。

### NuGet.org 策略

登录 nuget.org → 头像 → **Trusted Publishing** → Add policy：

| 字段 | 值 |
| --- | --- |
| Repository Owner | `qingzhe1988` |
| Repository | `socket.io-server` |
| Workflow File | `publish-nuget.yml`（只填文件名） |
| Environment | 留空（workflow 未使用 GitHub Environment） |
| Scopes | 首次新包需允许 **Push new packages and package owners**；已有包的新版本可收紧为只推送新版本 |
| Glob pattern | `Qingzhe1988.*`（或分别列出三个包 ID） |

### GitHub 仓库 secret

GitHub 仓库 → **Settings → Secrets and variables → Actions** → New repository secret：

- `NUGET_USER` = nuget.org 的 **profile name**（不是邮箱）

不要创建或提交长期 `NUGET_API_KEY`；`NuGet/login@v1` 使用 GitHub OIDC 换取 1 小时有效的临时 key。

## 3. 发布前本地检查

```bash
dotnet restore SocketIoServer.slnx
dotnet build SocketIoServer.slnx
dotnet test tests/SocketIoServer.Tests
bash scripts/verify-project-boundaries.sh
dotnet pack SocketIoServer.slnx --configuration Release --output artifacts
```

预期：

- 构建 0 warnings / 0 errors
- xunit 全量测试通过（当前基线 634 项）
- `artifacts/` 下生成三个 `.nupkg` 与三个 `.snupkg`：
  - `Qingzhe1988.SocketIoServer.<version>.nupkg/.snupkg`
  - `Qingzhe1988.SocketIoServer.AspNetCore.<version>.nupkg/.snupkg`
  - `Qingzhe1988.SocketIoServer.Redis.<version>.nupkg/.snupkg`

涉及协议/互操作改动时，另外运行：

```bash
npm ci --prefix tests/interop
node tests/interop/verify-prereqs.mjs
node tests/interop/protocol-suites/run-all.mjs
node tests/interop/clients/run-all.mjs
node tests/interop/features/run-features.mjs
node tests/interop/tunnel-stream.mjs
node tests/interop/browser/run-browser.mjs
bash tests/interop/scripts/redis-up.sh && node tests/interop/redis-cluster/run-all.mjs; code=$?; bash tests/interop/scripts/redis-down.sh; exit $code
```

（详见 `README.md` 的测试说明；完成后删除本地 `tests/interop/node_modules` 或按需保留。）也可以使用 GitHub Actions 上的可选互操作 CI 运行同一套检查（见第 4 节“可选互操作 CI”）。

## 4. 分支保护、PR 流程与 Gitee/GitHub 自动镜像

GitHub 是唯一主仓（NuGet Trusted Publishing 使用），Gitee 是自动镜像。`master` 已启用分支保护：

- 禁止直接 push、force push 与删除，管理员同样受约束
- 合并必须通过 Pull Request（无需额外 approval，但必须通过 CI）
- 必须通过 CI 状态检查 `build-test`（`.github/workflows/ci.yml`）
- 合并到 `master` 后由 `.github/workflows/mirror-to-gitee.yml` 自动把 `master` 与 tags 同步到 Gitee

### 日常开发 PR 流程

```bash
git fetch github
git checkout -b feature/<short-description> github/master
# edit, test, commit...
git add <changed files>
git commit -m "<type>: <summary>"
git push -u github feature/<short-description>
```

在 GitHub 创建 Pull Request → 等 `CI / build-test` 变为 success → 合并到 `master`。合并后 GitHub Actions 会自动镜像到 Gitee。

- 本机远端：`github` = GitHub 主仓，`origin` = Gitee 镜像（fetch/备用）；不要直接向 Gitee `master` push 绕过评审
- 合并后本地同步：`git checkout master && git pull github master`
- 直接 push `master` 会被 GitHub 分支保护拒绝，这是预期行为

### GitHub → Gitee 自动镜像配置（已启用）

`.github/workflows/mirror-to-gitee.yml` 在推送到 GitHub `master` 或推送 `v*` tag 时，自动把 `master` 与全部 tag 推送到 Gitee。

GitHub 仓库需要的 secret：

1. Gitee → 头像 → **设置 → 私人令牌** → 生成新令牌（至少包含仓库读写/`projects` 权限，建议同时勾选 `user_info`）；必须是私人令牌，不要使用账号登录密码
2. GitHub 仓库 → **Settings → Secrets and variables → Actions** → New repository secret
   - Name：`GITEE_TOKEN`
   - Value：原始 Gitee 私人令牌（不要带 `oauth2:`、引号或 URL）
   - `GITEE_USERNAME` 无需配置（workflow 默认使用 `oauth2`）
3. 在 GitHub **Actions → Mirror to Gitee → Run workflow** 手动运行一次，或下次推送自动触发

> 若出现 `remote: Unauthorized / Authentication failed`：确认 `GITEE_TOKEN` 是 Gitee 私人令牌（不是账号密码）且包含 `projects` 权限；Secret 中只填原始令牌；并保持 `GITEE_USERNAME` 留空使用 `oauth2`。可先用 `git ls-remote "https://oauth2:<token>@gitee.com/qingzhe1988/socket.io-server.git"` 验证令牌。若配置了错误的 `GITEE_USERNAME`（如 `qingzhe1988` 而非 `oauth2`），也可能导致认证失败。

未配置 `GITEE_TOKEN` 时，mirror workflow 会给出 warning 并跳过（不会失败）；配置后下一次 push 或手动重跑即可完成同步。镜像使用非强制 push：如果 Gitee 出现分叉提交会失败并报警，避免静默覆盖。

### 自动依赖与安全更新

- `.github/dependabot.yml` 每周检查 GitHub Actions、`src/SocketIoServer.Redis` 和 `tests/SocketIoServer.Tests` 的依赖，并自动创建 PR；PR 仍需通过 `CI / build-test` 后合并。
- GitHub 仓库保持启用 Vulnerability alerts；**Dependabot security updates（automated security fixes）已关闭**。`tests/interop` 的固定版本 Node 依赖与 vendored 协议套件均为有意 pin 的测试资产，Dependabot security updates 不支持按路径排除 manifest（`exclude-paths` 仅对 version updates 生效，且会导致排除目录的 security update 任务以 `dependency_file_not_found` 失败），因此不启用自动安全更新 PR；安全公告仍可在 Security → Dependabot alerts 查看。
- `tests/interop` 的固定版本 Node 依赖为有意 pin（保证互操作测试可复现），未纳入自动升级；升级时需同步更新 fixtures 并重跑互操作套件。
- `tests/interop/protocol-suites/**` 内 vendored 官方协议套件的 `package.json`/`package-lock.json` 仅为来源 provenance 保留，实际依赖统一由 `tests/interop/package.json` 安装；`.github/dependabot.yml` 不配置 npm 更新。

### 备选：Gitee 原生仓库镜像（仅在以 Gitee 为主仓时使用）

如果不使用 GitHub Actions 方案，也可以在 Gitee 仓库 → **管理 → 仓库镜像管理** 添加 **Push 方向** 镜像（提交到 Gitee 后自动同步到 GitHub），需要 GitHub 私人令牌（`repo` 权限）。Gitee 官方提示双向镜像存在代码丢失风险，**不要同时启用两个方向**，应明确选择单一主仓。

CI workflow（`.github/workflows/ci.yml`）会在 push/PR 时执行构建、xunit 全量测试和项目边界检查。

### 可选互操作 CI

`.github/workflows/interop.yml`（`Interop CI / interop`）是可选 job，不是分支保护必需检查，也不会在普通 push / PR 上自动运行：

1. 在 PR 上添加 `ci:interop` 标签；之后该 PR 的 `synchronize` 提交会继续触发（移除标签后不再触发）。
2. 或在 GitHub **Actions → Interop CI → Run workflow** 手动运行完整互操作套件。

该 job 固定使用 `ubuntu-24.04`（Playwright 1.54.1 不支持 Ubuntu 26.04，因此不跟随 `ubuntu-latest`）、Node 24、.NET 10、Playwright Chromium 和 Docker `redis:7.4-alpine`，依次运行 `verify-prereqs.mjs`、官方协议套件、Node 客户端矩阵、tunnel、浏览器矩阵与 Redis classic 混合集群，并在 `always()` 时上传 `tests/interop/.tmp/` 结果 artifact（保留 14 天）。Redis 容器在测试结束后清理。

## 5. 触发 NuGet 发布

1. 打开 GitHub 仓库 → **Actions** → **Publish NuGet packages** → **Run workflow**
2. Branch 选择 `master`
3. `version` 留空（使用 `src/Directory.Build.props` 的 `VersionPrefix`）或输入仅用于本次的版本号
4. 运行完成后确认所有步骤为 `success`，尤其是：
   - `Pack (default version)`
   - `NuGet login (OIDC -> temporary API key)`
   - `Publish packages to NuGet.org`
5. 打开 NuGet.org 确认三个包的新版本、README、LICENSE、依赖与符号包均已上线

发布后做一次全新公共源消费验证（使用独立缓存避免命中本地旧包）：

```bash
tmp=$(mktemp -d)
dotnet new web -n PublicConsumer -o "$tmp" --framework net10.0
cd "$tmp"
dotnet add package Qingzhe1988.SocketIoServer.AspNetCore --version x.y.z
NUGET_PACKAGES="$tmp/.packages" dotnet restore --source https://api.nuget.org/v3/index.json --no-cache
NUGET_PACKAGES="$tmp/.packages" dotnet build --no-restore
```

## 6. 打 tag 与 GitHub Release

Tag 应指向与本次发布 workflow 相同的 commit（可通过 Actions run 的 `head_sha` 或 `git log -1` 确认）：

```bash
git tag -a vX.Y.Z <published-commit> -m "vX.Y.Z"
git push github vX.Y.Z
```

tag 推送到 GitHub 后由 `Mirror to Gitee` 自动同步到 Gitee。

然后在 GitHub 仓库 **Releases** 创建 `vX.Y.Z` Release：

- 标题/标签：`vX.Y.Z`
- 说明包含：新增内容、NuGet 包与安装命令、验证结果、性能/设计文档链接、有意偏离与已知非阻断项
- 不要勾选 draft / prerelease（正式版本）

`1.0.0` 的归档参考：

- Tag：`v1.0.0` → `f028464`（已发布 commit；`CHANGELOG.md` 在之后的 `master` 提交中补充）
- GitHub Release：<https://github.com/qingzhe1988/socket.io-server/releases/tag/v1.0.0>

## 7. 回滚、弃用与后续版本

- 不删除或覆盖已发布版本；修复后发布新的 patch/minor 版本。
- 需要下架时在 NuGet.org 包管理页面使用 unlist / deprecate，并说明替代版本。
- 下个版本可考虑：设计并加入 `PackageIcon`、修复已知非阻断测试波动、按需补充 SourceLink（注意 core 保持零第三方依赖，需先调整边界策略与计划）。
- 性能基准：如改动涉及热路径或发布前有性能目标，运行 `node benchmarks/run-benchmarks.mjs` 并对比 `docs/PERFORMANCE.md`。
