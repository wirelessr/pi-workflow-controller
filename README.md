# Pi Workflow Controller

[![CI](https://github.com/wirelessr/pi-workflow-controller/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/wirelessr/pi-workflow-controller/actions/workflows/ci.yml?query=branch%3Amain)

以 Go control flow 編排多個獨立、持久化 Pi session 的本地 Controller，提供 JSON contract 交接、檢核、retry／parallel、Bubble Tea TUI 與自有資源清理。Workflow 與角色配置寫在程式碼內，不提供外部 workflow config、DSL 或動態 DAG；例外只列在 [AGENTS](AGENTS.md) 的「外部設定例外」（`jira-triage` 的 A/B 影子策略檔與所有 workflow 適用的 model map，皆經使用者同意、由環境變數啟用）。

## 目前 workflows

| Workflow | 功能與交付 |
|---|---|
| `smoke-echo` | 將單行 Prompt 當資料，經 Pi 產出 JSON contract；committed Decode 必須精確符合輸入。只有 contract，沒有 Markdown artifact |
| `code-review` | 固定 deep 靜態 PR review：Prepare、Code／Scale-Failure／Simplicity 平行審閱、獨立 Validation，交付結構化 contract 與繁中 Markdown report |
| `code-change` | 以已核可的 design doc 在 Controller 自有 worktree 內實作並本機 commit，由兩位審閱者做發 PR 前審閱（審閱者唯讀只靠 Step requirements，不是 Controller 的保證），再由同一實作者更正、push 一個 branch、開非 draft PR 並做 ticket 轉移；Controller 以唯讀 GET 核對 PR receipt，再以 code-review 流程對該 PR 在已核對的 head 做一次深度審閱，之後由 fresh 修正者 triage 深度審閱的 findings、修正並 push 到同一 branch，Controller 以同一套核對驗收其 push receipt；接著跑收斂輪：每輪機械等待 PR 的 checks 與 commit statuses 進入終態、記錄唯讀的 PR 狀態快照，再由 fresh 收斂者依私有 skill 做一輪並清理本次變更的 comment，直到某輪宣稱收斂、沒有任何外部寫入 receipt 且 head 未變，或輪數或時間用盡；之後 Controller 記錄最後一份快照，交付把各報告與 Controller 觀察並列的 final summary（不判斷任何一項） |

`code-review` 只讀 pinned code／來源，不執行被審 repository 的 tests/build/scripts，不發 comments 或其他外部寫入。合法 `limited` report 可以是執行成功，但不代表 PR 全面通過；必要 reviewer 失敗不能 exit 0。模型、來源及失敗語義見 [CODE-REVIEW](docs/CODE-REVIEW.md)。

`code-change` 的 Prompt 為 `<owner/name> <design doc 路徑>`，程式在 `internal/workflows/codechange`，規劃與決策見 [CODE-CHANGE](docs/CODE-CHANGE.md)。Controller 以一次 gh GET 確認 repo 名稱與 push 權限，fetch default branch tip 建立 detached worktree（位於 run 目錄），由一個實作者 session 判斷 design doc 能否實作；可以則在 worktree 內依 Pi 正常載入的 git 流程 skill 本機 commit，Controller 只經 worktree registration 讀 HEAD 核對回報的 commit（等於 worktree HEAD，且不是 base 或其祖先）。核對通過後，Controller 在 run 目錄另建一個自有 bare repository，以 alternates 借用 worktree repository 的 objects，detached checkout 已核對的 commit 作為審閱用 checkout（不讀 Agent 可改的 worktree repository config，也不套用 tree 內 `.gitattributes` 的轉換），再平行派兩位 fresh 審閱者（基本 code review；design doc 對 code 的一致性），以同一個 findings schema 回報。審閱者不改檔、不 build／test 只是 Step requirements；checkout 的 objects 讀自 Agent 可寫的目錄且不驗證雜湊，所以內容也不是雜湊綁定的保證。兩位都必要，任一失敗即 run 失敗（不交付 Final，已接受的 findings 仍列在 outputs；兩位都失敗時以 basic 的失敗分類）。兩位的 session 都確認退出後，Controller 經 registration 重讀 worktree HEAD，必須仍是已核對的 commit（只偵測 HEAD 移動，不偵測其他改動），再移除審閱用 checkout 與其 bare repository。之後沿用實作者的 session 派更正 Step（Feedback 帶兩份 findings Refs，repair 派送使用不重做寫入的開頭句）：Agent 自行 triage、修正並本機 commit，push 承載本工作的一個 branch，對 default branch 開一個非 draft PR（只設 title、body、base、head），依 git 流程 skill 做 ticket 轉移；這些授權範圍只是 Step requirements，不是 sandbox。Go 只核對每一則 finding（以審閱角色加 ID 對應）恰有一筆處置（可 repair，不看內容）。Repair 迴圈接受最終 contract 之後，Controller 只核對一次、不 repair、不重試：回報的 head 等於經 registration 讀出的 worktree HEAD；`committed` 時不是實作 head 或其祖先，`no_change` 時等於實作 head；再以唯讀 GET 確認 PR 存在於目標 repo 且 URL 與 number 相符、open、未 merge、非 draft、base 是 input 記錄的 default branch、head 是目標 repo 的回報 branch，且回報的 head 等於 PR 當下 head 或為其祖先（不同時以一次 compare 判定）。`no_change` 的意思是回報的 head 等於實作 head，且仍是 PR 當下 head 或其祖先。不符或無法核對是具名的執行失敗（PR GET 的 404 也是無法核對，因為 gh 的 stderr 不保留，分不出不存在與其他錯誤）。核對通過後以 Attach 記錄 GitHub 上觀察到的 PR 身分與 head（`pull-request`），嚴格關閉實作者的 session，再經 registration 重讀 HEAD 必須仍是已核對的 head。之後 Controller 以 `review.Run` 在自己的 scope `root/deep-review`（名稱 `deep-review`）派 code-review 流程（Prepare、三位 reviewer、Validate；角色、模型與驗收見 [CODE-REVIEW](docs/CODE-REVIEW.md)），對象是 `pull-request` 記錄的 URL，預期 head 是記錄中來自 committed receipt 的 `reported_head`，不是 GitHub 當下的 `head_sha`。此時外層沒有 live session（實作者與兩位發 PR 前審閱者都已嚴格關閉），review 的 sessions 與 attempts 計入本 workflow 的額度（數字見 [VERIFICATION](docs/VERIFICATION.md) 第 6 節）。PR head 已較新（例如他人之後 push）時審閱仍釘在該 head，較新的 commits 列為缺少的來源，report 不能是 `complete`；該 head 已不是 PR head 的祖先（例如 force push）時審閱在開任何 session 之前失敗。Review 的 outputs 以 `deep-review-` 前綴併入。Report 為 `complete` 或 `limited` 時進入修正 Step（見下段）。Report 為 `incomplete`（必要 reviewer 失敗）是執行失敗：該 report 為 Final，並回傳 reviewer 的原始錯誤。深度審閱沒有產出 report 時（acquisition、Prepare、驗收、Validate 或其 session 關閉失敗），已 committed 的 `pull-request` 記錄為 Final 並回傳原始錯誤，不再 Attach、不再開 session：review 可能留下至多 3 個本 workflow 無法關閉的 live session，所以 run 立即結束，由 run 的 cleanup 關閉。取消、run deadline、fatal（例如 `StorageFailed`）與 run 範圍額度用盡時 engine 不解析 Final，這些結束沒有 Final。深度審閱的任何失敗都保留 PR 與 branch，worktree 依下述保留規則處理，不做外部物件記錄（深度審閱不寫外部系統）。深度審閱成功後，Controller 先經 registration 重讀 worktree HEAD，必須仍是 `pull-request` 記錄的 `reported_head`（深度審閱的 Agents 不碰 worktree 只靠 requirements），否則在開 session 之前以具名錯誤失敗，Final 為 `pull-request`。之後在 fresh session（同實作者的模型與 `PWC_PI_CWD`，不沿用已關閉的實作者 handle）派修正 Step，Inputs 為 input、implement、`pull-request` 與 `deep-review-report`：Agent 自行判斷 report 的每一則 finding 修或不修並留理由，自行處理 report 的其他項目，依原則清理本次變更新增或修改的 source code 註解（Controller 不判斷註解品質），只 push 到記錄中的那一個 branch；branch 上已有的 commit（含本工作已 push 且已審的）只往上加，不改寫或丟棄；不開或改 PR、不留 comment、不做 ticket 轉移。這些都是 Step requirements，不是 sandbox。Go 只核對 report 每個 finding ID 恰有一筆處置（可 repair）。Push receipt 以更正 Step 的同一套核對驗收一次、不 repair、不重試，差異只有：上次已核對的 head 是記錄的 `reported_head`；PR 的身分（URL、number、branch）取自記錄，contract 只回報 head；`committed` 時另要求 `reported_head` 仍是新 head 的祖先，所以改寫已審的 commit 再 force push，即使新 head 就是 PR head 也被拒。Controller 不核對他人推的 commit 是否被改寫或丟棄：只要新 head 仍以 `reported_head` 為祖先，receipt 照樣通過。逐項核對見 [VERIFICATION](docs/VERIFICATION.md) 第 6 節，修正 Step 的殘餘風險見 [CODE-CHANGE](docs/CODE-CHANGE.md) 第 10 節。通過後記 `fix-verified`，嚴格關閉修正者的 session，再經 registration 重讀 HEAD 必須仍是 push 的 head；修正 Step 的 contract（`fix`）只表示 findings 都有處置且 push receipt 通過核對，不代表 checks 通過或修正正確。修正 Step 不 Attach 另一份 PR 記錄。之後進入收斂輪（下一段）。每一份 PR 狀態快照之前，Controller 對 `pull-request` 記錄的 PR 做一次機械等待：每個輪詢間隔以唯讀 GET 讀 PR 的 head，再分頁讀該 head 的 check runs 與 combined commit status；每個 check run 的 `status` 為 `completed`、每個 commit status 的 `state` 為 `success`、`failure` 或 `error`（其他值與未知值都不是終態，`conclusion` 從不讀），且靜置窗口內每次輪詢都成立、head 不變，才算靜置，等待記錄靜置所在的 head。輪詢讀取失敗只重設靜置並記下最後錯誤；整體等待有上限，逾時只記在快照，不是錯誤。之後在讀取期限內重讀 PR、其 head 的 check runs 與 commit statuses，以 `runtime.GitHubGraphQL` 分頁讀 review threads、只留未解者，並分頁讀該 PR 的 review comments、issue comments 與 reviews，Attach 為快照（`code-change.pr-state.v1`：head、PR 的 `updated_at`、各 check run 的名稱、狀態、conclusion、app 與連結，各 status 的 context、state 與連結，未解 thread 的 ID、位置與連結，comment 索引（每則 review comment 的 ID、`in_reply_to_id`、作者與建立、更新時間，每則 issue comment 的 ID、作者與建立、更新時間，每個 review 的 ID、作者、state 與 `submitted_at`），以及等待結果與觀察時間；沒有內文、log 或判斷）。間隔、靜置窗口、等待上限與讀取期限的初值見 [CODE-CHANGE](docs/CODE-CHANGE.md) 第 11 節，待 live 修正。PR 的 number 必須等於記錄的 number；有 total count 的清單各頁的 total count 必須一致且等於合併後的數量，comment 索引的每一頁必須是清單，check run 的 id、status 的 context、thread 的 ID 與同一清單內 comment 或 review 的 ID 不得重複，不可為 null 的欄位不得缺少；任一讀取失敗或回應不合這些條件即以 `errStateRead` 失敗（Failed、exit 1，錯誤訊息附等待的輪詢數、失敗數與最後錯誤，不記錄部分快照，Final 見收斂輪之後一段的表，worktree 依保留規則處理），快照超過 Attach 的 1 MiB 上限也是失敗，不截斷。不核對的寫入範圍：其他 ref 與 default branch 的 push、PR 的 label、reviewer、assignee 與 comment（都可能由其他人或 repo 自動化寫入，無法歸因給 Agent），以及 ticket 轉移（Controller 沒有 ticket 系統的 client，只記在 Agent 的報告）。驗證項目、findings、處置與其狀態在各 contract 內，Controller 不判斷其意義。更正 Step、修正 Step 或某一輪收斂 Step 派送之後到其收尾的任何失敗（repair 用盡、provider 失敗、逾時、receipt 不符或無法核對，以及核對之後的 `pull-request` Attach、Decision、session 關閉未確認、關閉後 HEAD 移動）時，只要 run 仍可動作，Controller 關閉該 Step 的 session、經 registration 讀出目前 branch，以唯讀 GET 查該 branch 與其 PR，並查最後一份通過 schema 的該 Step contract（被拒者亦同，列在 Outputs 的 `publish`、`fix` 或 `round-NNN-converge`）所回報的 branch 與 PR number（修正與收斂 Step 只回報 head，branch 與 PR 用記錄的），Attach 為 `external-objects`（`step` 標明 `publish`、`fix` 或 `converge`；收斂輪的記錄在該輪的 scope，output 名稱為 `round-NNN-external-objects`）並選為 Final，同時回傳原始錯誤；只記錄不判斷，不關 PR、不刪 branch、不撤銷 ticket 轉移。Agent 以 refspec 推到與 worktree branch 不同名的 branch 時，只有回報值涵蓋它。取消、run deadline、fatal 與 run 範圍額度用盡時無法做這份記錄。回報 gaps 時不做審閱，worktree HEAD 必須仍等於 base：相等則交付同一 contract 為 Final，並以具名錯誤結束（Failed、exit 1）；不相等是 receipt 錯誤，不交付 Final。Worktree 只在某一輪收斂、最後快照與 final summary 都記錄之後的最終成功返回時才標為移除；深度審閱、修正與收斂輪期間 worktree 仍存在。標為移除時，移除前只保證：最後一個收斂者的 session 嚴格關閉後重讀的 HEAD 等於已核對的 head，而它在核對時是 PR head 或其祖先，即已在 PR branch 上；該次重讀之後到移除之間不再讀 HEAD，其間的移動不被偵測；未 commit 與 untracked 的檔案、其他本機 branch、stash 與 reflog 都隨 checkout 與 bare repository 一併移除；脫離 process group 的 Agent 子孫不在保證內。其他結束（含未收斂）不標為移除，cleanup 只在 worktree 可能留有遠端沒有的成果時保留 checkout 與 bare repository，否則同樣一併移除。以上次核對通過的 head（尚未核對過時為 base）為準，下列任一即保留：HEAD 或 remote-tracking 以外的任何 ref（其他 branch、tag 含 fetch 自動帶入者、stash）有它沒有的 commit；repository 另有其他 worktree；有 submodule 的 repository，不論在 registration 的 `modules` 目錄下或 checkout 內的 gitlink 位置（其 commit 不在判定讀取的範圍內）；index 有標為 assume-unchanged 或 skip-worktree 的項目；tracked 檔案有改動（含 staged）；有未被 ignore 的 untracked 檔案（ignore 規則 Agent 可改）；以已核對的 head 為準時，GitHub 已不顯示它是該 PR 的 head 或其祖先（例如之後被 force push 移出）。只在 reflog 中的 commit 不算。判定經 registration 讀取，共用目錄固定為 worktree 的 repository（不讀 registration 的 commondir），停用 lazy fetch、replace refs、untracked cache 與 optional locks（fsmonitor 由 runtime 的固定參數停用），attributes 取自空 tree；repository 有 `info/attributes` 時不讀而直接保留，所以不執行 Agent 設定的 filter；比對原始 bytes，被 Agent 的 filter 改寫的內容算作改動；讀取失敗（含 GitHub 的讀取）時保留並回報 cleanup 錯誤。保留與否不另做記錄，以 run 目錄下 `code-change/` 的內容為準。Run 的 cleanup 只在所有 session 的 process 確認退出後，依註冊的反向順序處理：先移除深度審閱的 checkout 與其 bare repository（不看 run 成敗），最後才是 worktree；任一 process 退出未確認，或等待超過 cleanup 期限時，兩者都保留。它們與 session 關閉共用同一個 2 分鐘期限，它是 deadline 而不是移除的上限（`RemoveAll` 不可中斷）：期限在移除深度審閱 checkout 時到達，該 checkout 可能已部分刪除而 worktree 保持完整；在移除 worktree 時到達，worktree 可能已部分刪除。數值待 live 修正。旗標設定之後 engine 仍可能因取消或 run deadline 判為 Cancelled／TimedOut 並移除 worktree，run 目錄的報告保留。目前沒有 live 驗收。

收斂輪是 Controller 的普通 Go 迴圈（不用 `Retry`），第 n 輪在 root 下的 Child scope `round-NNN`（三位數）。輪數上限與准入預留的初值見 [CODE-CHANGE](docs/CODE-CHANGE.md) 第 11 節。每輪開始前做時間准入：以 `Run.Snapshot` 的 `CreatedAt` 加 `Policy.RunTimeout` 作為 run deadline 的牆鐘估計，減去現在若小於預留就不再開新一輪；停用 run deadline 時不做時間准入。預留只保證名目路徑：receipt 讀取、repair 與嚴格關閉沒有自己的上界，疊加時最後快照與 summary 仍可能被 run deadline 截斷。私有 skill 在任何網路呼叫之前讀進記憶體，input 記錄之後以 `skills`（列在 Outputs）記錄讀取時的 digest 與檔案清單。每輪在開 session 之前依序：等待並 Attach 快照（output `round-NNN-snapshot`）；快照顯示 PR 已 closed 或 merged 時以 `errPullRequestNotOpen` 結束；從記憶體把私有 skill 展開到 run 目錄內該輪自己的新目錄 `code-change-skills-NNN`（目錄已存在或寫入失敗是具名的執行失敗），所以前一輪的 Agent 改不到下一輪讀的內容，但同一輪的 Agent 仍可改自己那份，`skills` 的 digest 也不代表它實際讀到的位元組；再於共用的派送流程中經 registration 重讀 worktree HEAD，必須等於上次已核對的 head，否則以 `errReceipt` 結束。接著在 fresh session（role `code-change-converge`、重層模型、`PWC_PI_CWD`）派收斂 Step，task 帶 worktree、輪次與該輪展開的 `SKILL.md` 絕對路徑，Inputs 依序為 input、implement、`pull-request`、本輪快照、`deep-review-report`、`fix`、之前每一輪的 `round-NNN-converge`（依輪次），第 2 輪起再接上一輪的快照（第 1 輪共 6 個，第 n 輪共 n+6 個）。Agent 只做一輪：不 loop、不等待、不詢問；每輪都依修正 Step 的同一條原則清理本次變更（自 input 的 base commit 起）新增或修改的 source code 註解（Controller 不判斷註解品質），清理的 commit 與其他修改一樣是本輪的 push；授權的寫入是本機 commit、push 到記錄的那一個 branch、回覆與 resolve 該 PR 的 review threads、在該 PR 新增一則回覆其一則以上既有 top-level comments 的 top-level comment，以及 rerun 該 branch 失敗的 GitHub Actions workflow runs；其他寫入（含不回覆任何既有 comment 的 comment、編輯或刪除 comment、送出 review、修改 PR 描述、其他 CI 的 rerun）都不授權，私有 skill 要求這些時列為未收斂項（Step requirements，不是 sandbox）。報告（`code-change.converge.v1`）逐項列出檢查狀態，品質掃描固定一項 `quality-scan`，`skipped` 只用於 schema 列舉的 id 且必附原因，與 `not_checked` 都不算通過，Controller 不判斷任何一項；每個 thread reply、resolve、rerun 與 top-level 回覆各以一筆 receipt 回報在 `thread_actions`、`ci_reruns`、`comment_replies`（GraphQL node ID、run ID 與 REST comment ID，格式見 schema）。Go 只核對快照 Ref 逐 byte 回抄與 item id 不重複（可 repair）。Push receipt 以修正 Step 的同一套核對驗收一次，接著以唯讀讀取核對一次 thread、rerun 與 top-level 回覆的 receipts（不 repair、不重試）：每個回報的 thread 以一次 GraphQL node query 確認是該 PR 在目標 repo 的 review thread，reply 的 comment 在該 thread 最後 100 則留言之中，resolve 的 thread 顯示為已 resolve；每個 run 以一次 Actions run GET 確認 `head_repository` 是目標 repo、`head_branch` 是記錄的 branch、`run_attempt` 至少為 2；每個 top-level 回覆與它回覆的每則 comment 以一次 issue comment GET 確認 `issue_url` 是該 PR 在目標 repo。不符為 `errReceipt`，讀取失敗（含 404）或回應無法讀取，以及 thread 留言超過 100 則而 reply 不在最後 100 則中，為 `errUnverifiable`。通過的 receipt 只證明 GitHub 上有該狀態，不證明是本輪所寫：重報舊的 receipt 同樣通過，並使該輪不終止，可一直延續到輪數上限。Controller 不判斷回覆、resolve、top-level 回覆或 rerun 是否恰當，也不看 checks 的結果，無法核對的項目與原因見 [VERIFICATION](docs/VERIFICATION.md) 第 6 節。通過後記該輪的 `converge-verified`，嚴格關閉 session、重讀 HEAD，再以一次唯讀 GET 讀 PR：已 closed 或 merged 時同樣以 `errPullRequestNotOpen` 結束，否則取其 head。終止只看四件機械事實：Agent 宣稱已收斂、本輪 `no_change`（沒有 push receipt）、本輪沒有 thread、rerun 或 top-level 回覆的 receipt、輪後讀到的 PR head 等於本輪快照的 `head_sha`（不是等待最後輪詢到的 head）；四者都成立時記 root 的 `converged`。後三者都成立的一輪是安靜的；連續兩輪安靜、都沒有宣稱收斂、兩輪快照之前的等待都 settled、輪後讀到的 PR `updated_at` 等於本輪快照的值，且兩輪快照顯示相同的 PR 狀態（不計等待細節與讀取時間，check runs、statuses、未解 threads 與 comment 索引的各清單不計順序，含 `updated_at`）時記 `stalled`。輪數用盡或時間准入不足時記 `rounds-exhausted` 或 `rounds-not-admitted`；這三種都以 `errNotConverged` 未收斂結束。其他失敗都回傳原始錯誤、不再開下一輪。收斂輪之後的最後快照與 final summary，以及各結束方式的 Final 與 exit code，見下一段。

收斂輪之後依序是最後快照與 final summary；各種結束方式下兩者是否執行，以及 Final 與錯誤，見下表。收斂輪之後不再派任何 Agent，也沒有任何寫入：收斂時，最後一次寫入之後至少有一輪宣稱收斂、沒有寫入且 head 未變；收斂以外的任何結束，最後一次寫入之後都沒有收斂輪，由 summary 的 `rounds_end` 表明。最後快照用與每輪快照相同的等待與讀取（root 的 `final-snapshot`），Controller 只記錄，不判讀 CI 的結果。Final summary（root 的 `summary`）由 Controller 以 `engine.Decode` 讀已 committed 的 Refs、只逐值複製，欄位與明示句的條件以 [summary schema](internal/workflows/codechange/schemas/summary.v1.json) 為準；Controller 不判斷 checks 是否通過、是否收斂或 flaky，宣稱與快照不一致時並列而不拒收。

| 結束方式 | Final | 錯誤與 exit code |
|---|---|---|
| 某輪收斂、最後快照與 summary 都記錄 | `summary` | 無，Succeeded（exit 0），worktree 移除 |
| 停滯、輪數用盡或時間准入不足（未收斂） | `summary` | `errNotConverged`，Failed（exit 1） |
| 某輪派送後失敗（repair 用盡、provider、逾時等），其 session 已確認關閉 | `summary`（引用該輪的 `round-NNN-external-objects`；該輪留下未核對的 commit 時，最終 head 仍是上次已核對的 head，最後快照顯示被推的 head 時明示） | 該輪原錯誤，依原分類，exit 1 |
| 某輪的 session 關閉未確認 | `summary` | 該輪原錯誤；只有嚴格關閉本身失敗時才是該 session 的 `CleanupFailed`，exit 1 |
| 快照或輪後讀取失敗、私有 skill 展開失敗 | `summary` | `errStateRead` 或該錯誤，Failed（exit 1） |
| PR 不再 open（輪快照或輪後讀取） | `summary` | `errPullRequestNotOpen`，Failed（exit 1） |
| 收斂輪的身分或 receipt 不符（含輪派送前 HEAD 移動） | 該輪的 `round-NNN-external-objects`（輪派送前則為最後一份已接受的報告）；不做最後快照與 summary | `errReceipt`／`errUnverifiable`，Failed（exit 1） |
| 最後快照讀取失敗 | `summary`（`final_snapshot` 為 unavailable） | 原有錯誤附上最後快照的錯誤，分類不變；原本沒有時為 `errStateRead`，exit 1 |
| summary 的 Attach 或 Decode 失敗 | 維持收斂輪留下的 Final：某輪派送後失敗時為該輪的記錄，其他為最後一份已接受的報告（收斂時即收斂那一輪的 `round-NNN-converge`） | 原有錯誤與 summary 的錯誤相接，兩者都保留在錯誤鏈中，分類取鏈中第一個已分類者（例如 Attach 的 `LimitExceeded`）；原本沒有時為 summary 的錯誤，exit 1 |
| 取消、run deadline、fatal、run 範圍額度用盡（任何時點） | 無 | Cancelled（130／143）、TimedOut（1）、Failed（1） |
| 收斂輪之前的結束（design doc gap、A1 到修正 Step 的失敗） | 各 Step 既有的 Final（gap 時為 implement contract） | 各自的錯誤，Failed（exit 1） |

Workflow 成功之後，run 的 cleanup（session 關閉、移除深度審閱 checkout 與 worktree）失敗或逾時時，終態仍是 Succeeded，但 exit code 為 1。

`jira-triage` 以固定階段調查一張 Jira 票（intake／facts、身分確認、調查 rounds、稽核、steward、對抗驗證、報告），程式在 `internal/workflows/triage`，設計與現況見 [JIRA-TRIAGE](docs/JIRA-TRIAGE.md)。執行需 `PWC_TRIAGE_SKILLS_DIR` 指向 repo 外的私有 skill 目錄，以及 `python3`（報告 renderer）。現況是 alpha：已以多張真實票 live 跑出報告，尚未 live 驗證的範圍見 JIRA-TRIAGE；成功產出報告不代表調查品質。

## CI 與 coverage

[GitHub Actions CI](.github/workflows/ci.yml) 在 `main` push、pull request 與手動觸發時執行，使用 macOS arm64 runner 與 `go.mod` 指定的 Go 版本：

- **Lint**：gofmt、go vet、固定版本 golangci-lint。
- **Tests and coverage**：一般 Go tests、Python verifier tests，以及 race＋atomic statement coverage。
- **Build and CLI smoke**：module verification、package／CGO-disabled executable build，以及 checkout 外的 CLI smoke。

Coverage 百分比放在成功測試 run 的 **Summary**；`go-coverage-macos-arm64` artifact 包含 `coverage.out`、逐函式統計與可下載開啟的 HTML report，保留 14 天。不使用 Codecov、不把產出 commit 回 repo，也不將 CI status badge 當成 coverage 百分比。目前只呈現量測值，不設定最低百分比門檻。

CI 不提供模型 credentials、不啟動 Pi／hub；bundled Pi 與 live-provider／shared-hub opt-in tests 明確排除，skip 不算通過。Coverage 僅量測 Go statements，不代表 branch coverage、所有 subprocess 的完整 coverage 或 embedded Python／TypeScript coverage。Bundled 環境尚未建立乾淨 runner 的固定版本相容性驗證，仍依 [VERIFICATION](docs/VERIFICATION.md) 分開執行。CI badge 只代表這份 workflow 的檢查結果，不代表真 provider 業務 E2E 或其他平台相容性。

## Build 與執行前提

- Go **1.25.0**，依賴以 [go.mod](go.mod)／[go.sum](go.sum) 為準；目標為 macOS arm64。其他平台的 exclusive publication 目前 fail-closed，不宣稱跨平台相容。
- 執行時需 PATH 中受支援版本的 Pi（支援表 `runtime.SupportedPiVersions()`，目前 **0.84.3** 與 **1.7.0**；其他版本在建立 session 前以 `UnsupportedPiVersion` 失敗）、其 Node.js runtime、已部署的 WebUI extension／hub 與可用 discovery。Controller 不打包 Pi、Node 或 credentials。
- 須自行備妥固定 provider/model 的認證與使用權。`smoke-echo` 使用 `fireworks/accounts/fireworks/models/gpt-oss-120b`、thinking `low`。有配置不等於認證或推論成功，模型輸出仍可能不符合 contract。
- `code-review` 額外需要 Python 3、git、已認證且有 repository 讀取權的 gh，以及其[工具 skills 前提](docs/CODE-REVIEW.md)。自有 skills/schema 已 embed，無須在 source repo cwd 執行；外部工具 skills 不包含在 binary。
- `code-change` 額外需要支援 `--no-lazy-fetch` 的 git（2.45 以上；Controller 讀取 receipt 時使用，於 repo GET 之後、建立 worktree 之前檢查，不支援時 run 以具名錯誤失敗）、已認證且對目標 repo 有 push 權限的 gh（Controller 的唯讀 GET 使用；Agent 的 push、開 PR 與 ticket 轉移使用 Agent 自己既有的認證）、Agent 自己可用的 git identity、`PWC_PI_CWD` 設為既有目錄的絕對路徑（實作者、發 PR 前審閱者、修正者與收斂者的 CWD；深度審閱沿用 review 自己的工作目錄；未設定、相對路徑或不是目錄時 run 在任何副作用前失敗），以及 `PWC_CODE_CHANGE_SKILLS_DIR` 設為 repo 外私有 skill 目錄的絕對路徑：其 `converge/` 子樹（須有 `SKILL.md`）是每一輪收斂者的程序（CLI 啟動時讀取環境變數並交給 workflow 定義；Controller 只複製與計算 digest，不讀其內容，展開與記錄見收斂輪一段）；未設定、相對路徑或子樹不合時 run 在 repo GET 之前失敗。
- 不停用 Node TLS 驗證，不自動提升 project trust，不更動既有全域 skills/agents/settings。

```sh
mkdir -p bin
CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 \
  go build -trimpath -buildvcs=false -o bin/pi-workflow-controller ./cmd/pi-workflow-controller
```

交付 build 使用 `-trimpath -buildvcs=false`，避免嵌入開發機 source 路徑與本機 VCS stamps；這不代替 binary 的獨立安全掃描。這是 Controller executable 的 CGO-disabled build，不是 Linux ELF 全靜態或無 OS runtime 的承諾。分組測試方法另見 [VERIFICATION](docs/VERIFICATION.md)，此處不提供歷史測試通過宣稱。

## CLI 與安全啟動

```text
pi-workflow-controller list
pi-workflow-controller run <workflow> "一行 Prompt"
pi-workflow-controller run smoke-echo "範例文字"
pi-workflow-controller run code-review "https://github.com/owner/repo/pull/123"
PWC_PI_CWD=/absolute/path PWC_CODE_CHANGE_SKILLS_DIR=/absolute/path/skills pi-workflow-controller run code-change "owner/repo /absolute/path/design.md"
```

不從 stdin 讀 Prompt，不接受 task naming、input-file 或 config flags。未知 workflow、空／多行／非法 UTF-8／超限 Prompt 在建立 task 或啟動 Pi 前拒絕。每個 Controller 執行一個 run，資料路徑由 Controller 自動產生並顯示：`~/WIP/<task-id>/runs/<run-id>/`。

`jira-triage` 另需 `PWC_TRIAGE_SKILLS_DIR` 指向私有 skill 目錄（CLI 啟動時讀取並交給 workflow 定義；未設定時 run 在任何 Step 之前失敗）；選用的 `PWC_AB_STRATEGY` 指向 A/B 影子策略檔（見 [JIRA-TRIAGE](docs/JIRA-TRIAGE.md)），未設定時行為不變。選用的 `PWC_MODEL_MAP` 指向 model map 檔（絕對路徑，JSON，`provider/id` 對應到 `{provider, id}`），所有 workflow 開 session 時把宣告的 provider 與 id 換成表中的值，thinking 沿用宣告；檔案不合法時所有子命令以錯誤結束，設定時宣告的模型不在表中，該角色開 session 時即失敗、不啟動該角色的 Pi，未設定時行為不變（見 [AGENTS](AGENTS.md) 的「外部設定例外」）。同時設定 `PWC_AB_STRATEGY` 與 `PWC_MODEL_MAP` 時，策略角色會 fail closed（策略 arm 的模型不是換後的模型）。可用單次環境設定 `PWC_PI_CWD=/absolute/path/to/service pi-workflow-controller run ...` 指定 Pi 預設工作目錄。CLI 在 `run` 讀此值並傳入 `engine.Options.PiDefaultCWD`，另於啟動時把原值交給 `workflows.Definitions`，`code-change` 據以檢查並明設為它自己啟動的每個 Agent 的 `Role.CWD`；不新增 flags 或全域設定。優先序為 workflow 明設的 `Role.CWD` → 預設目錄 → 啟動 Controller 時的 `Input.LaunchCWD`。相對值在建立 Run 時依 LaunchCWD 固定；unset／空字串停用，不 trim 空白、不展開 `~`。僅選用的 default 含 NUL 時提前拒絕，explicit Role.CWD／fallback LaunchCWD 保留原 runtime 驗證與會計；不存在或非目錄在實際 spawn 時失敗，未使用的壞 default 不阻擋 explicit role，`list` 不使用此設定。

Review 保留 explicit `review-work` 與 pinned `task.Worktree`，smoke 使用一般 fallback。這是 cwd／任務接線，不是阻止 Agent 寫入來源的 sandbox；也不改變 Input、discovery anchor 或 session ownership。

**共享 discovery 安全前提：**啟動 persisted Pi 可能觸發 deployed WebUI 的 recovery。每次啟動或 resume 前，唯讀核對 deployed recovery 判準、discovery 的父 `pid`（不只 `piPid`）及 `.recovering`。可能 delete/resume 他人 stale session、父 process 不可確認或有異常 claim 時停止，不代清理。無 truthy pid 的 hub-state 類 JSON 僅按實際 recovery 規則略過。Controller 的共用 runtime 在每次 version probe 成功後、persisted child spawn 前執行程式化 preflight，涵蓋所有 workflow 的 Pi 啟動；它不能代替部署版本核對，也不涵蓋 Controller 外的手動 resume。**獨立 task 目錄不是 discovery 隔離，preflight 不是鎖。**請在受控時段執行。

Runtime 建構時選定 `BridgeDir`（明示 option、`PI_BRIDGE_DIR`、home 預設依序），相對值依 Controller 當時 cwd 固定為絕對路徑；preflight、child 與 cleanup 共用該位置，不要求 Pi 與 Controller cwd 相同，也不自動建立 discovery 目錄。預檢拒絕為 `BridgeUnavailable`／`preflight`，發生在 Run 建立後；保留已消耗的 session 額度，但不建立 persistent session 或 attempt。

Controller 是執行期間唯一派工來源，使用者只觀看；不修改或禁用 hub 既有功能，也不承諾人工 prompt／steer／Stop／model/session 切換的相容性。

stdin／stdout 同為 TTY 時使用 TUI，否則自動純文字輸出。TUI 可捲動，`q`／Ctrl+C 取消後等待 cleanup／Report 再還原終端，不 detach。

| Exit | 意義 |
|---|---|
| `0` | Workflow 成功，必要持久化、清理及輸出均成功 |
| `1` | Workflow failure、timeout，或非取消結果的 cleanup／finalization／輸出失敗 |
| `2` | Run 建立前的用法或 preflight 錯誤 |
| `130` | 明確取消／SIGINT |
| `143` | SIGTERM |

取消保留其 exit precedence，仍必須閱讀所有 warnings。

## 收取結果

不必保留 Pi process 或 resume 才能收結果。最終 Report 顯示：

- Result index 路徑 `result.json`、outcome、所有輸出 Ref 與 cleanup/finalization warnings。
- Workflow 明確選定、在 cleanup 前驗證的 final contract，以及可選 readable artifact。
- Producer attempt 對應的 scope/step、handle、role、session ID/file 與 process exit 確認狀態。

`Result.Final` 使用 `FinalSelection{Output: <output-key>, FileID: <artifact-id>}`；FileID 可省略。Engine 經 committed resolver 建立 `FinalDelivery`，保存於 `result.json.final` 與 `Report.Final`，不是從 map 順序或最後關閉的 session 猜測。`result.json.outputs` 保留輸出 Ref；`final` 含選定 Ref、`artifact_path`（若有）、`handle_id`、`scope`、`step`，session identity 可由 handle 查 `run.json.sessions`。

沒有合法 final 時明示 unavailable，不拿 reviewer 或未提交 candidate 代替。普通失敗仍可交付合法 incomplete report，但保留失敗 outcome／非零 exit；root cancellation/deadline/fatal 不強迫產出。這些定位資訊與檔案存在都不是新 publication 授權或持久化成功證明。看到 `EMERGENCY: state_persisted=false` 或任何收尾錯誤，不能以 result 路徑宣稱成功。完整語義見 [FINAL-DELIVERY](docs/FINAL-DELIVERY.md)。

## 結束後繼續討論（resume）

Controller 清理自有 Pi、discovery 與 review checkout（含其 private Git repository），保留 contracts、報告、證據（含 review 的 snapshots）及 Pi session JSONL。延續的是 Pi 對話，不是 Controller workflow。

1. 確認 Controller 已結束，Report 中該 producer 的 `ProcessExited` 與 `WaitCompleted` 均已確認；unconfirmed process 或 cleanup warning 必須先處理，不同時開同一 session。
2. 重新執行上節共享 discovery 唯讀安全預檢。Resume 同樣會啟動 persisted Pi，並非豁免入口。
3. 使用 Report 顯示的 session file，或由 `result.json.final.handle_id` 對應 `run.json.sessions`，不要搜尋「最新 session」。確認檔案存在後，在可信 cwd 執行：

```sh
SESSION="/path/to/owned/session.jsonl"
cd /path/to/trusted/workdir
NODE_TLS_REJECT_UNAUTHORIZED=1 pi --session "$SESSION"
```

`--session` 會繼續寫原 JSONL；需保留原始 history 不變時，改用 `pi --fork "$SESSION"`。Session file 路徑來自 runtime metadata，不是 Controller 重新檢查 history 存在或 durability 的保證。

- 恢復同一 history、新 Pi process，不保證工具狀態、角色 system prompt 或資源設定完整還原；不重新派工、commit Ref 或改寫原 outcome。
- Review checkout 已清理。需重新查 code 時，另行準備相同 pinned revision 的自有 checkout 並告知新路徑，不使用 branch 最新值或改寫 published artifacts。
- Pi `/reload` 只重新載入資源；Hub Reload 需要在線 bridge，不能恢復已關閉節點。不要在 Controller 活動時 reload/resume 節點。

## 文件導航

| 文件 | 用途 |
|---|---|
| [AGENTS](AGENTS.md) | 專案憲法：架構規則與外部設定例外 |
| [DESIGN](DESIGN.md) | Runtime／contract／engine／terminal 不變量、API、limits 與已知限制 |
| [ADDING-A-WORKFLOW](docs/ADDING-A-WORKFLOW.md) | Workflow authoring、registry／skills／交付與清理 |
| [CODE-REVIEW](docs/CODE-REVIEW.md) | 固定靜態 review 的業務設計 |
| [JIRA-TRIAGE](docs/JIRA-TRIAGE.md) | `jira-triage` 的階段、驗收、alpha 現況與限制 |
| [FINAL-DELIVERY](docs/FINAL-DELIVERY.md) | FinalSelection／FinalDelivery／result.json.final |
| [VERIFICATION](docs/VERIFICATION.md) | 分組測試 gates、共享環境安全與發布 scan 方法 |

## Privacy 與發布 checklist

- [ ] Repository 只留 source、可重現匿名 tests/fixtures、依賴鎖檔及通用文件。Binary、coverage、profiles、local env、執行結果與報告留 repo 外。
- [ ] 不提交真實測試 PR/ticket、受審組織的內部名稱／domains、私有路徑、私人／公司 email、task/session/run IDs、機器 PID、實測日期、舊執行紀錄的 commit SHA、RPC traces、history 或 source manifests。匿名 fixtures、公開 dependency/model 配置及經確認的公開 Git 作者身分不屬此類。
- [ ] Prompt、contracts、evidence、session history 可能包含敏感資料；檔案權限不是匿名化。分享前檢查內容、metadata、附件與 Git history，不把原始資料複製進 repo。
- [ ] Credentials 不放 Prompt／argv／journal／文件；不因忽略規則存在就假定 index 或既有 history 安全。
- [ ] 按 [VERIFICATION 的發布策略](docs/VERIFICATION.md) 檢查工作樹、待發布檔案及可達歷史；修正本地 Markdown links。真實採證及版本核對只記在受限、repo 外的位置，不留私有備份連結。

## 已知限制

極端 numeric validator 的可表示性／資源／非協作取消限制，以及完整 snapshot 重寫造成的 I/O 放大，見 [DESIGN](DESIGN.md)。Journal quota 不限制所有 snapshot 流量；沒有高吞吐量認證。永久堵塞 stdout 或 filesystem syscall 不保證固定 wall-clock 返回／terminal restore，但取消登記與 engine cleanup 不得依賴 renderer 恢復。

不提供 supervisor、crash resume、sandbox、任意 detached 子孫清理、exactly-once 或外部副作用 rollback。Controller abrupt death 可能殘留 Pi；session 隔離不等於工具、檔案或 credentials 隔離。
