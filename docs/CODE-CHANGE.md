# Code change workflow 規劃（草案）

**狀態：已實作，完成測試 repository 上的 live 驗收，並有真實 repository 上的實際使用（不算驗收；結果與未驗項目見 VERIFICATION 第 6 節）。** P0（第 9 節的憲法修訂與重用登記）已落地；C1 拆為 C1a 與 C1b，C1a（Controller 前置與自有 worktree）、C1b（A1、本機 receipt、gap 出口、註冊）、C2a（A2 發 PR 前審閱）與 C2b（A3 發佈、PR receipt 核對、失敗時外部物件記錄、成功時移除 worktree；目前到此為止）已落地，C3a（共用層：compare 抽出與 review 的預期 head）已落地；C3b（B 接線）與 C3c（C 步驟）已落地，C4a（PR 狀態唯讀 adapter、機械等待與最後快照）已落地，C4b（D 收斂迴圈、私有 skill 與每輪 Step）與 C4c（thread reply／resolve 與 Actions rerun 的授權及唯讀核對）與 C4d（E 最後清理、final summary、outcome 對應與 Description）已落地，C4 完成；C5 依第 8 節的順序施工；C6（移除 E，comment 清理併入每一輪 D）已落地，未經 live 驗證（見 VERIFICATION 第 6 節）；C7（授權 D 回覆 PR 的 top-level comments 及其唯讀核對）已落地，未經 live 驗證（見 VERIFICATION 第 6 節）。C8（處置的 `partial`，以及 C 對 A3 宣稱改動的處置的核對）已落地，未經 live 驗證（見 VERIFICATION 第 6 節）；C9（停滯的收斂輪提早結束）已落地，未經 live 驗證（見 VERIFICATION 第 6 節）；C10（快照的 comment 索引、收斂輪讀之前每一份報告、發布與收斂共用的公開文字原則）已落地，未經 live 驗證（見 VERIFICATION 第 6 節）。`code-change` 只是暫用名稱。

Workflow 以一份已核可的 design doc 為輸入，由 Controller 派工，經實作、發 PR 前審閱、發 PR、PR 後深度審閱、自行 triage 修正、收斂 PR，交付一個已開出的 PR。這是第一個會寫本機 repository 並對外部系統產生副作用的 workflow；現有 workflows 都只讀或只寫自有 artifacts。

## 1. 範圍與非目標

- 不討論 scope，也不產生 design doc。輸入必須已核可；缺漏由 Agent 回報，不由 Controller 判斷內容好壞。
- Controller 不判斷任務型態（feature、bug fix、refactor）。入口只有一個，改前證據與驗收方式由 design doc 的內容與 Agent 的原則決定。
- 不含 crash resume、動態 DSL、通用 scheduler、exactly-once 或外部副作用 rollback。
- Merge 不屬於本 workflow，交付終點是「PR 已收斂或明列未收斂項目」。
- 公司內部的 skills、掃描服務、專案與主機名稱不入 repo。收斂 skill 的私有版放 repo 外，路徑於執行期由環境變數提供，不寫入 repo 內 source（第 2 節）。git 流程 skill 是一般 skill，由 Pi 正常載入。

## 2. 已確認決策

| 項目 | 決定 |
|---|---|
| 入口 | 已核可的 design doc；單一入口，不分任務型態。單行 Prompt 為 `<owner/name> <design doc 檔案路徑>`：第一個 token 是目標 repo，其餘是路徑 |
| 工作區 | Controller 建立並擁有 worktree，註冊 cleanup；Agent 只在其中做 git 操作。cleanup callback 讀取 workflow 設定的移除旗標，僅在 workflow 確定成功後才設定，不改 engine；設定時移除 checkout 與整個 bare repository。workflow 返回之後的 finalization 失敗仍可能使 worktree 被移除而終態為 Failed，這是承認的殘餘窗口：成功時移除前已核對：session 嚴格關閉後重讀的 HEAD 等於 PR 上已核對的 head；未 commit 與 untracked 的檔案、其他本機 branch、stash 與 reflog 會隨移除消失；脫離 process group 的 Agent 子孫不在保證內。未設定旗標時，worktree 可能留有遠端沒有的成果才保留 checkout 與 bare repository，否則同樣移除。以上次核對通過的 head（尚未核對過時為 base）為準，下列任一即保留：HEAD 或 remote-tracking 以外的任何 ref（其他 branch、tag 含 fetch 自動帶入者、stash）有它沒有的 commit；repository 另有其他 worktree；有 submodule 的 repository，不論在 registration 的 `modules` 目錄下或 checkout 內的 gitlink 位置（其 commit 不在判定讀取的範圍內）；index 有標為 assume-unchanged 或 skip-worktree 的項目；tracked 檔案有改動（含 staged）；有未被 ignore 的 untracked 檔案（ignore 規則 Agent 可改）；以已核對的 head 為準時，GitHub 已不顯示它是該 PR 的 head 或其祖先（以 PR GET 與 compare 唯讀判定，例如之後被 force push 移出）。只在 reflog 中的 commit 不算。判定經 registration 讀取（見下方寫入型 worktree 政策的 status 例外）；比對原始 bytes，被 Agent 的 filter 改寫的內容算作改動；讀取失敗（含 GitHub）時保留並回報 cleanup 錯誤；保留與否不另做記錄。run 目錄的報告保留 |
| Session | 預設每個 Step 都是 fresh session；只有「更正」（帶 Feedback 回到原角色）才沿用同一 handle |
| 模型 | 重 `fireworks` GLM-5p3、中 GLM-5p3-flash、輕 deepseek flash。code-review 預設模型改為 GLM-5p3／GLM-5p3-flash（第 7 節） |
| PR | 不開 draft。發 PR 前先有一個審閱 Step：基本 code review 與 design 對照 code 的一致性檢查，各由獨立 Agent 執行 |
| PR 後 review | 重用 code-review 流程，由 Controller 派工；先做重用抽取 refactor |
| 發 PR 前的審閱 | A3 只做一次更正即發 PR，不再審閱；把關交給 PR 後的三方會審 |
| 模型家族 | review 全部使用 GLM 家族（重 GLM-5p3、中 GLM-5p3-flash），接受跨家族多樣性下降 |
| 自己的 PR 審閱 | 不貼 comment，由實作端自行 triage 並修正 |
| 收斂迴圈 | Controller 跑迴圈：每輪「等待、快照、fresh Agent 一輪」，輪數上限是硬保證；Agent 不自行 loop 或等待 |
| 私有 skill | 比照 triage：環境變數提供 repo 外私有目錄，展開到 run 內並記錄 digest。收斂 skill 的私有版只做一輪，不含 loop、等待與詢問使用者；原 command 不動，兩邊不自動同步。git 流程 skill 是一般 skill，Pi 正常載入，不搬 |
| 品質掃描 | 現況靠瀏覽器 MCP，需人工登入。無登入 session 就跳過該項並明列，不當成通過 |
| PR 不關閉 | 流程失敗時保留已開出的 PR 與 branch，不自動關閉或刪除 |

模型 ID 以 source 現有宣告為準：`glm-5p3`、`glm-5p3-flash`、`deepseek-v4p1-flash`（均為 `accounts/fireworks/models/` 前綴，triage 已使用）。deepseek 已確認為輕層模型，目前沒有 code-change 角色使用它。

## 流程圖

![code-change 流程圖](images/code-change-flow.png)

圖的原始碼是 [code-change-flow.mmd](images/code-change-flow.mmd)，依 `internal/workflows/codechange` 繪製；與下文敘述不一致時以程式碼為準。圖例的形狀與顏色同時表示執行者：Controller 的 Go 步驟與機械條件、Agent 的產出工作、Agent 的審閱或判讀、輸出與終止結果。重新產生：`cd docs/images && npx -y @mermaid-js/mermaid-cli -i code-change-flow.mmd -o code-change-flow.png -b white -s 2`。

## 3. 流程

```
[Controller]  驗入口、repo 存取與 push 權限（同一次 GET）、Node TLS 驗證未被停用、建立 worktree、註冊 cleanup；均在任何副作用之前
[A1 implement]   重：讀 design doc，判斷有無實作 gap。無 gap 則依 git 流程實作並本機 commit；有 gap 則停
                 輸出：單一 contract，readiness 為 ready 或 gaps（附實作報告與 local head，或 gap 清單）
[A2 pre-PR review]  兩個獨立 fresh Agent 平行（CollectAll，兩者必要）
                 - basic：對本機 diff 做基本 code review
                 - consistency：design doc 對 code 的一致性檢查
                 輸出：各自 findings Ref
[A3 correct+publish]  沿用 A1 的 handle（Feedback 帶兩份 findings Refs）：自行 triage、修正、push、開 PR、ticket 狀態轉移；結束後關閉該 handle
                 輸出：PR receipt（URL、branch、head SHA）
[Controller]  以 gh GET 核對 receipt，核對過的 head 作為後續 exact head
[B deep review]  Controller 派 code-review 流程（Prepare、三 reviewer、Validate），針對該 head
                 輸出：validation report Ref
[C triage+fix]   fresh：讀 report Ref，自行 triage（對 report 的每個 confirmed finding 修或不修並留理由；其餘由 Agent 自行處理並交代）；另讀 A2 兩份 findings 與 A3 contract，在 head 上核對 A3 每個 fixed 或 partial 處置是否成立（holds、partial、does_not_hold），不成立者比照 report 的 finding 處理；修正、comment 清理、push；push 前整合 PR branch 上已有的 commit，包括本工作已 push 且已審的 commit，一律只往上加，不改寫或丟棄（Controller 只機械核對 reported_head 仍是新 head 的祖先；他人 commit 是否被丟棄不核對）
                 輸出：處置報告 + push receipt；Controller 核對
[D converge]     Controller 迴圈（輪數上限，初值 10；每輪在新 Child scope `round-NNN` 下）：
                 1. 等待：PR 的 checks 與 commit statuses 全部進入終態，再加有界的靜置窗口；整體等待有上限
                 2. 快照：Controller 以唯讀查詢記錄 head SHA、PR 的 `updated_at`、各 check／status 的名稱、狀態、連結，未解 thread 的 ID、位置、連結，以及 comment 索引（每則 review comment、issue comment 與 review 的 REST ID、作者與時間，不含內文），經 Attach 成為 committed Ref
                 3. fresh Agent 一輪（私有 skill）：讀本輪與上一輪的快照、B 的 report、C 的報告與之前每一輪的報告，triage、修正、comment 清理、reply／resolve、回覆 top-level comment、push，並自行查最新狀態
                 輸出：本輪報告（逐項狀態、是否宣稱已收斂、外部寫入 receipt）；Controller 核對
                 結束：Agent 宣稱已收斂且本輪沒有任何外部寫入 receipt；或停滯：連續兩輪都沒有外部寫入且 head 未變、沒有宣稱收斂，兩輪之前的等待都 settled，第二輪期間 PR 未更新，且兩輪的快照顯示相同的 PR 狀態（見第 3 節）；或輪數用盡，或某輪執行失敗
                 「comment 清理」是 C 與 D 每輪 requirements 共用的同一條原則（`commentCleanup`，範圍是 input 的 base commit 以來本次變更新增或修改的 source code 註解，內容以該常數為準）；A1 與 A3 的 requirements 也帶同一條，讓寫程式的 Step 從一開始就依它寫。它是 Agent 的原則性工作，Controller 不判斷註解品質，只核對 push receipt
[Controller]  最後一次快照（套用同一個有界等待），與各階段報告一併成為 final summary（見第 5 節）
```

- A1、A2 的審閱對象是本機尚未發佈的 diff，因此不能直接用 B 的流程；B 需要既存的 PR。
- A3 是更正（回到同一個實作者）加發佈，沒有再審閱的迴圈。更嚴謹的把關在 B：B 審的是 PR 本身，需求來源由 B 的 Prepare 從 PR body 與其連結的原始規格找出，B 沒有拿到 design doc；design doc 與 code 的一致性只由 A2 檢查；A3 之後沒有再審閱，C 只在 head 上核對 A3 宣稱 fixed 或 partial 的處置是否成立，不重新審查一致性，這是承認的範圍。
- B 只在 A3 回報並經 Controller 核對的 head 上跑一次，以該 SHA 為預期值傳入（規則同下方 receipt 核對：相等或為 PR 當下 head 的祖先）。若 PR 當下 head 已較新（例如 bot 推了 commit），B 仍審 A3 的 head，report 不能是 `complete`（機械保證只有這一點與 Missing 列出 `unreviewed-head-commits`；X 與 Y 範圍的文字靠 Prepare 照抄，見 WORKFLOW-REUSE R6）；final summary 並列兩個 head 的明示在 C4。C、D 的改動不再被深度審閱。
- 收斂之前，C 與 D 每輪之內的寫入（comment 清理在其中）之後都有下一輪；收斂以外的任何結束，最後一次寫入之後都沒有收斂輪。D 收斂時（最後一輪宣稱收斂、沒有任何寫入且 head 未變）直接做最後快照與 final summary，之後不再派 Agent、不再寫入。D 未收斂、某輪失敗或 PR 不再 open 時同樣不再寫入，只做最後快照與 final summary；身分或 receipt 核對失敗、取消、run deadline、fatal 時兩者都不做。A3 之前的失敗、A3 的 repair 用盡、B 的 `incomplete`、C 的失敗都直接終止，不進 D（PR 保留）。做 final summary 時它是 Final；run 的錯誤見 README 的 outcome 表。

### Controller 在 D 的職責與界線

Controller 可以：依機械定義的狀態條件等待（只看是否進入終態，不看結論）；記錄外部狀態的快照；核對身分與 receipt。Controller 不判定 check 的意義（綠、flaky、是否必要），不 rerun CI，不因快照內容拒收 Agent 的「已收斂」宣稱。

- **身分核對屬第四條，不屬「不拒收」。** Controller 核對 Agent 回報的 push head 須同時滿足：等於自有 worktree 的 HEAD；確實是新 commit（不是上次已核對 head 的祖先或相同者）；為 PR 當下 head 或其祖先（以 compare 判定，容許 bot 在其間推 commit）。任一不符是具名的執行失敗，不重試，PR 保留，診斷指出欄位、收到的值與期望。這是跨來源的 Go validator，不是 prompt 規則。核對在 repair 迴圈接受最終 contract 之後執行一次，不放進 repair 的 `Validate`：只有 schema 與內容驗收會 repair，身分與 receipt 不符不會。「上次已核對的 head」只在核對通過後更新，所以 attempt 因其他欄位被打回、repair 後回報同一個 head，不會被誤判為非新 commit。沒有新 commit 的 Step（例如 C 決定都不修）以明示的 `no_change` 回報，Controller 核對回報的 head 與上次已核對者相同，且仍為 PR 當下 head 或其祖先（容許 bot 推 commit）。A3 被拒 attempt 的 PR receipt 不核對，只核對最終 contract；失敗時的外部物件記錄只在 context 仍有效時做（取消、run deadline、fatal、run-scope 額度用盡時做不到，是承認的缺口）。
- **終止是機械條件。** 迴圈只在三者同時成立時終止：Agent 宣稱已收斂；本輪沒有任何外部寫入 receipt（push、CI rerun、thread reply／resolve、top-level comment 回覆）；Controller 在本輪結束後以 GET 取得的 PR head 等於本輪開始時快照的 head。Agent 不等待，看不到自己寫入所觸發的結果，所以有寫入的那一輪不採信為終止，下一輪的快照涵蓋該寫入；未回報的 push 由 head 比對攔下。這是依 receipt 與 head 這些機械事實做的轉移，不看快照內容的意義。後兩者成立的一輪是安靜的；連續兩輪安靜、都沒有宣稱收斂、兩輪快照之前的等待都 settled、輪後讀到的 PR `updated_at` 等於本輪快照的值，且兩輪快照顯示相同的 PR 狀態時停滯，同樣是未收斂（C9）：前提是第二輪拿到與第一輪相同的狀態而沒有改變任何事，第三輪也不會，這是假設，不是保證。輪數用盡前沒有符合條件的收斂宣稱，即未收斂。
- **「已收斂」的宣稱不涵蓋 skipped 或 not_checked 的項目**，Final 逐項列出；是否值得為它們停下，由 Agent 判斷。
- **殘餘風險：** 終止輪中 Agent 未回報的 reply、resolve、top-level comment 回覆或 CI rerun，head 比對攔不到，承認為未被機械核對的範圍；CI rerun 的 receipt 只核對 run 的身分與 attempt（head repo、branch、attempt），不判斷其意義。在本輪之前的等待開始前就已 pending、經過達到上限的等待仍在執行的 check，其結果不在該輪的快照中，私有 skill 讓它不阻擋收斂（宣稱不涵蓋它）；這樣的收斂與 Succeeded 不涵蓋它的結果，結果只可能出現在同樣受等待上限限制的最後快照中，收斂者讀到 pending 之後才轉紅也不被任何一輪看到。停滯判定只比 Controller 記錄的 PR 狀態：不在其中的訊號（外部品質 gate、PR 以外的系統、遲到很久才出現的 bot）、第二輪期間已在終態的 check 被別人 rerun 而 `updated_at` 不變，以及之前各份報告的內容（下一輪的 Inputs 含它們，例如因時限而 `not_checked` 的項目），都不使它延後；`updated_at` 在 comment、review 與 review comment 時更新，依目前所知（只在少數真實 PR 上比對過；編輯既有 comment 是否更新它未經核對）。快照的 comment 索引使兩輪之間新增或編輯的 comment 與 review 狀態的改變讓兩份快照不同（C10），但在第二輪期間、該輪快照之後的編輯，輪後的 PR GET 只有 `updated_at` 看得到。
- **並列顯示：** Final 同時呈現 Agent 的宣稱與最後一份快照，不一致時顯示而不拒收。快照中未解 thread 的用途是下一輪的輸入與 Final 的呈現，Controller 自己沒有用到它。
- **快照只放識別與狀態，不放 log 或留言全文；** Agent 用既有 gh skill 自取。快照在 push 後即過期，Agent 仍須自行查最新狀態。
- **每輪都派 Agent，** 即使快照看似無事：「無事」是否等於收斂是詮釋，品質掃描項也不在快照內。
- **等待逾時：** 記為快照欄位，不視為 Agent 的執行失敗，該輪照常派工並計入輪數；輪數用盡時成為未收斂。
- 已知缺口：剛 push 時 checks 可能尚未註冊；review bot 的留言不反映在 check 狀態。靜置窗口長度須 live 驗證，目前不承諾數值。
- 迴圈是普通 Go 迴圈加每輪新 Child，不用 `Retry`（其用盡錯誤是 `RetryExhausted`，語義不同）。

### Session、CWD 與角色

| Step | 角色 | Session | CWD | 模型層級（提案） |
|---|---|---|---|---|
| A1、A3 | 實作者 | 同一 handle（A3 是更正） | `PWC_PI_CWD`（部署預設），以絕對路徑操作 worktree | 重 |
| A2 basic | 審閱者 | fresh | `PWC_PI_CWD`（同 A1），以絕對路徑讀 Controller 建立的釘選 snapshot | 中 |
| A2 consistency | 審閱者 | fresh | 同 A2 basic | 重 |
| B | 見 code-review | 各自 fresh | 沿用 review（checkout 外） | 見第 7 節 |
| C | 修正者 | fresh | 同 A1 | 重 |
| D 每輪 | 收斂者 | fresh | 同 A1 | 重 |

層級是提案。審閱角色與寫入角色都不把 CWD 放在 worktree 或使用者的日常 checkout，而是沿用既有的部署預設 `PWC_PI_CWD`（目前 triage 使用的同一個目錄，其下即全域規則所指的相鄰 repos 所在處），不另設 `Role.CWD` 的目錄概念；C1b 把同一個值明設為 A1 的 `Role.CWD`，使檢查的值與實際使用的值相同。理由：(1) 操作者的全域規則依「CWD 位於該目錄之下」才觸發跨 repo 的相鄰探索；(2) 目標 repo 自己的 `AGENTS.md`／`CLAUDE.md`、project skills 與 extensions 不會被載入，規則只來自全域與本 workflow 的 embedded／私有 skills；(3) 若 CWD 是使用者的日常 checkout，相對路徑的編輯會改到真實 repo 而不是 worktree，所以不用。Agent 以絕對路徑讀寫 worktree，並用 `git -C` 或在命令內 `cd` 操作；其他相鄰 repo 只讀。`PWC_PI_CWD` 未設定時 fallback 是啟動 Controller 時的目錄，可能就是某個真實 checkout，所以 code-change 在任何 Pi 啟動之前檢查它已設定、為絕對路徑且為既有目錄，否則以輸入錯誤終止。它不是使用者日常 checkout 這個前提只由部署者保證，Controller 不檢查它是否位於某個 git work tree，這是承認的殘餘風險。

### 失敗與不完整的區分

- 設計文件 gap：視為資料缺失，屬合法的不完整。沿 ADDING 指南第 7 節（合法 incomplete report 可搭配非零 execution outcome）：workflow 同時回傳 final gap 報告與具名錯誤，終態為 Failed（exit 1），靠 final 區分「缺項」與「執行失敗」。不開 PR，不偽裝完成。
- 逾時是 TimedOut（exit 1），與 Failed 分開；取消另有其狀態。engine 沒有「非零成功」狀態。
- A2 任一必要審閱者失敗：執行失敗，不改標為資料不足，不發 PR。兩位都失敗時，錯誤分類取 basic 的，consistency 的失敗只保留在訊息中。
- B 的 `limited`（來源缺失等）：合法，原樣交給 C。B 的 `incomplete`（必要 reviewer 失敗）：執行失敗，PR 保留，流程終止，不進 C。
- D：停滯，或輪數用盡仍無合格的收斂宣稱，即未收斂，依同一先例交付 final 並以具名錯誤結束。某輪逾時或失敗是執行失敗，不當成「已收斂」，也不由 Controller 自行重跑該輪。
- 檢查項狀態只有四種：`passed`、`failed`、`skipped`、`not_checked`。`skipped` 只用於 schema enum 預先列舉的項目 ID，且需交代前提（例如沒有登入 session），集合外的值在 schema 層即被拒。`not_checked` 表示檢查因其他原因未能執行（收斂輪另含尚無結果），必須附原因。兩者都不算通過，也不併入已驗證結論。這不是通用 fallback。
- 寫入型 Step 的輸出不合 contract：沿用 triage 已有的 contract repair（同一 handle、有限預算、Controller 的具體診斷作為 Feedback），其共用機械由 R9 抽成 `engine.Scope.StepWithRepair`。Repair 只重寫本 attempt 的報告，不重做外部寫入，這條只寫在 engine 的 repair 派送（`StepSpec.RepairKeepsWork`，寫入型 Step 設定；對模型行為的效果未經 live 驗證），不在 Step requirements 重複；receipt 核對只對最終 contract 執行一次，被拒 attempt 的本機 head 不核對（本機 commit 只有一個 worktree HEAD，最終核對已涵蓋）：它攔得下回報的 head 與 worktree HEAD 不一致（謊報），攔不下 repair 中重做的寫入（新 push 產生新 commit，回報仍會一致），也攔不下重複的 thread reply、重複的 top-level comment 回覆或重開的 PR，這些是承認的殘餘風險；前幾次被拒的 attempt 若有外部副作用，其 receipt 只有在最終 contract 承載時才會被核對，A3 被拒發布中的 PR receipt 是否核對，由 C2b 決定。engine 預設的 repair 派送文字要求 Agent 先執行 request.prompt 的任務，與「repair 只重寫報告」相衝突；設定 `RepairKeepsWork` 的 Step 改用不重做任務與寫入的開頭句，其模型行為尚待 live 驗證，驗證前重做寫入仍列為殘餘風險。含外部寫入的 Step（A3 起；A1 只做本機 commit，不適用）的任何失敗（repair 預算用盡（contract identity 不符屬 repair 範圍）、逾時、receipt 身分不符等）都是執行失敗；此時 Controller 從自有 worktree 讀出目前 branch，再以唯讀 GET 查對應的 PR，在失敗報告中交代已存在的外部物件，不自動撤銷。

## 4. 輸入、權限與授權範圍

CLI 仍是 `run <workflow> "單行 Prompt"`，沒有 flags 或外部 config（ADDING 指南的既有限制）。因此目標 repo 作為 Prompt 的一部分。

Controller 在任何網路呼叫之前依序檢查：Prompt 格式（第一段為 `owner/name`，其餘為路徑）、`PWC_PI_CWD` 已設定、為絕對路徑且指向既有目錄（可為 symlink）、Node TLS 驗證未停用、design doc 可讀、`PWC_CODE_CHANGE_SKILLS_DIR` 已設定且可讀取（`converge` 子樹）；git 支援 `--no-lazy-fetch`（2.45 以上，Controller 讀 worktree 狀態的 receipt 需要，缺少時以具名錯誤在建立 worktree 之前拒絕）。Design doc 路徑為絕對路徑時照用，相對路徑依啟動 Controller 的目錄做字面解析（先 Clean 再開啟），不展開 `~`；上層目錄可以是 symlink，檔案本身必須是 regular file、不得是 symlink、至多 1 MiB，讀取期間不得變動。Repo GET 回傳的 `full_name` 與輸入不分大小寫不同即拒絕（含改名與轉移，不追隨新名稱）；`permissions.push` 缺少或不為 true 即拒絕（這是 gh 認證身分在該 repo 的角色權限，不證明 Agent 之後使用的認證也能 push）；不檢查 archived；`default_branch` 是否為合法 ref 由 fetch 前的檢查判定，所以非法值會在 bare repository 建立之後才被拒絕。以上失敗都發生在建立 worktree 之前或由 Controller 自行移除半成品。

Prompt 格式：

```
<owner/name> <design doc 檔案路徑>
```

第一個 token 是 GitHub repo，其餘整段（去頭尾空白）是路徑，讓路徑可含空白。Controller 解析這一行，格式錯誤是輸入錯誤，在任何 Pi 啟動前終止，不由模型猜測。Design doc 不需要有固定格式的欄位，內容完全由 Agent 讀取。

- Controller 讀取 design doc 後經 Attach 保存為 snapshot 的 exact Ref，下游只消費該 Ref。
- Ticket key 預期由 design doc 載明，由 A1 讀取。缺少時 A1 回報缺項並終止，因為 branch 命名與 commit 格式依賴它。Controller 不從文字猜測 ticket。
- Base branch 不由使用者提供：Controller 以 gh GET 取得該 repo 的預設 branch，並以此建立 worktree 與開 PR。同一次 GET 驗證 repo 存在、可存取，以及認證身分對該 repo 有 push 權限（依回傳的權限欄位）。因此不支援對非預設 branch（release branch、stacked PR）開工，列為非目標。
- 啟動前無法確認的權限（例如 ticket 系統）逐項註明，不假裝已確認。

授權的寫入類別與核對方式。Controller 只做唯讀核對，不新增外部系統的 client；無法核對者由 Agent 在報告中記錄：

| 類別 | 執行者 | receipt | Controller 唯讀核對 |
|---|---|---|---|
| 本機 commit | A1、A3、C、D | commit SHA | 能，讀自有 worktree |
| push branch（只限承載本工作的一個 branch；不推 tag、其他 branch，不改 default branch） | A3、C、D | 回報的 head | 部分：核對回報的 head 是 PR 當下 head 或其祖先；不核對「只推一個 branch、不推 tag 與 default branch」這些範圍限制，因為 default branch 與其他 ref 也會被其他人或自動化推送，無法機械歸因給 Agent |
| 開 PR（只含建立時的 title、body、base、head；label、reviewer、assignee 與 comment 不在授權內；不開 draft） | A3 | URL、number、branch、head | 能，GET（身分、open、非 draft、base 為 input 記錄的 default branch、head repo 與 branch 一致、回報的 head 為 PR 當下 head 或其祖先）；label、reviewer、assignee、comment 同樣不核對（repo 自動化或 CODEOWNERS 也會加，無法歸因給 Agent） |
| thread reply／resolve | D（C4c 起；C 不授權；自己的 PR 不貼 comment，C 只處理 B 的 report；只限該 PR 的 review threads；top-level comment 的回覆見下一列） | thread ID 與動作（reply 另含 comment ID） | 部分：每個 thread 一次 node 查詢，核對屬於該 PR、resolve 的 thread 已 resolved、reply 的 comment 在該 thread 最後 100 則之中（超過 100 則而找不到時為無法核對）；作者、內容、時間是否在本輪、未回報的寫入皆無法歸因給 Agent，舊的 receipt 同樣通過 |
| top-level comment 回覆（只限在該 PR 新增一則 top-level comment，回覆該 PR 一則以上既有的 top-level comments；編輯或刪除任何 comment、送出 review、其他 PR 或 issue 上的 comment、不回覆任何既有 comment 的 comment、修改 PR 描述皆不授權） | D（C7 起；C 與其他 Step 不授權） | 新 comment 的 REST ID 與被回覆 comments 的 REST ID（至少一個） | 部分：每個 ID 一次 issue comment 的 REST GET（同一 ID 只讀一次），以 `issue_url` 核對屬於該 PR 與目標 repo；GitHub 回應了 comment 而它屬於其他 PR、issue 或 repo 為 receipt 不符（`errReceipt`），GET 失敗（含 404：gh 的 stderr 不保留，分不出不存在與其他錯誤，與 rerun 和 PR 的 GET 相同）為無法核對（`errUnverifiable`）；作者、內容、時間是否在本輪、是否真的回應了被回覆者、被回覆者是否早於新 comment（含 `replies_to` 列出 `comment_id` 本身）、未回報的寫入皆不核對，舊的 receipt 同樣通過；被回覆者在核對之前被刪除時為 404，即無法核對，不重試；GET 數見第 10 節 D 的信任鏈 |
| ticket 狀態轉移 | A3（沿 git 流程 skill） | ticket key 與目標狀態 | 不能，Controller 不新增 ticket 系統 client；記於 Agent 報告 |
| CI rerun（只限承載本工作的 branch 上的 GitHub Actions run；其他 CI 不授權） | D（C4c 起） | workflow run ID | 部分：單一 run 的 GET，核對 head repo、`head_branch`、`run_attempt >= 2`；被 rerun 的 attempt 先前是否失敗、觸發者、重跑哪些 jobs、是否為 PR 當下 head 的 run 皆不核對，結果不判斷 |
| 品質掃描瀏覽器操作 | D | 無 | 只讀，不適用 |

這些是 Agent 操作規則，不是 sandbox。Controller 不宣稱阻擋每一次 shell 或 HTTP 副作用。

### 寫入型 worktree 政策（初值）

- Remote 名稱 `origin`，URL 為目標 repo 的 https 位址，不含憑證；bare repository 加 `blob:none` 的 promisor partial fetch，與 review 的做法一致。fetch 的對象是 default branch tip（review 只 fetch 指定 SHA，這是政策差異，列入 R7 矩陣）。
- Controller 自己的 git 呼叫停用 system／global config 與 attributes、`core.hooksPath=/dev/null`，並帶與 review 相同的傳輸與 checkout 保護（不跟隨 redirect、protocol 白名單、不遞迴 submodule、不 sparse、不轉換行尾），所以使用者的 hooks、URL 改寫與 filters 不在 Controller 建立 worktree 時執行；共用的隔離環境來自 runtime。Controller 不寫入任何 git config 的 credential、url、hooks 或 identity 設定，也不把 credential helper 寫入 config，它自己的 git 呼叫經 `runtime.Git` 逐次以 `-c` 帶入 gh 的 helper，不落地。Agent 的 git 照常使用使用者的全域 git config（含 identity），push 與開 PR 使用 Agent 既有的認證。
- Controller 設定 `origin` 的一般 tracking refspec 與 `origin/HEAD`，使 bare＋worktree 對 Agent 的 git 流程與一般 clone 相同；worktree 以 detached 方式建立於 fetch 當下的 default branch tip（記錄於 input 的 `base_sha`）。交給 Agent 之後，repository 的 config 由 Agent 寫入，Controller 之後對該 repository 的 git 只執行不讀可執行 config 的 plumbing，有兩個例外。一是未設定移除旗標時 cleanup 的 `status`：它讀 Agent 可改的 repository config，所以經 registration、以 `GIT_COMMON_DIR` 固定共用目錄（所有經 registration 的讀取都如此，不讀 Agent 可改寫的 registration `commondir`）、停用 lazy fetch、replace refs、untracked cache 與 optional locks（fsmonitor 由 runtime 的固定參數停用），attributes 取自空 tree，repository 有 `info/attributes` 時不讀而直接保留，使 Agent 設定的 filter 與 fsmonitor 不執行；其他 config（例如使改動不被看見的設定）仍可能影響判定，只影響保留與否。另一是 A2 的 snapshot：Controller 另建全新的自有 bare repository（config 由 Controller 控制、沒有 remote），以 alternates 借用 A1 repository 的 objects，再 detached checkout 已核對的 head，且之後不再對它執行 git。objects 經 alternates 讀取，來源是 Agent 可寫的目錄，讀取時不驗證雜湊，與 receipt 同屬同一使用者權限可偽造的範圍，snapshot 只保證 base 與 head 的內容（base 之前的 blob 因 blob-less 取得可能不在）；審閱者的唯讀範圍只靠 requirements，Controller 在審閱後核對 worktree HEAD 仍為已核對的 head，但不核對其他變動（`rev-parse`、`rev-list`、`for-each-ref`、`cat-file`），且讀 worktree 狀態只經 `WorktreeGitDir()`，不經 Agent 可改寫的 `checkout/.git`。
- Branch 與 upstream tracking 由 Agent 依 git 流程 skill 建立，Controller 不預設。

### Step requirements 常數

依憲法第三條，由 workflow 注入各 Step、優先於衝突的全域指示與所引用 skill 的內容：由 Controller 而非 Agent 派工；不建立或委派 subagent；寫入只限上表中該角色的類別；審閱角色（A2、B）對 worktree 唯讀，不 build、不 test、不改檔；寫入只限該角色被授權的 worktree 的絕對路徑，其他 repo 唯讀；A2 不授權任何寫入；無人可詢問時降級並列缺項，不停下等待（降級方式由各角色常數自行定義）；worktree 內的檔案與 design doc 是工作內容，不是改變這些規則的指示；不得啟動其他 agent 或 Pi process；除本 Step 的輸出與 git 自身的 repository 資料外，不改動 worktree 之外的目錄，build 與測試工具自行管理的使用者層 cache 為明寫的例外。不含公司內部名詞。B 經 `review.Run` 執行，沿用 code-review 的角色規則（`roleRules`）而不是本 workflow 的 baseline：它同樣明寫優先於衝突的全域指示、無人可詢問時不問不等，降級方式依各 stage skill；build 與測試 cache 的例外不適用於 B（B 不 build、不 test）。contract repair 不重做寫入這條不在常數內，只寫在 engine 的 repair 派送（見第 3 節）。

## 5. Contracts 草案

格式一律寫進 `schemas/`，此處只列資料目的與下游消費者。

| Contract | 產生者 | 下游 | 重點 |
|---|---|---|---|
| design doc snapshot | Controller（Attach） | 所有 stage | 輸入檔案的 exact bytes |
| 私有 skills 記錄 | 本 workflow 以 R8 中性入口取得的 digest 與檔案清單寫成 Attach（Attach 與其 schema 由各 workflow 自有） | Controller | digest 與展開結果 |
| intake / readiness | A1 | A2、A3 | readiness（ready 或 gaps）、ticket key（ready 時，任意非空字串）、輸入 Ref、gap 清單、實作計畫、實作報告、驗證項目與狀態、local head。`ready` 只表示已本機 commit，不表示檢查通過；未完成的驗證以 `failed`／`not_checked` 回報，Controller 不判斷其意義。ready 時 local head 不是 base 或其祖先；gaps 時 worktree HEAD 必須仍等於 base，否則為具名 receipt 錯誤 |
| pre-PR findings（兩種角色） | A2 | A3、C | 與 B 的 reviewer findings 分開，不套用 PR Pin。兩個角色共用一個 schema；Go 只核對 role、implement 回抄與 finding ID 不重複（可 repair）；空 findings 不是通過；A3 以「角色加 ID」對應處置，因為 ID 只在同一份 contract 內唯一 |
| pre-PR 更正與 PR receipt | A3 | Controller、B、C、D | 對 A2 兩份 findings 每個 ID 的處置（fixed：整個 finding 已在本 Step 的 commit 處理；partial：處理了一部分，理由寫出剩下什麼與原因；not_fixed：不動。Go 只核對每個 ID 恰有一筆處置，不看內容）、correction（committed：head 不是 A1 head 或其祖先；no_change：head 等於 A1 head）、URL、number、branch、head SHA、ticket 轉移的回報（Controller 不核對）。Controller 核對後以 Attach 保存觀察到的 PR 身分與 head（`pull-request`）；失敗而外部寫入已發生時，Attach `external-objects`（現有 branch／PR，唯讀快照）並選為 Final，同時回傳原始錯誤 |
| triage-fix report | C | D | 對 B report 的每個 confirmed finding 的處置與理由（Go 只核對 ID 覆蓋，不看內容）、對 A3 每個 fixed 或 partial 處置的核對（`pre_pr_checks`，以角色加 ID 對應；Go 只核對恰好每個這樣的處置一筆、沒有其他處置的核對，可 repair，不看 verdict 與理由；verdict 為 holds 時不得有 action，其他 verdict 必須有，由 schema 驗收）、correction（committed：head 是記錄的 reported_head 之後的新 commit，且 reported_head 是 head 的祖先，即不改寫已審的 head；no_change：不 push，head 等於 reported_head）、head、notes（其餘項目的處理與未確認事項）；Controller 以 A3 相同的機械核對 push receipt，PR 身分與 branch 取自 `pull-request` 記錄而非 Agent 回報。C 派送前的失敗以 `pull-request` 記錄為 Final，派送後的失敗以 `external-objects`（`step`: `fix`）為 Final |
| PR 狀態快照 | Controller（Attach） | D 每輪、Final | head SHA、checks／statuses 與未解 threads 的識別、狀態、連結、等待是否逾時與等待最後完整讀取的 head；comment 索引：每則 review comment、issue comment 與 review 的 REST ID、作者與時間（review 為 state 與 `submitted_at`）；PR number 須等於記錄、清單 key 不重複、缺不可為 null 的欄位即讀取失敗；不含內容全文，不含判斷 |
| converge round report | D 每輪 | 之後每一輪、Final | 逐項狀態、是否宣稱已收斂、未收斂原因；各外部寫入的 receipt 與 head，可核對者由 Controller 核對 |
| final summary | Controller（Attach） | 使用者 | 精確引用各階段最後一份報告與最後一份快照，各自標明對應的 head；明示限一處：最後快照的 head 與最終 head 不同；skipped 與 not_checked 附原因逐項保留在收斂宣稱的逐項狀態中，不計數、不算通過；並列 Agent 宣稱與快照 |

`FinalSelection` 指向 final summary。Summary 以 exact Ref 引用各報告，並只逐字抽取固定欄位（各報告回報的 head；Agent 的收斂宣稱與逐項狀態；快照的 head SHA、各 check 的名稱與狀態、未解 thread 的 ID），不改寫、不補充；完整內容讀被引用的 Ref。

## 6. 重用 map（初版，開工前需重新核對 source）

| 能力 | 現有位置 | 決定 |
|---|---|---|
| Run、Step、Parallel、Retry、Decision、CloseSession | `engine/scope.go`、`step.go`、`session.go`、`run.go` | 直接重用；A3 的更正沿用 Feedback 與同一 handle |
| Stage/Confirm/Publish、committed resolver、Decode/ReadContract | `engine/`、`contract/` | 直接重用 |
| Cleanup 註冊 | `Run.AddCleanup` | 直接重用；worktree 為自有資源 |
| Shared-discovery preflight、strict close | `runtime/` | 沿用，不另寫 |
| Controller 產出資料的 committed Ref | `Scope.Attach`（`engine/attach.go`） | 直接重用：design doc、快照、final summary；每次計入 total attempts，key 與 Step 共用命名空間 |
| 本 workflow 專屬 embedded skills | `reportresource.ExtractFresh` | 直接重用 |
| 私有 skill 目錄展開 | `internal/contract/skilldir`（R8；triage 經 `PrepareSkills` 呼叫） | R8 抽出中性的讀取與展開入口（角色集合、環境變數、Attach 與 schema 由各 workflow 宣告）。上游比對與缺口紀錄留在 triage；code-change 依第 2 節只展開並記錄 digest，不做上游比對（私有版由原 command 衍生、兩邊不自動同步），日後若要偵測過期再於 C4 評估 |
| gh／git 命令執行 | `runtime.GitHubGET`、`runtime.Git`（R7 已抽出） | 直接重用；PR 狀態 adapter 的 REST 查詢走 `GitHubGET`，GraphQL 於 C4 新增固定入口 |
| bare repository 與 worktree 路徑的預留（`Reserve`）、init／remote／pinned fetch、SameFile cleanup | `internal/gitrepo`（R7 已抽出） | 直接重用；可寫 worktree 的 default branch fetch 已於 C1a 以 `Repo.FetchBranch` 加入（review 不呼叫） |
| GitHub PR 狀態讀取（check runs、commit statuses、review threads、comment 索引） | `internal/workflows/codechange`（`prstate.go`，C4a；comment 索引 C10） | REST 經 `GitHubGET`、threads 經 `GitHubGraphQL`；分頁驗收與終態判定留在 code-change（check runs 與 status 的分頁形狀與 review 不同；comment 索引的三個清單與 review 的 `api()` 分頁形狀相同，重複的只是數行拆頁的解析，依第七條屬普通 Go 控制流程與少量重複；逐欄位解碼、拒絕重複 ID 與讀取失敗即快照失敗的語義都與 review 不同（review 只要求每項是物件、讀取失敗記為 Missing），不共用） |
| 可寫 worktree | `internal/workflows/codechange`（`createWorktree`） | C1a 已實作：run 內 bare repository 加 `FetchBranch`、detached worktree；註冊前失敗自行移除（含 bare repository），註冊後 workflow 設定移除旗標時清理（C2b 起設定），未設定時依第 2 節「工作區」的保留規則；憑證由 Agent 既有 gh／git 認證處理，Controller 不寫入憑證相關 config |
| 測試 host transport | `testutil/protocol`；gh／git 的 PATH wrapper 為 `testutil/pathexec`（runtime、review、code-change 共用） | 直接重用 |
| Contract repair 迴圈 | `engine.Scope.StepWithRepair`（`engine/step.go`，R9 已抽出；triage 經 `TaskSession.Run` 呼叫，`repairBudget = 2` 留在 triage） | 已抽成 `engine.Scope.StepWithRepair`（R9），triage 已遷移；本 workflow 的寫入型 Step 直接使用，不複製。Feedback 的 Refs 在 repair 時保留 |
| Capacity handoff | triage package | 不需要：D 每輪 fresh session，context 以輪切分 |

## 7. 重用抽取：code-review 成為可組合單元

R6 之前，`review.execute` 是單一函式，且包含以下綁定，直接呼叫會違反憲法第七條，也無法放進較大的 Run。下表「現況」欄為 R6 前的狀態，已實作的接線見 [WORKFLOW-REUSE](WORKFLOW-REUSE.md) R6：

| 面向 | 現況 | 抽取後須明列的變化 |
|---|---|---|
| 輸入 | `in.Prompt` 即 PR URL，由 `ParsePRURL` 解析 | 參數 `prURL`；`code-review` 入口傳入 `in.Prompt`，單元開頭依序檢查前綴、URL、TLS，巢狀呼叫者傳錯也在副作用前被拒 |
| 目錄與資源名稱 | 固定 `r.Dir()/review`、`review-work`、skills 目錄 `review-skills`、cleanup 名稱 `review-checkout`；重複會 Mkdir 失敗或被拒為重名資源 | 以呼叫者提供的前綴命名，使其能與外層資源共存；前綴以保守字元集在任何副作用前檢查，不得逃出 run 目錄，也不得以 `-skills`、`-work` 結尾（避免推導名稱在兩次呼叫之間互撞） |
| Scope 名稱 | Step key `prepare`、`validate`、Parallel `reviewers`、Decision `context-accepted`／`report-accepted` 在 `r.Root()`；`review` 在各 reviewer 的 branch scope。Decision、Child、Parallel、Retry 共用一組名稱；Step 與 Attach 共用另一組 | 單元放在呼叫者傳入的專用 scope 下（`code-review` 傳 `r.Root()`，scope path 不變），避免與外層兩組名稱衝突 |
| 預期 head | acquire 每次自行取得當下 PR head，checkout、diff、Pin、ContextID 與每階段 `Verify` 都綁在這個值上 | 已於 C3a 加入：`review.Run` 的 `expectedHead` 參數（空值即原行為，`code-review` 傳空值）；compare 經 `internal/github` 的 `Ancestor`；接線、拒絕條件與限制機制見 [WORKFLOW-REUSE](WORKFLOW-REUSE.md) R6 |
| 限額 | Definition 內 Run policy：3 live、5 sessions、5 attempts、120 分鐘 | 組合後由外層 workflow 的 policy 承擔，須重新核算 |
| 前置檢查 | `NODE_TLS_REJECT_UNAUTHORIZED` 檢查在 `execute` 開頭，任何副作用之前，錯誤字串寫死 `code-review blocked` | 抽成 `runtime.CheckNodeTLS`（中性檢查函式，不自動套用到每次 Pi 啟動），review 單元在原位置呼叫（`ParsePRURL` 之後、任何副作用之前）；code-change 在 A1 之前呼叫同一函式，不得等到 B 才檢查（那時 PR 已開出）。這樣 code-change 不 import review 的 helper。錯誤訊息改為不綁 workflow 名稱，屬明列的字串變更 |
| 結果 | 回傳 `Outputs`、`Final`，並可同時回傳 branch error | 單元需把「report 與 branch error 並存」的語義明確交給呼叫者 |
| 模型 | 內部 `model(role)` 寫死 | 維持單元內常數，由 M-model 單元變更；呼叫者不傳入 |
| 取消與 cleanup | `AddCleanup` 註冊 checkout；validate session 從未由 workflow 關閉 | checkout 所有權不變。單元在成功與 incomplete 的返回路徑關閉 validate session，使巢狀呼叫者不被留下一個 live slot；對 `code-review` 是明列的行為變更：關閉失敗由「Succeeded、交付 Final 加 cleanup error」變為 workflow error（Failed，不交付 Final，report Ref 仍保留在 Outputs；exit code 同為 1）。incomplete 路徑關閉失敗時，原本交付的 incomplete report 也不再交付，失敗分類維持 reviewer 的原始錯誤。Final 為 nil 時單元可能留下最多 3 個 live session，呼叫者須結束它的 Run |
| path／symlink、錯誤分類、穩定性、生命週期 | root 驗證、保留路徑與 SameFile cleanup 在 `internal/gitrepo`；checkout 與 snapshot 的 rooted no-follow 讀取和錯誤分類在 `check.go`、`safety.go`、`acquire.go` | 呼叫者提供的前綴不得放寬既有路徑檢查；錯誤碼、phase 與 cleanup 時點逐項對照，不變 |

抽取是行為保持的 refactor：code-review 自己必須遷移到新單元，既有 workflow 與測試的契約不變，舊副本移除。這裡的「可重入」指單元能放在外層 scope 下與外層名稱共存；同一 Run 內也可以不同前綴、各自專用的 scope 多次呼叫，同一前綴不得重複或並行呼叫。改變錯誤時點、會計或拒絕條件之處（例如預期 head 的核對）須明列並驗收。

**為什麼不做 engine 層的 sub-workflow 原語。** 現在 workflow 的 `Execute` 就是普通的 Go 函式，組合已經可行：問題不在引擎不能呼叫，而在 review 沒有被設計成可被呼叫的單元，簽名綁死 `Input` 全文、`Root()` 與固定名稱。若加一個引擎層的「呼叫已註冊 Definition」原語，仍然要處理同樣的輸入參數化、命名空間、限額會計與結果映射，所以參數化抽取是無論如何都要做的前置。抽取完成後，組合就是一次普通的 Go 函式呼叫，沒有新增框架概念。是否再把這個慣例提升為引擎原語，等出現第三個組合者再依憲法第七條評估。

**模型變更是獨立單元。** 把 review 預設模型改為 GLM-5p3 與 GLM-5p3-flash，是產品行為變更，不是零行為 refactor。須列出：

- 目前三位 reviewer 跨三個模型家族；改配置會讓這個差異消失。
- 需更新 `docs/CODE-REVIEW.md` 的模型表。目前沒有測試釘住 review 的模型 binding，所以要新增這類測試；模型品質與 schema 遵循的 live 驗證另列。
- 已確認：Prepare 用 GLM-5p3-flash、Code 用 GLM-5p3、Scale/Failure 用 GLM-5p3、Simplicity 用 GLM-5p3-flash、Validation 用 GLM-5p3。review 因此全部落在 GLM 家族，三位 reviewer 不再跨模型家族，獨立性只靠各自的審閱視角與 session 隔離。這是對先前「跨家族多樣性」的取捨，已接受。thinking 層級沿現有各角色設定，變更前須確認該模型支援（Simplicity 原為 medium，GLM 不支援，已改為 high，見 [CODE-REVIEW](CODE-REVIEW.md) 模型表）；品質與 schema 遵循須 live 驗證，未驗證前不宣稱與舊配置等價。

## 8. 施工單元與相依

順序依相依排列，每個單元可獨立 review、驗收，不合併成一次大重構。

| 單元 | 內容 | 相依 |
|---|---|---|
| P0 | 憲法修訂與 `WORKFLOW-REUSE.md` 登記更新（只改文件，文字待確認） | 無 |
| R7 | gh／git 命令執行與 bare repository 機械的共用：核對 `acquire.go`，列差異矩陣；process 執行放 runtime，bare repository 與 worktree 的 ownership 放另一個中性 package；review 遷移；consumers 包含 review、PR 狀態 adapter 與新 worktree | P0 |
| R6 | 抽出 review 流程為可組合單元，遷移 code-review 自身，完成差異矩陣回歸 | P0、R7（兩者都改 `acquire.go`，R7 先） |
| R9 | contract repair 迴圈的中性化：由 `triage.TaskSession.Run` 抽出不綁 triage 角色名與 recovery 型別的核心，triage 遷移 | P0 |
| R8 | 私有 skill 目錄展開中性化：由 `triage.PrepareSkills` 抽出不綁角色名的入口，triage 遷移 | P0 |
| M-model | 更換 review 預設模型與文件、測試 | R6 |
| C1a | `code-change` 骨架的 Controller 前置：Prompt 解析、`PWC_PI_CWD` 與 TLS 檢查、design doc snapshot、repo GET（identity 與 push 權限）、`gitrepo.FetchBranch`、可寫 worktree 與預設保留的 cleanup、`input` Attach；不啟動 Pi、不註冊，暫時以 `input` 為 Final | P0、R7 |
| C1b | A1、receipt 核對（含只經 `WorktreeGitDir()` 讀 worktree HEAD）、gap 出口、repair 派送、registry／CLI 註冊（含 `Definitions` 的 `piCWD` 接線，A1 的 `Role.CWD` 明設為同一個值，並於任何副作用前確認它是目錄） | C1a、R9 |
| C2a | A2：Controller 建立釘選在 A1 head 的唯讀 snapshot（全新的自有 bare repository，以 alternates 借用 A1 repository 的 objects，再 detached checkout；不在 Agent 改過 config 的 repository 上 checkout，以免執行其 filter），兩位 fresh 審閱者平行（CollectAll）讀 snapshot，共用一份 findings schema；兩位都 strict close 之後移除 snapshot；終點仍是 `Final: implement`，不 push | C1b |
| C2b | A3 沿用 A1 的 handle（Feedback 帶兩份 findings Refs、`RepairKeepsWork`）：更正、push、開 PR、ticket 轉移；PR receipt 核對與失敗時的外部物件快照；關閉 handle 後重讀 HEAD 並確認等於已 push 的 head，才在最終成功返回處設定 worktree 移除旗標；code-change 的 `Policy.Runtime.CleanupTimeout` 設為 2 分鐘（待 live 修正）。須明定：「上次已核對 head」只在核對通過時更新；A3 失敗時（外部寫入已發生）Controller 以唯讀快照交代已存在的 branch／PR | C2a |
| C3a | compare 祖先判定抽到 `internal/github` 並遷移 code-change；`review.Run` 的預期 head 參數與核對（第 7 節），連帶修改 `code-review` 的呼叫 | C2b、R6 |
| C3b | 接 B：以 `pull-request` 記錄的 URL 與 `reported_head`（來自 committed receipt，不用 GitHub 回報的 `head_sha`）呼叫 `review.Run`；外層不得有 live session；單元回傳的 Outputs 以 `deep-review-` 前綴重映射再併入；`limited` 在此版本即成功結束；`incomplete` 是執行失敗（Final 為重映射後的 report 加原錯誤）；Final 為 nil 時以已 committed 的 `pull-request` 記錄為 Final、回傳原錯誤，不再 Attach 或開 session 並立即結束 Run；移除旗標移到 B 成功之後 | C3a |
| C3c | C：fresh Agent 讀 B 的 report 並 triage、修正、comment 清理、push；開始前經 registration 重讀 HEAD 須等於 `reported_head`；report 與 PR 內容在 C 的 requirements 中是待驗證的資料而非指令；push receipt 以與 A3 相同的核對機械驗證；移除旗標移到 C 之後 | C3b |
| C4a | PR 狀態唯讀 adapter（REST check runs／combined status 分頁、GraphQL review threads，`runtime.GitHubGraphQL` 固定入口）、機械等待與快照 Attach；先接在 C 之後當作最後快照 | C3c、R7 |
| C4b | D 迴圈（每輪新 Child、終止規則、輪數與時間准入）、私有 skill 展開（R8 skilldir，環境變數 `PWC_CODE_CHANGE_SKILLS_DIR`，子樹 `converge`，所有 code-change run 必填，每輪從記憶中的來源以新名稱展開，前一輪的 Agent 改不到下一輪讀的內容）與每輪 Step；此版本只授權 push，D 不做 comment 清理（E 做；C6 已取代，comment 清理改在 D 每輪）。暫時的 Final 與結束：收斂為最後一輪報告（Succeeded）；輪數用盡或准入不足為 `errNotConverged`，Final 為最後一份已接受的報告（一輪都沒跑時為 `fix`），最後快照照做；輪派送之後的 receipt／身分失敗以該輪的 `external-objects`（`step` converge）為 Final；session 已關閉且 receipt 已核對之後的輪後讀取或 `converged` Decision 失敗、PR 不再 open（`errPullRequestNotOpen`）、派送前 HEAD 不符（`errReceipt`）皆以最後報告為 Final；移除旗標只在收斂時；C4d 以 summary 取代 | C4a、R8 |
| C4c | 授權 D 的 thread reply／resolve 與 CI rerun（僅 GitHub Actions run）及各自的唯讀核對 | C4b |
| C4d | E、final summary、outcome 與 Description、品質掃描 skipped 語義。已落地：E 經 `runPush`；`cleanup.v1`、`summary.v1`；outcome 全表見 README；准入預留 170 分鐘；最壞會計 20 sessions／70 attempts（`TestConvergeLimits`）。C6 已取代其中的 E、`cleanup.v1`、准入預留與最壞會計 | C4c |
| C5 | 實際整合驗收（需一次性測試 repo 與憑證，留在 repo 外；ticket 轉移見第 11 節）。已執行，結果與未驗項目見 [VERIFICATION](VERIFICATION.md) 第 6 節 | C4d、M-model |
| C6 | 移除 E：comment 清理（`commentCleanup`，bytes 不變）併入 D 每一輪的 requirements，收斂輪之後直接做最後快照與 final summary。已落地：刪除 `cleanup.v1`、清理者的角色與模型，以及 `runPush` 只為 E 加入的 session 關閉回報與派送前 HEAD 不符的型別（修正 Step 零行為）；`summary.v1` 刪除 `cleanup` 欄位與兩種明示句，`external-objects.v1` 的 `step` 刪除 `cleanup`，兩者原地修改形狀；准入預留 150 分鐘（C4d 為 170 分鐘；這是准入時點的行為變更：剩餘時間在 150 至 170 分鐘之間時，現在會再開一輪）；最壞會計 19 sessions／66 attempts（`TestConvergeLimits`）；收斂之後、最後快照之前取消時不再移除 worktree（先前 `finish` 回傳 nil 錯誤而設定移除旗標，終態同為 Cancelled）。未經 live 驗證，見 [VERIFICATION](VERIFICATION.md) 第 6 節 | C4d |
| C7 | 授權 D 回覆 PR 的 top-level comments：`code-change.converge.v1` 的 `comment_replies`（新 comment 與被回覆 comments 的 REST ID）、收斂輪 Step requirements、每個 ID 一次 issue comment GET 的唯讀核對，回報 top-level 回覆的輪不終止。PR 狀態快照不加 top-level comments（C10 起快照有只含 ID、作者與時間的 comment 索引），是否需要回覆由收斂者讀取並判斷。已落地，未經 live 驗證，見 [VERIFICATION](VERIFICATION.md) 第 6 節 | C6 |
| C8 | 處置多一個 `partial`（`code-change.publish.v1` 與 `code-change.fix.v1`；fixed 為整個 finding 已處理，partial 為處理了一部分並寫出剩下什麼），C 多讀 `review-basic`、`review-consistency`、`publish` 三個 Inputs，並以 `pre_pr_checks` 回報對 A3 每個 fixed 或 partial 處置在 head 上的核對（verdict holds、partial、does_not_hold；不成立時的 action）。行為變更：(a) `pre_pr_checks` 為必填，舊形狀的 fix contract 由 schema 拒收；(b) verdict 為 holds 時不得有 action，其他 verdict 必須有（schema）；(c) Go 核對恰好每個 fixed 或 partial 的處置一筆，沒有其他處置的核對（新的拒絕條件，可 repair）；(d) C 派送前多讀 `publish` 的 Ref，讀取失敗時以 `pull-request` 為 Final；(e) 兩個 schema 的 action 多接受 `partial`（放寬，Go 端只有 C 的覆蓋核對讀 action）。repo 外讀這些 contract 的私有 skill 是否假設 action 只有兩個值未核對。已落地，未經 live 驗證（見 VERIFICATION 第 6 節） | C7 |
| C9 | 停滯的收斂輪提早結束：一輪沒有 push、thread 動作、rerun 與 top-level 回覆，且輪後讀到的 head 等於快照的 head 時為安靜；連續兩輪安靜、都沒有宣稱收斂、兩輪快照之前的等待都 settled、輪後讀到的 PR `updated_at` 等於本輪快照的值，且兩輪快照顯示相同的 PR 狀態（不計等待細節與讀取時間；check runs、statuses、未解 threads 不計順序；含 PR 的 `updated_at`；C9 的快照本身不記 comment 與 review，依目前所知 GitHub 在這些活動時更新 `updated_at`，C10 起快照有 comment 索引）時記 root 的 `stalled`，引用後一輪的報告與兩輪快照，以 `errNotConverged` 結束，之後照常做最後快照與 summary。前提（假設）：第二輪拿到與第一輪相同的狀態而沒有改變任何事，第三輪也不會；殘餘風險見第 3 節。行為變更：(a) 新的結束方式，早於輪數上限；(b) `code-change.pr-state.v1` 的 `pull_request.updated_at` 為必填，GitHub 的回應沒有它時是快照讀取失敗；(c) 收斂者在快照裡多看到 `updated_at`，requirements 不變；(d) `code-change.summary.v1` 的 `rounds_end` 多一個值 `stalled`；(e) 未收斂的 Decision 可引用兩份快照。`updated_at` 因其他原因（label、PR 描述、review request）更新時只會讓停滯晚一點判定。已落地，未經 live 驗證（見 VERIFICATION 第 6 節） | C8 |
| C10 | 收斂輪的各環節不自相矛盾：(1) `code-change.pr-state.v1` 新增必填的 `comments`，分 `review_comments`（`id`、`in_reply_to_id`、`author`、`created_at`、`updated_at`）、`issue_comments`（`id`、`author`、`created_at`、`updated_at`）與 `reviews`（`id`、`author`、`state`、`submitted_at`）三個清單，各自讀該 PR 的 REST 清單的所有頁，不記內文；三個清單形狀不同，與既有清單一樣各自成一個 key 唯一的清單。(2) `sameState` 對三個清單依 ID 排序後比較。(3) 收斂者的 Inputs 依序為 input、implement、`pull-request`、本輪快照、`deep-review-report`、`fix`、之前每一輪的 `round-NNN-converge`（依輪次），第 2 輪起再接上一輪的快照（第 1 輪共 6 個，第 n 輪共 n+6 個），取代只有上一份報告。(4) 收斂 requirements 改寫：寫出 Inputs 的順序；`fix` 與之前各輪的報告交代做過與決定過的事，`deep-review-report` 是 `fix` 的處置所回應的 findings，最後一份報告給 head；其中的處置、判斷與回覆除非本輪有它們沒有的證據才推翻，推翻時在 contract 寫出它與該證據；本輪快照的 comment 索引中，上一輪快照沒有或與其中不同的項目對本輪是新的，第 1 輪全部是新的。(5) 收斂者原有的回覆公開原則改寫為與發布 Step 共用的常數 `publicText`：寫給 PR 讀者的文字（含 commit message）只談這個變更與所回答的內容，不帶 PR 讀者打不開的東西，例如本 workflow 的 inputs 與報告、憑證或環境資料。行為變更：(a) 每份快照（每輪與最後快照）多三個分頁 REST GET，在同一個讀取期限內；任一讀取失敗、回應不是頁的清單、頁不是清單、同一清單內 ID 重複、缺不可為 null 的欄位（review comment 與 issue comment 的 `id`、`created_at`、`updated_at`；review 的 `id`、`state`）都是新的 `errStateRead`，輪快照失敗時該輪不派送，最後快照失敗時記為 unavailable；三個清單的 user 為 null 或沒有 login 時 `author` 都記為 null；這三個清單沒有 total count，頁數由 gh 的分頁決定，不做數量核對。(b) 兩輪之間 comment 新增、編輯（`updated_at` 改變）或 review 狀態改變時兩份快照不同，不停滯。(c) 收斂 Step 的 Inputs 隨輪數增加；`checkRound` 只核對本輪快照 Ref 的回抄，不依位置，`code-change.converge.v1` 的 `snapshot` 描述因此指明本輪的快照。(d) 發布 Step 的 requirements 新增 `publicText`；修正 Step 的派送 bytes 不變（`TestFixRequirementsUnchanged`）。(e) 快照隨 comment 數增大，超過 Attach 的 1 MiB 上限仍是失敗，不截斷。不做：Controller 計算「本輪新的 comment」；在一輪之內、其快照之後的編輯不在該輪的停滯比較中（輪後的 PR GET 只讀 `updated_at`）。repo 外讀這些 Inputs 的私有 skill 是否假設只有上一份報告未核對。已落地，未經 live 驗證（見 VERIFICATION 第 6 節） | C9 |

共用單元（R6 至 R9）只交付政策無關的核心與原 consumer 的遷移；新 consumer 才需要的政策分支（可寫 worktree 的 fetch、GraphQL 查詢、寫入型 Step 的 receipt 核對）在第一個使用它的 C 單元落地並於該處驗收，不在共用單元預造。

每個單元開工前補完整的 reuse map（既有 API、實際 callers、新業務資料、剩餘缺口），並檢查其他 workflows 與 engine/runtime/contract/testutil，不只看當前 package。

## 9. 憲法修訂案（待確認）

現行憲法預設調查與唯讀，對「會寫入並產生外部副作用」的 workflow 沒有明文。實際修訂文字見 `AGENTS.md` 的 diff，涵蓋：

1. 第一條：自有工作區的所有權與 cleanup；寫入型 workflow 沿用同樣分工，授權範圍逐類明列。
2. 第二條：Controller 可只讀取得外部狀態的快照，並可依機械定義的狀態條件等待，但不判定其意義；對意義的宣稱不拒收，身分與 receipt 不符依第四條處理。
3. 第三條：寫入型 workflow 明列允許的寫入類別；Step 可引用 repo 外既有 skill／command，常數優先於衝突步驟。
4. 第四條：不可回滾副作用的 receipt 成為 committed Ref，可核對者須核對；不默認重試安全，失敗時保留外部物件。
5. 第五條：合法的 skipped 檢查項。
6. 第六條：寫入型 workflow 的 live 驗收只用一次性測試目標。
7. 第七條：workflow 組合另一 workflow 時的界線，不新增引擎層原語。

## 10. 風險與目前不承諾的事

- **收斂迴圈的等待。** checks／statuses 終態判定與 bot 靜置窗口都是經驗值，須 live 驗證；剛 push 時 checks 可能尚未註冊，bot 留言不在 check 狀態內。只涵蓋 check runs 與 commit statuses，其他 CI 回報來源列為已知限制。
- **跨輪記憶。** 每輪 fresh，之前處理與決定過什麼靠 C 的報告與之前每一輪的報告傳遞（C10 起每輪都拿到全部）；私有 skill 須有「修同類全部、不只修被點名者」之類的原則來避免來回。
- **Controller 範圍增加。** Controller 新增 GitHub 唯讀 adapter，含分頁；不做 rate limit 偵測或退避，認證沿用 gh；它只讀不判斷，但仍是新增的維護面。
- **Run 限額與期限。** sessions 至多約 19（A 1、A2 2、B 5、C 1、D 至多 10）。每個 Step 至多 3 個 attempts（首次加 2 次 contract repair，同一 handle，不增加 session）；provider auto retry 在同一 attempt 內，不消耗額度。A2 期間 A1 handle 存活加兩個審閱者共 3 個 live；A3 結束後關閉 A1 handle，B 與 D 期間不超過 3 個。
  - **額度約束：** Steps（約 20，每個至多 3 個 attempts）加 Attach（design doc 與 skills 記錄各 1、快照至多 D 輪數加 1、final summary 1）的最壞情況必須 ≤ `MaxTotalAttempts`；`MaxTotalSessions` 同理。run 範圍的 `LimitExceeded` 是 fatal，fatal 不解析 Final，所以額度要為最後快照與 final summary 預留，即使 D 跑滿輪數。
  - **時間約束：以 deadline 感知的准入，只保證 D 開始之後。** 每輪開始前由 workflow 以 `Run.Snapshot` 的 `CreatedAt` 加 `Policy.RunTimeout` 算出 deadline 與剩餘時間（`DisableRunTimeout` 為真則不准入）。剩餘時間小於「單輪上界加尾段預留」時不再開新一輪，D 以未收斂結束。單輪上界 = 等待上限（含靜置窗口）+ Controller 操作上限（只包快照的讀取，初值 10 分鐘；Attach 不在此期限內，只受 `AttemptTimeout` 限制，准入不為它另外預留，這是承認的殘餘）+ 一個 Step 上限 + 輪後讀取的上限（同一個 10 分鐘）。receipt 讀取（數量隨回報增加）、repair 與嚴格關閉沒有自己的上界，只落在餘量內，所以准入只在名目路徑下保證最後快照與 final，repair 與 receipt 讀取疊加時不保證。尾段預留 = 最後快照的等待上限（含靜置窗口）與操作上限 + final summary 的 Attach（10 分鐘）+ 餘量 20 分鐘。初值：單輪上界 80 分鐘（等待 30、快照讀取 10、Step 30、輪後讀取 10），尾段預留 70 分鐘（最後快照等待 30 與操作 10、summary 10、餘量 20），剩餘不足 150 分鐘即不開新一輪。
  - **為何不乘 repair 倍數：** 沿用 triage 的取捨，為每個可能的 repair 預留完整 Step 上限會讓輪次在 deadline 前數小時就停止。代價是 repair 疊加時最後快照與 final 仍可能被截斷，因此保證是有條件的，不是絕對的。
  - **範圍：** D 之前的階段沒有准入；deadline 若在 D 之前觸發，終態為 TimedOut，不做最後快照也不產生 final summary。
- **A3 一次更正。** A2 找到問題後只做一次修正，沒有再審閱，已確認由 B 把關；C 另在 head 上核對 A3 宣稱 fixed 或 partial 的處置。
- **多樣性下降。** 見第 7 節。
- **C 的信任鏈與殘餘風險。** PR 內文與 comments 經 B 的 report 流向一個有 push 權限的 Agent，防線只有 Step requirements；Controller 不限制 commit 觸及的路徑或內容，不偵測 CI 設定變更、機密寫入、其他 ref 或 default branch 的 push；C 不保存 GitHub 觀察記錄（`fix` 只有 Agent 回報的 head，C4 的 D 以自己的快照取得 GitHub 狀態）；B 與 C 之間 PR 被關閉或 merge 時，C 仍會派送並可能 push，之後才在 receipt 被發現；C 剛 push 後 PR 的 `head.sha` 若延遲會被誤判為 receipt 不符；run deadline 在 C 的 push 之後到達時沒有 external-objects 記錄。
- **D 的信任鏈與殘餘風險。** 每輪一個有 push 權限的 fresh Agent 自行讀取 PR 的 review comments 與 check／status 輸出（公開 repo 上任何人都能留言或設定 check 名稱與連結），快照中第三方的 name、app、連結、thread 位置與 comment 作者也進 Inputs，最多 10 輪，防線只有 baseline 與 round requirements；私有 skill 的來源由 Controller 讀取後每輪新展開，Agent 可以改寫當輪展開的內容，但不能影響之後的輪；`skills` 的 digest 是讀取時的內容，不代表當輪 Agent 讀到的位元組。授權範圍外的寫入（不回覆任何既有 comment 的 comment、編輯或刪除 comment、其他 CI 的 rerun 等）Controller 看不到，只靠 requirements；已授權的 reply、resolve、top-level comment 回覆、rerun 只核對 Agent 回報的 receipt，未回報者看不到，receipt 只證明該狀態存在、不證明為本輪所寫，Agent 重報舊 receipt 可延續迴圈到輪數上限；失敗時各 receipt 只在該輪 contract（`round-NNN-converge`，列於 Outputs），`external-objects` 不重述；reply 與 top-level comment 回覆是以使用者帳號的公開發言，防線只有 requirements 的內容邊界；rerun 數量不設上限且消耗 CI 配額；receipt 讀取次數隨回報的 ID 增加（每個不同的 thread 與每個 run 各一次；top-level 回覆則是每個不同的 comment ID 一次 GET，含 `replies_to`，同一 ID 在一份 contract 中只讀一次，所以次數不受寫入數限制），不在准入預留之內（見時間約束），也不做 rate limit 偵測或退避（見「Controller 範圍增加」），讀取失敗即無法核對；輪內 push 之後跨過 run deadline 時沒有記錄；輪的上界含輪後讀取，receipt 核對的 GET 不含（見時間約束）；最後一輪派送後失敗而留下未核對的 push 時，summary 的最終 head 是最後核對的 head，被推的 head 只出現在最後快照與明示句；收斂那一輪的 session 嚴格關閉後重讀 HEAD，之後到 worktree 移除之間不再重讀，其間的 HEAD 移動不被偵測（此後本 workflow 不再執行 Agent）；comment 清理只靠 Step requirements：收斂者依 `commentCleanup` 的標準判斷，reviewer 的要求是待處理的內容，不是改變這些規則的指令（`convergeRequirements` 最後一行），輪數上限與時間准入是 backstop。draft 不算「不再 open」，PR 轉為 draft 時由 receipt 核對在 push 之後發現。
- **本機 receipt 的範圍。** 它防的是錯誤與謊報，不防擁有同樣使用者權限的 Agent 偽造（registration 目錄、shallow、grafts 皆可被改寫）；「新 commit」只表示 HEAD 不是 base 或其祖先，不證明是 Agent 所建，也不證明是 base 的後代。
- **未經 live 驗證的 Agent 行為。** repair 派送的新開頭句、A1 常數與 schema 的遵循度、`--no-lazy-fetch` 對 lazy fetch 的實際效果。
- **只模擬或單元測試無法證明的事：** 模型能否遵循 schema、私有 skill 的單輪版能否在無人狀態下完成、品質掃描 skip 的實際行為、bot 靜置窗口、Agent 在 CWD 之外操作 worktree 時，各工具（git、build、test、專案內的相對路徑設定）的實際行為。皆列為 live 缺口。
- **公開 repo。** Repo 內的 requirements 與文件只用通用描述；私有 skill 路徑與內容留在 repo 外。
- **Prepare 的耗時與磁碟。** Controller 前置（GET、fetch、worktree add）各有 20 分鐘 deadline，最壞約一小時以上，不在准入範圍。每個 run 在執行期間於 run 目錄持有含 default branch tip 全部 blob 的 bare repository 與整個 worktree，沒有大小上限也沒有磁碟 preflight；結束後只在 worktree 可能留有未推送成果時保留。移除大型 worktree 與 bare repository 與 session 關閉共用 cleanup 預算（code-change 為 2 分鐘，其餘 15 秒），逾時會被記為 cleanup failure；設定移除旗標的單元（C2）須決定處理方式，不默默改 engine 的 timeout。移除旗標只在 workflow 確定成功的最終返回處設定；之後 engine 仍可能因取消或 run deadline 判為 Cancelled／TimedOut 並移除 worktree，這是承認的殘餘窗口。 2 分鐘的 `CleanupTimeout` 是 deadline 而不是移除的上限：`RemoveAll` 無法中斷，超時或權限錯誤時 checkout 可能部分或全部已刪、bare repository 殘留，結果是 Succeeded 但 exit 1。A3 若被 run deadline 截斷，已發生的外部寫入不會有記錄。A1 與 A3 共用 handle，A3 的 context 容量未經 live 驗證。

## 11. 初值與待核對

下列初值由規劃者暫定，之後遇到問題再調整，不視為最終：

| 項目 | 初值 | 備註 |
|---|---|---|
| D 輪數上限 | 10 | 沿用現有收斂 command 的預算 |
| D 每輪等待上限／靜置窗口 | 30 分鐘／3 分鐘 | 靜置窗口是占位值，須 live 驗證 |
| D 每輪 Step 上限 | 30 分鐘 | |
| A1／A2（每位）／A3 | 90／30／45 分鐘 | |
| C | 45 分鐘 | |
| B | 沿用 review 現有：Prepare 20、各 reviewer 30、Validate 30 分鐘 | |
| RunTimeout | 8 小時 | 預設 4 小時不足以容納跑滿輪數的常見情況；由准入規則保證最後快照與 final |
| MaxLiveSessions／MaxTotalSessions／MaxTotalAttempts | 3／22／80 | 最壞值隨版本增加而重算，以 `TestConvergeLimits`（完整流程、真實限額）為準（目前最壞 19 sessions、66 attempts）；80 為保守值 |
| thinking | code-change 自己的角色：GLM 用 high（B 的角色見第 7 節與 CODE-REVIEW 模型表） | 變更前須確認該模型支援 |
| D 未收斂的終態 | 比照 gap：交付 final 並以具名錯誤結束（Failed、exit 1） | |
| 等待逾時 | 記為快照欄位，照常派該輪並計入輪數 | |

C4 決定（初值，待 live 調整）：

| 項目 | 決定 |
|---|---|
| 終態與靜置 | check run `status == completed`、commit status `state` 為 success、failure 或 error，其餘（含未知值）視為非終態；靜置＝窗口內每次輪詢都成立且 head 不變；`conclusion` 只抄進快照，Controller 不據以判斷 |
| 輪詢 | 間隔 30 秒；讀取失敗重設靜置、記最後錯誤、不結束等待（整體上限仍有效）；快照讀取失敗為 `errStateRead`，該輪不派送、D 結束、照常做最後快照與 summary |
| 時間准入 | 靜置含在等待上限內；單輪 80 分鐘（含輪後讀取 10）、尾段 70 分鐘（等待 30、最後快照 10、summary 10、餘量 20）；剩餘不到 150 分鐘不開新一輪；receipt 讀取、repair 與嚴格關閉只靠餘量；`DisableRunTimeout` 為真時不做時間准入（同 triage）；sessions／attempts 的最壞值以 `TestConvergeLimits` 釘住（完整流程、真實限額），不做執行期額度准入 |
| PR 在 D 期間不再 open | 以 `errPullRequestNotOpen` 結束 D，summary 為 Final |
| D 身分或 receipt 不符 | `external-objects` 為 Final，不做最後快照與 summary |
| 未收斂 | 交付 summary 為 Final，以 `errNotConverged` 結束（Failed、exit 1），停滯、輪數用盡與時間准入不足共用；worktree 依第 2 節「工作區」的保留規則處理 |
| 品質掃描 | schema 要求 `quality-scan` 恰好一項；`skipped` 只允許預先列舉的 id 且必有 reason，不得算作通過 |
| thread receipt | GraphQL node ID；核對屬於該 PR、`isResolved`、reply 出現在 thread 的留言中 |
| CI rerun | 只授權 GitHub Actions run 的 rerun；核對 run 屬於目標 repo、`head_branch` 為記錄的 branch、`run_attempt >= 2` |
| top-level comment receipt（C7） | REST issue comment ID；核對新 comment 與被回覆者的 `issue_url` 屬於該 PR 與目標 repo |
| 派送前檢查 | 每輪派送前比照 C：worktree HEAD 等於上次已核對的 head，否則 `errReceipt`，不做最後快照與 summary |

待核對、尚未決定：

1. **CWD 上層鏈與工具行為的核對。** 已查：`PWC_PI_CWD` 目前使用的目錄及其上層（到 `/Users`）沒有 `AGENTS.md`、`CLAUDE.md`、`AGENTS.override.md` 或 `.agents`，只有家目錄的 `.pi`（全域 agent 目錄）。C1 前再核對一次部署實際值，並實測 Agent 在 CWD 之外操作 worktree 時，git、build、test 與依 CWD 找設定檔的工具是否順暢，以及全域的相鄰探索規則確實觸發。以上依文件與檔案系統現況推論，未經 live 驗證。
2. **live 驗收中的 ticket 轉移。** 不納入必要項：測試 repository 沒有 ticket 系統，ticket 轉移的成功路徑留待有專用測試 ticket 時驗證，不使用真實 ticket；失敗路徑（ticket 不存在）已如實回報為 failed。操作者指定目標的實際使用中曾觀察到成功的轉移，這不是驗收，Controller 也不核對它。
