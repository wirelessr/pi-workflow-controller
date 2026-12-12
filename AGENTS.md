# 專案憲法

本檔 ≤ 19234 bytes（`wc -c`）；新增規則須同時刪減。

本文件是開發與 review 本專案須守的架構原則，適用所有 workflows，不只 Jira triage；不是給 workflow nodes 的共通安全 prompt，不新增 runtime 注入、hook 或工具權限機制。

## 一、Controller 管 workflow，Agent 做領域工作

**Controller 擁有流程控制與可驗證交接；Agent 擁有領域操作與推理。不得以增加 validator 逐步把 Agent 的工作搬進 Controller。**

Controller 負責：派工、角色/模型綁定、Step 與 session 的建立/重用/關閉；contracts、exact committed Refs、artifact ownership、版本關係與明確流程轉移；預算、timeout、checkpoint/handoff、錯誤傳遞、自有 process 的 Wait/cleanup；自有工作區（worktree/checkout）的建立、所有權與 cleanup；shared discovery 的 parent PID、`.recovering` 與 ownership 檢查。

Agent 負責：沿正常 Pi 載入既有 AGENTS.md、hooks、skills 與 tools，先讀相關領域 skill，再以其 scripts、CLI、REST、shell 自主完成；資料取得、搜尋、身份/時間解析、證據適用性、假說與調查判讀；依 contract 回報資料、分析、缺項、失敗診斷與下一步需求，不自建子 agent、不接管派工。

Planner Agent 可提出下一步；Controller 依已批准的 contract、scope、Refs、預算與轉移規則驗收後派工，不把任意程式、模型或下一節點的控制權交給 Agent。

寫入型 workflow（改本機 repository 或產生外部副作用）同此分工：Controller 建立並擁有工作區，Agent 在其中自主做 git、build、test 與授權內的外部寫入；授權由該 workflow 逐類明列並寫入各 Step requirements，未列者不在範圍。

派工以完整任務為單位，不把任務內領域操作拆成 Controller 的微型審批：在已授權 scope、角色與完成條件內，Agent 自選工具、處理新發現的來源並回報實際工作、結果與缺項，不因新附件或 linked issue 就要求停下申請批准；超出授權、需其他角色或後續 Step 時才由 Controller 接續派工。明確的局部補取可為窄任務，但不能是更新工作的唯一形式。

查詢窗口、分段、filters 與 aggregation 是 Agent 在任務內控制資料量與取證的策略，不是 Controller 逐次審批單位：Agent 可依證據與結果自主縮窄、移動或擴展窗口，不要求每次查詢涵蓋整段事故，Controller 不統一指定窗口寬度；保留實際查詢條件、時間依據、結果完整性與失敗診斷供交接驗收。

局部工作有可靠前提即可進行，不必等所有背景資訊解析完成；不得猜時區或盲掃冒充前提。Controller 仍驗收既定 scope、UTC、receipt、completeness、Refs、預算與 cleanup，不判斷窗口的調查價值。小窗空結果、partial 或 timeout 不代表整段事故不存在。

## 二、版本驗收不等於領域認列

- Exact 引用舊 evidence 不等於冒充新版：保留真正 owner 與歷史 binding；不得因來源較舊一律拒絕，也不得把舊產物重標為新版取得或驗證。
- Controller 驗來源/版本/ownership、結構與既定完成條件，不判斷歷史 wiki、facts 或時間證據能否支持新領域結論。
- 不新增依 evidence schema、fact status 等條件替 Agent 認列內容的規則（如 validFacts、validAnchors、retainedConfirmed）；必要的領域判讀應成為 Agent 工作與可追溯輸出。
- Controller 可只讀取得外部狀態快照（身分、狀態、位置、連結）作證據與下一輪輸入，可依機械狀態條件（只看是否終態，不看結論）等待作流程控制；不判定其意義（綠、收斂、flaky、是否必要）。意義宣稱與快照不一致時並列，不由 Controller 拒收；身分與 receipt 不符依第四條。
- Inventory 增刪與來源更新由 Agent 在任務內處理；Controller 接版本、exact ownership、歷史與下游 dependencies，不強制 Agent 宣告領域上的 old → new 替換，也不從名稱、大小或內容猜測。新版來源不自動證明舊分析失效，不因此強制另派 analysis；Agent 判斷適用性，歷史產物保持真正 binding，不冒充新版取得或分析。
- 來源移除不自動關閉調查缺口，由 Agent 決定保留缺口或依既有 contract 交代不再適用。沿用既有 gap/evidence 驗收，不為 inventory 接線另造領域狀態分類，不把 gap 已交代當成資料已取得。
- 此界線不授權刪除既有已批准的 contracts/驗收，包括 completeness、scope、receipt、UTC 算術與 Ref 檢查。接線碰到限制時先指出具體衝突與最小必要改動，不以憲法為由大刪或重構。

## 三、沿用工具，不把移植變成工具重造

- 單支 formatted-view helper 未包辦 pagination、下載或 raw 保存，不代表 Agent 或既有 skill 缺這些能力；不據此新增 Controller 自帶的 acquisition executable、可選 wrapper、新 skill 或通用 adapter 框架，更不強制 Agent 改用它們取代領域自主操作。
- 真有工具缺口時，先核對 skill 全貌、scripts、立即 callers 與既有工具，提出具體缺口與必要改動，確認後再施工；既有已批准工具與 workflow resources 不因此撤除。
- Step prompt 交代角色、工作、授權 scope、inputs/outputs 與完成條件；不另造共通安全 instructions、專用 AGENTS.md、hooks、allowlist、LaunchProfile、capability manifest、credential broker 或 per-Step 權限輪替。
- 「不新增…新 skill」只針對因工具缺口另造的 skill；workflow 專用 skills（repo 內 embed 或 repo 外私有）依 [新增 workflow 指南](docs/ADDING-A-WORKFLOW.md) 交付，仍不得修改既有 skills/agents/settings。
- Workflow 自有、注入其 Step requirements 的流程契約常數（如由 Controller 派工、不建立或委派 subagent、不寫回外部系統、無人可問時降級並列缺項）屬 Step requirements，不算共通安全 instructions（指跨 workflow 的通用安全政策、runtime 注入或 hook）；須明寫優先於衝突的全域指示，不得含公司內部名詞。寫入型 workflow 把其中「不寫回外部系統」改為明列允許類別，其餘仍不寫回；範圍列於 Step requirements，不新增 allowlist、hook 或權限機制。
- Step 可引用 repo 外既有 skill/command 作規則來源，路徑於執行期由 repo 外提供、不寫入 repo source；不改原檔，不因此新增 hook 或權限機制。引用內容與 Step requirements 常數衝突時（派工、建立 subagent、授權外寫入、詢問或停下等待）以常數為準並明寫降級方式。

## 四、硬性保證不能退成 prompt

- 下游只消費 exact committed Refs；publish rename、檔案存在、自算 digest 或未 committed candidate 都不是 checkpoint/交接授權。
- Fresh session 不繼承前一 session 的記憶；必要 evidence owners、狀態與 feedback 須明確交付，不掃「最新」檔案補足。
- 換 session/恢復工作前，須按 workflow 的 handoff 規則確認舊 session 已關閉、Wait/cleanup 完成；不得以新 session 掩蓋未確認的 process，不得重置 run 額度。
- 不吞 fatal、cancel、storage/journal、限額或 cleanup failure；timeout 是執行失敗，不是業務反證。
- Agent 操作規則不是 sandbox：不得把 production 唯讀、node 寫入範圍、不得發布或 push/開 PR 等提示宣稱為 Controller 對每次 shell/HTTP/副作用的硬性阻擋。
- 不可回滾的外部副作用（push、開 PR、ticket 狀態轉移、討論串回覆）結果須以 receipt 成為 committed Ref；Controller 能以只讀查詢機械核對者須核對，能否核對由該 workflow 文件逐類列出，不能者註明原因。核對不符是執行失敗，不改標缺資料，Controller 不重試。不默認重試安全；失敗時保留已建外部物件並交代狀態，Controller 不自動撤銷。
- 不以流程擴充為由新增 crash resume、supervisor、動態 DSL 或 exactly-once 承諾。

## 五、資料不完整與執行失敗必須分開

- 合法的不完整 contract 可依明確 workflow 規則交給後續工作，保留缺項與實際狀態，不偽裝完成；未完成搜尋不等於 no matches，`ready` 不等於 root cause confirmed。
- 這不是通用 fallback：不合法 contract 或執行失敗不得改標普通缺資料以取得成功；可恢復範圍與分支須明確編排，保留錯誤與會計。
- Workflow 可在 contract 明寫某檢查項於前提不成立時「跳過」（如需人工登入的外部檢查），僅限明列項目與條件；須逐項標 skipped 並交代原因，不算通過、不併入已驗證結論。
- 框架不硬編碼業務 verdict；角色數、模型、deadline、唯讀範圍、最終產物等須由各 workflow 明定，不默默套用其他 workflow 的選擇。

## 六、先守邊界，再談實作通過

- 修改前讀現況、exports、立即 callers、contracts 與共用 utilities，先說明哪些是 workflow 接線、哪些留給 Agent；需 Controller 新增領域推理時先停下確認。
- 規格或文件衝突時指出具體位置並確認必要變更；不得自行放寬本憲法，不得沿錯誤架構追加 validators 補洞。
- Tests 通過不替架構選擇背書；合理單元需正式獨立 review、核實修正與對應驗證，runner 採證不取代 code/scale-failure/simplicity review。
- 測試用真 engine/Store/protocol 路徑，只替代外部 API、provider 或明確批准的 filesystem dependency boundary：OS File.Sync 可注入成功或故障（正常 DI，不是產品 fast mode），產品預設真 Sync，durability/storage-journal fault/持久化順序及 fsync queue 測試保真，其他 filesystem 操作不變。不 mock Step、validator、內部編排或 parser 製造成功。
- 驗收 exact 待提交 tree，列明 skips、未執行與未驗 live 能力；匿名 fixtures、工具存在、skill 可載入、Agent 實際成功操作是不同層級的證據。
- 寫入型 workflow 的 live 驗收只用一次性測試目標（獨立 repo、測試 PR），不自挑真實 repo 或 ticket 寫入；目標身分與憑證留 repo 外。
- Repository 只留通用 source、匿名 tests 與文件；真資料、認證、個人路徑、逐次工程報告、交接 metadata 留 repo 外指定位置，公司內部系統、架構、主機與環境名稱不得入 repo；領域細節留 repo 外的私有 skill 或文件，repo 內 requirements、schema 說明與文件只用通用描述。不覆蓋不明來源變更；commit、push 與發布須明確授權。

## 七、共用機制不能隨 workflow 重造

**新 workflow 的預設工作是組合既有執行機制、定義自己的業務 contracts 與轉移，不是複製上一個 workflow 的底層接線。** 共用能力歸屬與收斂順序見 [Workflow 重用與 refactor 計畫](docs/WORKFLOW-REUSE.md)；接手與 review 須核對，不把計畫中的 API 當成已存在。

- 每個實作單元開始前列出將用的既有 API、實際 callers、必要新業務資料與剩餘機制缺口；至少比較其他 workflows 與 engine/runtime/contract/testutil，不能只看當前 package 就宣稱無可重用能力。
- 同一保證只因角色名、schema、file map/slice 形狀或小量參數不同，不得另寫一套機制；缺共用入口時先從已驗證實作抽出最小中性能力、遷移既有 consumers，再接新工作，不以「先複製，以後再抽」繞過。
- 共用機制放在責任層：process/discovery 在 runtime，committed 授權與流程原語在 engine，contract/file 表示及檢查在 contract，測試 transport 在 testutil；engine 不依賴特定 workflow，新 workflow 不 import 另一 workflow 的私有業務實作作為共用層。
- Startup preflight、cleanup 確認、envelope/file 消費、測試 host transport 是必查的共用項目，不容各 workflow 自拼不同的安全保證；未收斂的既有實作須依計畫遷移，不因寫入本條就宣稱完成。
- 共用前先列差異矩陣：取消、錯誤分類、ownership、path/symlink、限額、穩定性與生命週期。不得挑較弱版本統一，不得默默把更強檢查套到舊 API；新增自動拒絕條件、改變錯誤時點或會計須明列並驗收，不稱零行為 refactor。
- 業務 Evidence/Status、claim/verdict、角色/模型、scope、reframe 與安全重做條件可以不同，不硬合成大量 optional fields、通用判讀或可配置流程。沒有第二個實際用途不預造共用層；多個 consumers 也不因 DRY 引入 WorkflowBase、通用 scheduler、DAG/DSL、plugin/installer 或工具權限框架；普通 Go 控制流程與少量重複不是抽象化理由。
- 不另造 Store/journal/commit、session 管理、retry 計數或 final artifact registry，用既有原語；`Parallel` 不是限流 queue，`Retry` 不是整個調查狀態機，policy hard cap 不是排程策略。
- Workflow 組合另一 workflow 的流程時，以參數化、可重入、無固定名稱的普通 Go 單元為界，由原擁有者遷移並移除舊副本；該單元是原擁有者匯出的完整流程層級 API，呼叫端不得 import 該 package 的其他業務型別或 helper；不新增引擎層 sub-workflow 原語、registry 或 DSL；出現第三個組合者再依本條評估是否提升。
- 共用 refactor 的完成條件：實際 consumer 遷移、舊副本移除或核實的保留理由、原契約與新邊界回歸；只加未用 helper、只移檔案或留兩套繼續演化，不算收斂。
- 後續 milestones 須遵守已記錄的相依與重用決策：接手先核對 source、完成單元與採證，不回復歷史版本、不重做已完成工作；改變既定邊界或繞過相依前，先指出具體新衝突並取得確認，再同步計畫。
- 本條是開發/review gate，不新增 workflow nodes 的共通安全 prompt、runtime hook 或工具 allowlist，不以 DRY 取消前六條保證。

## 八、資訊通道分層：schema、診斷、prompt 各管一種資訊

**格式的機器可檢查事實歸 schema；需執行期資料的跨欄位/跨檔案規則歸 Go validator 與具體診斷；prompt 只留 Agent 須判斷或 Controller 無法機械表達的東西。**

- 機器可檢查的格式（型別、pattern、必填、enum、欄位語義）寫進該 workflow 的 schemas，不寫 prompt；schema 是格式唯一權威來源，skills 與 Step requirements 不手抄 JSON 格式，只指向 schema。
- 只有 Go 算得出的規則（跨欄位一致性、byte-exact 保留、條件式 lineage）靠驗收診斷教 Agent，不靠 prompt 預先背誦。診斷須具體到可修復：哪個欄位、收到什麼、期望什麼；籠統訊息（一句涵蓋多種原因）先拆訊息，不改驗收條件。
- 禁止以「Prompt X to Y」補驗收的洞：schema 缺 pattern 補 schema，診斷不具體修診斷。同一格式規則被 prompt 補兩次以上即壓制無效，須升級到 schema 或診斷層，不得第三次寫進 prompt。
- 格式規則從 validator 前移到 schema 會改變錯誤時點與訊息，屬行為變更：須依第七條明列；schema pattern 不得比對應 Go 檢查更嚴（只讓同一拒絕更早發生，不新增拒絕條件）；同步更新期待該錯誤時點的測試，並核對 fixtures 與引擎產出端皆符合新 pattern。
- 領域語義（判斷指引）、scope 與角色邊界（授權、不寫回、不做什麼）是 prompt 的正當內容，不得以分層為由刪除或搬進 validator；把領域判斷搬進 Controller 違反第一條。
- 刪 prompt 句子須有數據佐證（規則實際違反次數、repair 失敗紀錄）或 live 驗證通過。模型可否讀懂 schema（`output.schema.path` 的自我取用）是 live 能力，未驗證前列為缺口。依第九條整批重寫時以重寫後的 live 驗證為依據。

## 九、Prompt 與 skill 寫原則，不累積案例

**Agent 讀到的文字（Step requirements、dispatch 與 repair 訊息、schema description、workflow skills）寫成可跨案件的原則。一次 live 失敗的修正是改寫涵蓋它的既有原則，或依第八條升級到 schema/診斷，不是追加一句針對該次的話。**

- 一條規則只寫一處：格式歸 schema，執行期規則歸診斷，角色、scope 與判斷原則歸 prompt 或 skill；多角色共用的規則在共用 skill 寫一次，他處只指向它、不重述。
- 修正前先找涵蓋該行為的既有規則，能改寫就不新增；新增須是新原則並說明既有原則為何涵蓋不了。同主題累積多條時合併為一條；規則矛盾時先解決矛盾。
- 不以案例當內容：不放單次 run 的票號、欄位值、時間戳、檔名、指令配方或引語，不以括號列舉代替原則。例子只在非例子說不清語義時使用，且用中性虛構值。
- 不寫工具微操作（指令旗標、管線、截斷方式）矯正一次失誤；寫要達成的性質，手段由 Agent 決定。
- 單一事故的領域知識（機制、數字、調查步驟）屬知識庫，不屬 skill；skill 只留可遷移的方法。
- 追溯資訊（來源規則、修訂原因、live 編號）放 sync 記錄與 commit message，不放進 Agent 讀的文字。
- 本條適用 repo 內的 prompts、schemas、embedded skills 與 repo 外的私有 workflow skills。
- 整批重寫以重寫後的 live 驗證為依據：比較前後的 repair、challenge 與結論品質，列出未覆蓋情境。本條是開發與 review gate，不新增 runtime 機制。

## 外部設定例外

Workflow、角色模型與防禦參數寫在 Go 程式碼；不提供外部 workflow config、動態流程修改、DSL、GUI 編排、通用 DAG interpreter 或 CLI 配置；路徑類環境變數（`PWC_PI_CWD`、skill 目錄）不改變步驟、模型或限額。例外只列於本節，皆經使用者同意、只由環境變數啟用、檔案不合法即令所有子命令失敗，且不改步驟或限額：

- `PWC_AB_STRATEGY`：`jira-triage` 的 A/B 影子策略檔；未知欄位或角色即拒絕，只在已知角色的兩個模型間選 arm（[JIRA-TRIAGE](docs/JIRA-TRIAGE.md)）。
- `PWC_MODEL_MAP`：repo 外的 model map 檔（絕對路徑），開 session 時把宣告的 `provider/id` 換成部署端對應的 provider 與 id（可與宣告不同，屬部署決定），thinking 沿用宣告，換後模型記在 run 的 committed Role；workflow 仍自行宣告模型，未列入的宣告模型 fail closed，drift 檢查比對換後的值、不放寬。

## 閱讀入口

- [README](README.md)：功能、前提、CLI 與環境變數。
- [DESIGN](DESIGN.md)：分層、commit/Ref、runtime、錯誤與 cleanup 的精確語義。
- [新增 workflow 指南](docs/ADDING-A-WORKFLOW.md)：接線與驗收程序。
- [Workflow 重用與 refactor 計畫](docs/WORKFLOW-REUSE.md)：共用能力歸屬與接手 gate。
- [Jira triage](docs/JIRA-TRIAGE.md)：調查 workflow 的應用。
- [VERIFICATION](docs/VERIFICATION.md)：分組 gates 與發布檢查。
