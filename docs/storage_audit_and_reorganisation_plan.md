# Windows Storage Audit & Multi-Drive Reorganisation Plan

**Date:** 2026-11-17  
**Host Environment:** Windows 11 Enterprise/Pro (Build 10.0.26200, 64-bit AMD64)  
**Hardware Profile:** 7.33 GB RAM (0.93 GB Free, 87.4% Used)  
**Primary Objective:** Relocate non-system workloads, development caches, and large virtual memory allocations from C: to D: and E: to achieve 15–20+ GB free on C:, while enforcing **zero-risk absolute protection for all personal media, documents, and academic files**.

---

## 1. Absolute Personal Data Protection Policy

> [!CAUTION]
> ### STRICT SAFETY PROTOCOLS ENFORCED
> 1. **Zero Media/Document Deletion:** Never delete, move, overwrite, or modify any file with extensions `.jpg`, `.jpeg`, `.png`, `.heic`, `.webp`, `.gif`, `.pdf`, `.doc`, `.docx`, `.xls`, `.xlsx`, `.ppt`, `.pptx`, `.txt`, `.mp4`, `.mov`, `.mkv`, `.avi`, `.mp3`, `.zip`, `.rar`, or any personal study/work document.
> 2. **Recycle Bins Preserved:** No Recycle Bin (C:, D:, or E:) will be emptied without prior inspection, itemized reporting, and explicit authorization.
> 3. **Action A11 Suspended:** Action A11 (Empty E: Recycle Bin) is **frozen**. Full read-only inspection completed below.
> 4. **Protected Shell Locations:** Zero automated deletions or removals from `Downloads` (`E:\New folder`), `Documents`, `Desktop`, `Pictures`, `Videos`, or `OneDrive`.
> 5. **No Age/Size Assumptions:** No file is treated as disposable based solely on age, size, duplication, or folder naming.
> 6. **Application Caches Only:** Relocations and cleanups apply exclusively to verified, application-generated build caches and temporary setup packages (Gradle, npm, pip, Windows Update staging).

---

## 2. Storage Baseline & Partition Summary

| Drive | Assigned Role | Total Capacity | Space Used | Free Space | Free % | Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **C:** | **System & Core OS** | 149.98 GB | 147.90 GB | **2.08 GB** | **1.4%** | **CRITICAL STORAGE BOTTLENECK** |
| **D:** | **General Applications & Storage** | 162.60 GB | 8.14 GB | **154.46 GB** | **95.0%** | **Abundant Headroom (Underutilized)** |
| **E:** | **MCA Project & Development Drive** | 162.60 GB | 28.26 GB | **134.34 GB** | **82.6%** | **Abundant Headroom (Healthy)** |

---

## 3. Detailed Inspection of `E:\$Recycle.Bin` (Read-Only Audit)

A byte-level inspection of metadata records (`$I*`) and data streams (`$R*`) in `E:\$Recycle.Bin` was conducted.

### Summary Metrics:
* **Total Stored Size:** **7.67 GB** (7,858 MB)
* **Total Metadata Records:** 499 individual items + 2 directory trees
* **Personal Files Detected:** **470 out of 499 items (94.2%) are personal academic, study, exam, or photo files!**

### A. Large Deleted Directories (7.16 GB):
1. **`E:\New folder\Telegram Desktop`:** **6.98 GB (7,151.24 MB)** (Contains received media, videos, documents from Telegram).
2. **`E:\New folder\apache-maven-3.9.16-bin`:** **10.37 MB** (Extracted Maven tools).

### B. Extension Breakdown of Deleted Items:
* **PDF Documents (`.pdf`):** 203 files (**260.82 MB**) — Academic papers, admit cards, marksheets, syllabus notes.
* **Executables (`.exe`):** 4 files (**191.08 MB**) — e.g. `jdk-26_windows-x64_bin.exe`.
* **Archives (`.zip`):** 11 files (**78.40 MB**) — Lecture notes, topic-wise DSA notes, project code.
* **Presentations (`.pptx` / `.ppt`):** 46 files (**76.54 MB**) — Lecture slides, networking topics, AI topics.
* **Screenshots / Images (`.png`):** 155 files (**37.95 MB**).
* **Word Documents (`.docx` / `.doc`):** 40 files (**30.03 MB**) — Final SRS reports, certificates, NOC letters.
* **Photos (`.jpg` / `.jpeg` / `.heic`):** 11 files (**20.17 MB**) — High-resolution photos (`AKT_8916`, `IMG_1186.HEIC`, `FullSizeRender.jpg`).
* **Data & Notebooks (`.csv` / `.ipynb`):** 16 files (**1.26 MB**).

### C. Sample of Key Personal Files Found in `E:\$Recycle.Bin` (Preserved Intact):
* `E:\New folder\History 2.pdf` (39.53 MB)
* `E:\New folder\Operating+Systems+-+A+Concept-based+Approach+by+Dhamdhere.D.M.pdf` (22.05 MB)
* `E:\New folder\NeonatalEEG_Seizure.zip` (19.67 MB)
* `E:\New folder\archive.zip` (18.41 MB)
* `E:\New folder\FLSM and VLSM.pptx` (13.81 MB)
* `E:\New folder\DSA_TopicWise_Notes.zip` (12.55 MB)
* `E:\New folder\AKT_8916 - Copy - Copy.JPG` (12.52 MB)
* `E:\New folder\Final_Improved_SRS_IEEE_Format.docx` (7.93 MB)
* `E:\New folder\INDIAN EXPRESS UPSC IAS EDITION HD 09~11~2024.pdf` (7.87 MB)
* `E:\New folder\10 th marksheet.pdf` (3.06 MB)
* `E:\New folder\AdmitCard.pdf` and `AdmitCard (2 to 5).pdf` (~16 MB total)
* `E:\New folder\afcat prepometer.pdf` and `afcat.zip` (~6.8 MB)
* `E:\New folder\SSC CGL 2025.pdf` (2.52 MB)
* `E:\New folder\Smily Saini NOC.docx` (2.46 MB)
* `E:\New folder\IMG_1186.HEIC` (3.43 MB)

> [!IMPORTANT]
> **Action A11 is permanently blocked.** No files in `E:\$Recycle.Bin` will be deleted. You may choose to restore any of these files to `E:\New folder` or leave them safely in the Recycle Bin. Space recovery on C: does **not** rely on emptying E:'s Recycle Bin.

---

## 4. Item Categorisation Under Strict Safety Rules

### Category 1: Safe to Relocate (to D: or E:)
1. **Gradle Build Cache (`C:\Users\HP\.gradle` — 1.87 GB):** Relocate to `E:\caches\gradle` via `GRADLE_USER_HOME`.
2. **Global npm Cache (`C:\Users\HP\AppData\Local\npm-cache` — 1.46 GB):** Relocate to `E:\caches\npm-cache` via `npm config`.
3. **Android Studio IDE (`C:\Program Files\Android` — 3.06 GB):** Reinstall or relocate to `D:\Android\Android Studio`.
4. **TLauncher / Minecraft (`AppData\Roaming\.minecraft` & `.tlauncher` — 1.03 GB):** Relocate data folder to `D:\Games\.minecraft`.
5. **Maven Cache (`C:\Users\HP\.m2` — 0.12 GB):** Relocate to `E:\caches\maven`.
6. **Downloads Folder Location Name (`E:\New folder`):** Keep all files intact; optionally rename folder path via Windows Folder Properties.
7. **Screenshots Folder Location (`E:\` root):** Point future screenshots to `E:\Screenshots` without touching existing root files.

### Category 2: Safe to Clean / Purge (Pure Application/System Cache Only)
1. **Autodesk Web Installer Staging (`C:\Autodesk\WI` — 1.68 GB):** Completed setup media; purely application installer files.
2. **Windows Update Download Staging (`C:\Windows\SoftwareDistribution\Download` — 0.66 GB):** Staged OS patches.
3. **User Temp Directory (`C:\Users\HP\AppData\Local\Temp` — 0.45 GB):** Purge inactive `.tmp` and log files only; skip any documents.
4. **Pip Cache (`C:\Users\HP\AppData\Local\pip\cache` — 0.21 GB):** Purge existing wheel cache via `pip cache purge`.
5. **AI Runtimes Cache (`C:\Users\HP\.cache\codex-runtimes` — 1.58 GB):** Purge stale download caches.

### Category 3: Must Remain on C:
1. **Microsoft Office (`C:\Program Files\Microsoft Office` — 4.16 GB):** Click-to-Run installation requires C:.
2. **System Python 3.14 (`AppData\Local\Programs\Python\Python314` — 0.75 GB):** System runtime.
3. **Antigravity Engine (`AppData\Local\Programs\antigravity` — 0.57 GB):** Active assistant binary.
4. **Git for Windows (`C:\Program Files\Git` — 0.41 GB):** Explorer-integrated developer tool.
5. **Java JRE/JDK (`C:\Program Files\Java` — 0.74 GB):** Common Windows runtime.

### Category 4: Requires Special Handling (Pagefile & Fast Startup)
1. **Windows Paging File (`C:\pagefile.sys` — 18.70 GB):**
   * Retain a 1 GB crash-dump pagefile on C: and configure an 8–16 GB dynamic pagefile on D: (which has 154 GB free).
   * Yields **+17.50 GB free on C:** upon reboot. Zero data risk.
2. **Windows Hibernation File (`C:\hiberfil.sys` — 2.93 GB):**
   * Keep intact or reduce to "reduced" mode via `powercfg /h /type reduced` if Fast Startup is desired.

### Category 5: Absolute Prohibition — Should Not Be Touched
1. All personal files, documents, photos, videos, PDFs, marksheets, admit cards, and notes anywhere on the system.
2. `E:\$Recycle.Bin` (Preserved intact).
3. `C:\Windows\WinSxS`, `C:\Windows\System32`, `C:\Windows\Installer`.
4. `C:\Program Files (x86)\Microsoft` (Edge, WebView2, Copilot).
5. `E:\Big Data Project` (Entire MCA project workspace, virtual environment, models, and datasets).

---

## 5. Revised Action Plan & Expected Space Recovery (C: Drive Only)

Notice: **Zero personal files are touched.** All space recovered comes exclusively from pagefile rebalancing, IDE relocation, and pure developer/system caches.

| Action # | Action Description | Target Location | C: Space Recovered | Safety Protocol |
| :---: | :--- | :---: | :---: | :--- |
| **A1** | **Rebalance Windows Pagefile to D:**<br/>1024 MB minidump on C:; 8–16 GB primary on D: | Drive D: | **+17.50 GB** | Virtual memory only; requires reboot. No file deletions. |
| **A2** | **Relocate Android Studio to D:**<br/>Clean reinstall to `D:\Android\Android Studio` | `D:\Android` | **+3.06 GB** | Application binaries only. Project unaffected. |
| **A3** | **Relocate Gradle Cache to E:**<br/>Set `GRADLE_USER_HOME=E:\caches\gradle` | `E:\caches\gradle` | **+1.87 GB** | Build cache only; no personal files. |
| **A4** | **Clean Autodesk Web Installer Media:**<br/>Delete `C:\Autodesk\WI` | Cleaned | **+1.68 GB** | Verified installer media only. |
| **A5** | **Purge & Relocate npm Cache to E:**<br/>Set `npm config set cache "E:\caches\npm-cache" --global` | `E:\caches\npm` | **+1.46 GB** | Node modules cache only. |
| **A6** | **Purge Stale AI Runtimes Cache:**<br/>Purge `C:\Users\HP\.cache\codex-runtimes` | Cleaned | **+1.58 GB** | Runtime models only. |
| **A7** | **Relocate Minecraft / TLauncher to D:**<br/>Move game folder to `D:\Games\.minecraft` | `D:\Games` | **+1.03 GB** | Game assets only; saves preserved. |
| **A8** | **Clean Windows Update Staged Cache:**<br/>Purge `C:\Windows\SoftwareDistribution\Download` | Cleaned | **+0.66 GB** | OS patch staging only. |
| **A9** | **Purge Application Temp Files:**<br/>Clean `.tmp` files older than 24h in `%TEMP%` | Cleaned | **+0.35 GB** | Explicit file filter: `.tmp` / logs only. |
| **A10** | **Purge & Relocate Pip Cache to E:**<br/>Set `PIP_CACHE_DIR=E:\caches\pip` | `E:\caches\pip` | **+0.21 GB** | Python package wheels only. |
| ~~**A11**~~ | ~~**Empty Drive E: Recycle Bin**~~ | **SUSPENDED** | **0.00 GB** | **Permanently blocked to protect 470 personal files.** |

---

## 6. Revised Storage Projection on Drive C:

* **Current Free Space:** **2.08 GB** (1.4%)
* **Conservative Recovery (Actions A3–A10 only, without Pagefile):**
  * Space Recovered: **+11.42 GB**
  * Resulting C: Free Space: **13.50 GB** (9.0%)
* **Full Recommended Recovery (Including A1 Pagefile Rebalance):**
  * Space Recovered: **+27.42 GB**
  * Resulting C: Free Space: **29.50 GB (19.7%)**
  * **Easily achieves your 15–20 GB free target while keeping 100% of personal data secure!**

---

## 7. Phased Execution Roadmap (Awaiting Approval)

* **Phase 1 (Pure Cache & Temp Cleanup — Actions A4, A6, A8, A9, A10):** Expected C: gain: **+4.48 GB**.
* **Phase 2 (Developer Cache Redirection to E: — Actions A3, A5):** Expected C: gain: **+3.33 GB**.
* **Phase 3 (Non-System Application Relocation to D: — Actions A2, A7):** Expected C: gain: **+4.09 GB**.
* **Phase 4 (Virtual Memory / Pagefile Rebalancing — Action A1):** Expected C: gain: **+17.50 GB** *(requires system restart)*.
