# Comprehensive Storage Reorganisation & Data Curation Plan

**Date:** 2026-11-17  
**Host Environment:** Windows 11 Enterprise/Pro (Build 10.0.26200, 64-bit AMD64)  
**System Profile:** 7.33 GB RAM (0.93 GB Free) | C: 2.08 GB Free | D: 154.46 GB Free | E: 134.34 GB Free  
**Core Mission:** Holistic multi-drive curation across C:, D:, and E: to achieve 25–28 GB free on C:, establish a pristine folder hierarchy, catalog personal media and official documents, isolate old B.Sc. coursework for safe review, and safeguard active MCA projects.

---

## 1. Absolute Data Protection & Safety Protocol

> [!CAUTION]
> ### NON-NEGOTIABLE SAFETY CONSTRAINTS
> 1. **Zero Automated Destruction:** No personal media (`.jpg`, `.jpeg`, `.png`, `.heic`, `.mp4`, `.mov`), documents (`.pdf`, `.docx`, `.doc`, `.xlsx`), or project source code will be deleted automatically.
> 2. **Active Project Immunity:** `E:\Big Data Project` (MCA Real Estate ML) and `E:\neonatal_seizure` (NeuroAI) are completely protected from file deletions or path mutations.
> 3. **Official Document Immunity:** All degree certificates, academic marksheets, admit cards, government IDs (Aadhaar), and offer letters are cataloged under a dedicated, permanent preservation folder.
> 4. **No Direct Deletion of B.Sc. Material:** Old B.Sc. coursework is first moved to a temporary review staging folder (`E:\Education\BSc_Review_Staging\`) for your inspection before any permanent deletion.
> 5. **Minecraft Preservation:** The single Minecraft world save (`New World`, 20.8 MB) will be archived to `E:\Personal\Other_Files\Minecraft_Backup\saves` prior to uninstallation/cleanup of the 1.03 GB game client.
> 6. **Recycle Bins Preserved:** All Recycle Bins on C:, D:, and E: remain 100% untouched.

---

## 2. Multi-Drive Target Architecture

* **Drive C: (System Core — Target: 25–28 GB Free):**
  * Windows 11 OS & System32
  * Microsoft Edge, Edge WebView2, and Microsoft Office 2019
  * 1024 MB Minidump Pagefile
  * Core Hardware Drivers & OEM HP Services
* **Drive D: (General Applications & Storage — ~135 GB Free):**
  * Primary Windows Pagefile (8 GB – 16 GB dynamic)
  * Microsoft VS Code (5.78 GB already on D:)
  * MongoDB Server Data (2.13 GB already on D:)
  * General non-development applications
* **Drive E: (MCA Project & Dedicated Development Hub — ~134 GB Free):**
  * `E:\Personal\`
    * `Photos\` (2023 DSLR/iPhone Shoot, WhatsApp/Family)
    * `Screenshots\` (All 71 loose screenshots consolidated)
    * `Videos\` (Personal screen recordings & event MOV files)
    * `Official_Documents\` (All degree certificates, marksheets, IDs, offer letters)
    * `Other_Files\` (Minecraft world save backup)
  * `E:\Education\`
    * `MCA\` (Coursework labs, diagrams, competitive exams)
    * `BSc_Review_Staging\` (Isolated B.Sc. Java code, textbooks & notes for review)
  * `E:\Projects\`
    * `Big Data Project\` (MCA Texas Real Estate ML & 10M record dataset)
    * `neonatal_seizure\` (NeuroAI project & EEG datasets)
  * `E:\Development\`
    * `Python312\` (Dedicated Python environment)
    * `Java\`, `hadoop\`, `MAVEN\`, `oracle\`
    * `Caches\` (`E:\caches\gradle`, `E:\caches\npm`, `E:\caches\pip`, `E:\caches\maven`)
    * `Datasets_and_Notebooks\`
  * `E:\Downloads_Archive\`
    * `OS_Images\` (`ubuntu-20.04.6-desktop-amd64.iso` — 4.15 GB)
    * `Installers\` (Android Studio, MongoDB, JDK, VS Code, Eclipse, VirtualBox installers)
    * `Archives\`

---

## 3. Comprehensive File Inventory & Categorisation

### A. Current Downloads Folder (`E:\New folder` — 7.68 GB, 265 Files)

| Category | File Count | Total Size | Key Items Identified | Proposed Target Location |
| :--- | :---: | :---: | :--- | :--- |
| **OS Images** | 1 | **4,149.88 MB** | `ubuntu-20.04.6-desktop-amd64.iso` (4.15 GB) | `E:\Downloads_Archive\OS_Images\` |
| **Software Installers** | 19 | **3,417.09 MB** | `android-studio-panda3-windows.exe` (1.34 GB)<br/>`mongodb-windows-8.3.2.msi` (856 MB)<br/>`jdk-26_windows-x64_bin.msi` (188 MB)<br/>`VSCodeUserSetup.exe` (169 MB)<br/>`eclipse-inst-jre-win64.exe` (159 MB)<br/>`Antigravity-x64.exe` (159 MB)<br/>`VirtualBox` (7.0 & 7.1: 224 MB)<br/>`GNS3-2.2.52.exe` (105 MB) | `E:\Downloads_Archive\Installers\` *(User review: redundant setup media can later be purged to recover 3.4 GB on E:)* |
| **Official Documents & Certificates** | 24 | **13.95 MB** | `Aadhaar Smily.pdf` & `aadhar smily pdf.pdf`<br/>`bachelor_certificate (1, 2, 5).pdf`<br/>`degree_certificate.pdf`<br/>`graduation marksheet.pdf`<br/>`tenth_marksheet.pdf`, `twelve_marksheet.pdf`<br/>`pg_marksheet.pdf`<br/>`Offer_Letter` (3 PDFs)<br/>`AdmitCard (1, 2, 4).pdf` | `E:\Personal\Official_Documents\` *(Strict Preservation)* |
| **Active NeuroAI Project Files** | 7 | **73.61 MB** | `eeg9.edf` (36.41 MB EEG medical data)<br/>`NeonatalEEG_Seizure.zip` (19.67 MB)<br/>Research papers: `1-s2.0-S17468...`, `s41598-022...` | `E:\Projects\neonatal_seizure\references_and_data\` |
| **Active Real Estate ML Files** | 2 | **1.24 MB** | `combined_chandigarh_property_dataset.csv` (0.95 MB)<br/>`Real Estate Price Prediction - Big Data Analytics.pptx` (0.29 MB) | `E:\Big Data Project\docs\presentations\` |
| **Academic & Study Material** | 63 | **116.14 MB** | RS Aggarwal Quantitative Aptitude (12.4 MB)<br/>`RRR - Current Affairs.pdf` (32.6 MB)<br/>The Hindu Delhi (24.6 MB)<br/>Competitive exams: `ssc cgl 2026.pdf`, `cds2 2026.pdf`, `CGL26.pdf`, `sbi2026.pdf`, `ibps2026.pdf`<br/>Labs: `Experiment 1.pdf`, `Experiment 7.pdf`, `TouristFacilityTracker.docx.pdf`<br/>Diagrams: `Use Case Diagram.pdf`, `Level0_DFD_Horizontal.drawio` | `E:\Education\MCA\Coursework\` and `E:\Education\Competitive_Exams\` |
| **Personal Photos & Images** | 129 | **13.92 MB** | Passport photos (`Passport_Photograph.jpg`)<br/>Family & WhatsApp photos (`Photo from Ruhin Saini.jpg`, `WhatsApp Image...`)<br/>Signatures (`Pi7_Tool_Signature.jpeg`) | `E:\Personal\Photos\Downloads_Photos\` & `E:\Personal\Official_Documents\ID_Photos_Signatures\` |
| **Personal Videos** | 1 | **36.03 MB** | `Screen Recording 2026-04-13 001543.mp4` (36 MB) | `E:\Personal\Videos\2026\` |
| **Datasets & Code** | 3 | **29.23 MB** | `combined_stock_dataset.csv` (28.59 MB)<br/>`Pandas_Latest.ipynb` (0.45 MB)<br/>`home.aspx` (0.19 MB) | `E:\Development\Datasets_and_Notebooks\` |
| **Other Archives & Work** | 8 | **16.77 MB** | `apache-maven-3.9.16-bin.zip` (8.96 MB)<br/>`job-descriptions.zip` (4.63 MB)<br/>`chandigarh_real_estate_package.zip` (0.75 MB) | `E:\Downloads_Archive\Archives\` |

---

### B. Personal Photos, Videos & Screenshots Across E:

1. **`E:\photos` (602.16 MB, 56 Files):**
   * **Personal Video:** `IMG_6925.MOV` (**391.18 MB**, recorded 2023-04-28). -> Target: `E:\Personal\Videos\2023\`.
   * **High-Res DSLR Photos:** 19 `.jpg` files (**146.75 MB**) from March 12, 2023 (`045A9162.JPG`, `045A9188.JPG`, `045A8793.JPG`, `AKT_8916.JPG`).
   * **iPhone HEIC Photos:** 34 `.heic` files (**64.22 MB**) from April 28, 2023 (`IMG_6908.HEIC` to `IMG_6937.HEIC`).
   * Target: `E:\Personal\Photos\2023\DSLR_and_iPhone_Events\`.
2. **`E:\New folder (2)` (342.32 MB, 57 Files):**
   * 16 `.jpg`, 8 `.png`, 31 `.heic` files from March 12–14, 2023.
   * *Duplicate Audit Finding:* Several files (`045A9162.JPG`, `045A9188.JPG`, `045A8793.JPG`) are byte-for-byte duplicates of items in `E:\photos`.
   * Target: Consolidate without overwriting into `E:\Personal\Photos\2023\Duplicates_Review\`.
3. **Screenshots Scattered Across E: (71 Files):**
   * **44 loose screenshots** currently sitting directly in `E:\` root (`Screenshot 2026-08-21...png` to `Screenshot 2026-11-13...png`).
   * **27 screenshots** in `E:\build and release` (`Screenshot 2026-08-21 110900.png` etc.).
   * Target: Consolidate all 71 screenshots into `E:\Personal\Photos\Screenshots\2026\`, completely un-cluttering the root of `E:\`.

---

### C. Old B.Sc. Material & Code Candidates (Itemized Inventory)

```
[B.Sc. Code & Practical Assignments]
├── 26 Java Practice Programs (originally from D:\smily, currently in D:\$Recycle.Bin):
│   ├── addarrays.java, addelements.java, addition.java, AddTwoArrays.java
│   ├── AddTwoDimensialArrays.java, area.java, area2.java, Arrayaddition.java
│   ├── comlinetest.java, concatenate.java, concatenation.java, Diagonalmatrix.java
│   ├── displaying.java, face.java, greaternum.java, HelloJava.java, linerect.java
│   ├── newroom.java, roomarea.java, SearchArray.java, searchelement.java
│   ├── sumof10nos.java, sumof5int.java, tableof9.java, ThreadTest.java, Transpose.java
├── C++ Practice Files:
│   └── 2 .cpp programs ($R37I3IC.cpp, $R5Z3KVO.cpp)
└── Web Development / Practice:
    └── home.aspx (ASP.NET practice file from E:\New folder)

[B.Sc. Textbooks, Notes & Slides]
├── Operating Systems: A Concept-based Approach (Dhamdhere) — 22.05 MB (PDF)
├── History 2.pdf — 39.53 MB (PDF)
├── Biology class notes_compressed.pdf — 8.25 MB (PDF)
├── DSA_TopicWise_Notes.zip — 12.55 MB (Data Structures notes)
├── FLSM and VLSM.pptx — 13.81 MB (Computer Networking presentation)
├── 11. L3 Routing.pptx (3.05 MB), 4 TCP and OSI Model.pptx (2.97 MB)
├── 5. Communication Standards.ppt (2.76 MB), 7. Knowledge Representation.pptx (2.55 MB)
├── 1 Welcome to Python.pptx (3.01 MB)
├── subnetting.pdf — 5.12 MB
├── Lecture Slides-20260317.zip (8.97 MB) & Lecture Slides-20260207.zip (2.47 MB)
└── Slide_1.pdf, Slide_2.pdf, Slide_3.pdf (14.29 MB total)
```

* **Total Identified B.Sc. Material Size:** **~185 MB**.
* **Distinction from Current Material:**
  * **Protected MCA Coursework:** `Real Estate Price Prediction`, `Experiment 1.pdf`, `Experiment 7.pdf`, `TouristFacilityTracker.docx.pdf`, IEEE SRS report `Final_Improved_SRS_IEEE_Format.docx`, and all NeuroAI research files.
  * **Protected Official Records:** All degree certificates, marksheets, and admit cards.
* **Proposed Handling for B.Sc. Material:**
  * Create `E:\Education\BSc_Review_Staging\`.
  * Move the B.Sc. files into this folder for your final visual review.
  * You can inspect them at your convenience and delete them with a single click once confirmed, avoiding any accidental loss of useful reusable code.

---

### D. Drive C: Storage Optimisation Actions (A1 to A10)

| Action # | Target Path / Component | Current Footprint on C: | Audit Findings & Verification | Target Location | C: Space Recovered |
| :---: | :--- | :---: | :--- | :---: | :---: |
| **A1** | **Windows Virtual Memory (Pagefile)** | **18.70 GB** | Automatic system management on C: verified. System RAM is 7.33 GB under 87% load. Rebalancing configures 1024 MB minidump on C: and 8–16 GB dynamic on D: (154 GB free). | Drive D: | **+17.50 GB** |
| **A2** | **Android Studio IDE** | **3.06 GB** | Located at `C:\Program Files\Android\Android Studio`. Optional relocation to `D:\Android\Android Studio`. *(Can be deferred since A1 + caches already exceed 24 GB)*. | Deferred / `D:\Android` | *Optional (+3.06 GB)* |
| **A3** | **Gradle Build Cache** | **1.87 GB** | Located at `C:\Users\HP\.gradle`. Relocate via Windows environment variable `GRADLE_USER_HOME=E:\caches\gradle`. | `E:\caches\gradle` | **+1.87 GB** |
| **A4** | **Autodesk Web Installer Media** | **1.68 GB** | Inspected `C:\Autodesk\WI`. Confirmed 40+ numerical hash folders containing temporary installer extraction files. Safe to delete. | Cleaned | **+1.68 GB** |
| **A5** | **npm Global Cache** | **1.46 GB** | Located at `C:\Users\HP\AppData\Local\npm-cache`. Set `npm config set cache "E:\caches\npm-cache" --global` and clean old cache. | `E:\caches\npm` | **+1.46 GB** |
| **A6** | **AI Runtime Cache** | **1.58 GB** | Inspected `C:\Users\HP\.cache\codex-runtimes`. Identified 2 stale previous versions (`previous-19ae43cb...`, `previous-ba93efdf...`) totaling 224 MB. Purge stale versions; keep active runtime intact. | Stale cleaned; active kept | **+0.22 GB** |
| **A7** | **Minecraft / TLauncher Client** | **1.03 GB** | Located at `AppData\Roaming\.minecraft` (820 MB) and `.tlauncher` (206 MB). Inspected `saves`: 1 world (`New World`, 20.8 MB). **Step 1: Backup `New World` to `E:\Personal\Other_Files\Minecraft_Backup\saves`.** Step 2: Uninstall client binaries. | `New World` saved to E:; binaries removed | **+1.00 GB** |
| **A8** | **Windows Update Staged Cache** | **0.66 GB** | Located at `C:\Windows\SoftwareDistribution\Download`. Applied OS update staging. Purge via standard service restart procedure. | Cleaned | **+0.66 GB** |
| **A9** | **Inactive User Temp Files** | **0.45 GB** | Located at `%TEMP%`. Clean `.tmp` and `.log` files older than 24 hours. Skip active locks and document extensions. | Cleaned | **+0.35 GB** |
| **A10** | **Pip Wheel Cache** | **0.21 GB** | Located at `C:\Users\HP\AppData\Local\pip\cache`. Set `PIP_CACHE_DIR=E:\caches\pip` and run `pip cache purge`. | `E:\caches\pip` | **+0.21 GB** |
| **A11** | **Recycle Bins** | — | **Permanently preserved untouched.** | Untouched | **0.00 GB** |

---

## 4. Projected Storage Balance Sheet

| Metric | Current State | Phase 1–2 (Caches & Temp) | Full Execution (With Pagefile Rebalance A1) | Target Goal |
| :--- | :---: | :---: | :---: | :---: |
| **Drive C: Free Space** | **2.08 GB** (1.4%) | **9.53 GB** (6.4%) | **27.03 GB (18.0%)** | $\ge 15.0 - 20.0\text{ GB}$ |
| **Drive C: Space Recovered**| — | **+7.45 GB** | **+24.95 GB** | — |
| **Drive D: Free Space** | **154.46 GB** | **154.46 GB** | **~138.00 GB** (After Pagefile) | Abundant |
| **Drive E: Free Space** | **134.34 GB** | **134.34 GB** | **~134.00 GB** *(+7.5 GB if ISO/installers purged)* | Abundant |

---

## 5. Phased Execution Roadmap

Execution will proceed in 7 small, verified batches:

* **Batch 1 (E: Directory Structure Creation):** Create standard folders on E: (`Personal`, `Education`, `Projects`, `Development`, `Downloads_Archive`). *(0 MB deleted; pure directory setup)*.
* **Batch 2 (Personal Official Documents & Media Relocation):**
  * Move 24 official certificates/IDs to `E:\Personal\Official_Documents\`.
  * Move 71 scattered screenshots into `E:\Personal\Photos\Screenshots\2026\`.
  * Move personal screen recording to `E:\Personal\Videos\2026\`.
* **Batch 3 (Projects & Coursework Grouping):**
  * Move loose NeuroAI files in Downloads to `E:\Projects\neonatal_seizure\references_and_data\`.
  * Move Real Estate presentation/dataset to `E:\Big Data Project\docs\presentations\`.
  * Move competitive exam and MCA lab files to `E:\Education\MCA\` and `E:\Education\Competitive_Exams\`.
* **Batch 4 (B.Sc. Study Material Staging):**
  * Gather identified B.Sc. code and notes into `E:\Education\BSc_Review_Staging\` for user review prior to any deletion.
* **Batch 5 (Minecraft World Backup & Client Cleanup — Action A7):**
  * Copy `New World` (20.8 MB) to `E:\Personal\Other_Files\Minecraft_Backup\saves`.
  * Clean remaining 1.0 GB Minecraft/TLauncher client binaries from `AppData\Roaming`.
* **Batch 6 (C: Drive Developer Caches & Temp Cleanup — Actions A3, A4, A5, A6, A8, A9, A10):**
  * Relocate Gradle, npm, and pip caches to `E:\caches\`.
  * Clean Autodesk WI, stale AI runtimes, Windows Update download cache, and inactive temp files. *(Recovers +7.45 GB on C:)*.
* **Batch 7 (Windows Virtual Memory / Pagefile Rebalancing — Action A1):**
  * Configure 1024 MB crash-dump pagefile on C: and 8–16 GB dynamic on D:. *(Recovers +17.50 GB on C:; requires system restart)*.
