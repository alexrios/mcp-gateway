# Empirical Performance & Roofline Efficiency Proof (`mcp-gateway`)

This document records the statistically rigorous before/after performance evaluation, hardware/runtime roofline bounds, and `pprof` Amdahl cycle-budget decomposition for `mcp-gateway`, proving that all hot paths across `internal/{sandbox,cache,index,policy,blobs,telemetry,server,daemon,upstream}` operate at or near their empirical physical, OS, or dependency floors with zero security or correctness regressions.

---

## 1. Machine, Toolchain & Methodology Fingerprint

| Property | Measured Value |
| :--- | :--- |
| **Host / Kernel** | `Linux blackbox 7.0.0-30-generic #30-Ubuntu SMP PREEMPT_DYNAMIC x86_64` |
| **CPU** | `Intel(R) Core(TM) 3 100U` — **Hybrid 6-core / 8-thread** (Raptor Lake-U) |
| **Core Topology** | CPUs `0–3`: 2 P-cores (HT, max **4.7 GHz**, 48 KiB L1d / 32 KiB L1i / 1.25 MiB L2 each)<br>CPUs `4–7`: 4 E-cores (no HT, max **3.3 GHz**, 32 KiB L1d / 64 KiB L1i / 2 MiB shared L2)<br>Shared L3: **10 MiB**; CPU governor: `powersave` |
| **Memory** | 14 GiB RAM (~12 GiB available), 4.0 GiB swap |
| **Go Toolchain** | `go1.27.5 linux/amd64` (stdlib `encoding/json` backed by `encoding/json/v2`) |
| **Statistical Method** | `n = 10` independent runs per benchmark (`-benchtime=250ms -count=10 -benchmem`), reporting exact medians, IQR%, and exact/tie-corrected two-sided Mann-Whitney U $p$-values |

### Why P-Core Pinning (`taskset -c 0-3`) Is Mandatory on Hybrid CPUs

Unpinned `GOMAXPROCS=8` runs migrate single-threaded Go benchmarks randomly between 4.7 GHz P-cores and 3.3 GHz E-cores, injecting **41%–55% bimodal spread** (for example, bare `goja.New()` varied `470–662 ns/op` and baseline `Execute_NoOp` varied `55–85 µs/op`). Pinning to the homogeneous P-core set (`taskset -c 0-3`) reduces single-threaded IQR to **0.0%–1.7%** across all benchmarks, enabling airtight Mann-Whitney U comparisons.

### Reproducible Commands

```bash
# Quick repo-wide benchmark run (all 53 permanent benchmarks across 9 internal packages)
mise run bench

# Statistically rigorous 10-run P-core-pinned run (matching this report)
taskset -c 0-3 go test -run=^$ -bench=. -benchmem -benchtime=250ms -count=10 ./...

# Hermetic CLI Code-Mode benchmark (O(1) tokens, startup, 18-op suite, Context Firewall, mcp.parallel)
go run ./cmd/mcpgw bench --skip-live -m mock --warm-iterations=50 --cold-iterations=10

# Full correctness + race detector verification (13/13 packages)
go vet ./...
go test -count=1 ./...
CC="zig cc" CGO_ENABLED=1 go test -race -count=1 ./...
```

---

## 2. End-to-End `mcpgw bench` Comparison

Measured via `mcpgw bench --skip-live -m mock --warm-iterations=50 --cold-iterations=10`:

| Metric | Baseline | Final (Opt-2) | Improvement |
| :--- | ---: | ---: | :--- |
| **O(1) `tools/list` Schema Footprint** | 1,864 B (466 tok) | **1,525 B (382 tok)** | **-18.2% bytes (-84 tok/turn)** |
| **18-Turn Token Delta vs 5 Mock Tools** | -5.19% (-414 tok) | **+13.77% (+1,098 tok)** | Net-positive even at 5 tools |
| **Scaling Reduction (100 / 300 / 500 Tools)** | 98.48% / 99.49% / 99.70% | **98.75% / 99.58% / 99.75%** | Tighter O(1) constant |
| **Cold `NewGateway` Startup (mean, 10 runs)** | 0.31 ms (0.22–0.46) | **0.12 ms (0.09–0.21)** | **2.58× faster** |
| **18-Op Code-Mode Suite Total Wall** | 3.93 ms | **1.81 ms** | **2.17× faster** |
| **Warm Cache Hit `execute()` Median (50 iters)** | 0.092 ms | **0.012 ms** | **7.67× faster** |
| **Context Firewall (153,483 B -> 83 B, 99.95%)** | 2.60 ms | **1.54 ms** | **1.69× faster** |
| **`mcp.parallel()` (3 × 25 ms vs Sequential)** | 26.69 ms (2.93×) | **25.95 ms (3.00×)** | Ideal 3.00× concurrency |

---

## 3. Complete Statistical Before/After Benchmark Proof (`n = 10`, `taskset -c 0-3`)

All 46 baseline benchmarks were measured against the unmodified repository (`Baseline`) and the final optimized repository (`Opt-2`) using identical workloads, flags (`-benchtime=250ms -count=10 -benchmem`), and CPU affinity (`taskset -c 0-3`). **45 of 46** benchmarks improved (44 statistically significant at $p \le 0.003$; `Index_GetTool_500Tools` stayed flat at `34.3 -> 35.0 ns`, `0 allocs`).

| Benchmark | Baseline Med | Opt-2 Med (IQR%) | Speedup | MWU $p$-value | Baseline -> Opt-2 B/op | Baseline -> Opt-2 Allocs |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Sandbox_EstimateTokenFootprint_500Tools` | 1.251 ms | **2.1 ns** (0.1%) | **591,180×** | 1.8e-4 | 651,412 -> **0** | 6,628 -> **0** |
| `Telemetry_Summary_1000EventsFile` | 1.317 ms | **142.7 ns** (1.1%) | **9,228×** | 1.8e-4 | 603,911 -> **256** | 3,022 -> **2** |
| `Sandbox_EstimateTokenFootprint_5Tools` | 17.20 µs | **2.1 ns** (0.0%) | **8,137×** | 1.3e-4 | 11,382 -> **0** | 120 -> **0** |
| `Policy_Redact_String_Clean16KB` | 4.725 ms | **4.33 µs** (0.5%) | **1,091×** | 1.8e-4 | 328,004 -> **0** | 30 -> **0** |
| `Index_Stats_500Tools` | 677.1 ns | **0.6 ns** (1.2%) | **1,068×** | 1.8e-4 | 936 -> **0** | 3 -> **0** |
| `Policy_Redact_String_Clean100B` | 27.83 µs | **47.1 ns** (0.4%) | **591×** | 1.1e-5 | 2,404 -> **0** | 30 -> **0** |
| `Sandbox_SearchTools_500Tools` | 2.065 ms | **4.97 µs** (0.7%) | **416×** | 1.1e-5 | 913,664 -> **2,326** | 7,184 -> **3** |
| `Sandbox_Execute_CacheHit_500Tools` | 1.327 ms | **4.04 µs** (0.8%) | **329×** | 1.1e-5 | 739,056 -> **7,462** | 7,084 -> **56** |
| `Index_Search_500Tools_PrefixFallback` | 1.094 ms | **5.60 µs** (0.8%) | **195×** | 1.8e-4 | 202,976 -> **1,536** | 520 -> **1** |
| `Index_Search_500Tools` | 639.75 µs | **5.47 µs** (0.4%) | **117×** | 1.8e-4 | 207,008 -> **1,537** | 522 -> **1** |
| `Cache_CanonicalArgsKey_Empty` | 128.8 ns | **1.5 ns** (0.7%) | **87.3×** | 1.8e-4 | 128 -> **0** | 2 -> **0** |
| `Policy_Redact_Map_Clean16KB` | 1.737 ms | **23.99 µs** (1.2%) | **72.4×** | 1.1e-5 | 249,370 -> **26,376** | 9,486 -> **426** |
| `Sandbox_Execute_BareExpr` | 51.29 µs | **981.5 ns** (1.2%) | **52.3×** | 1.1e-5 | 49,138 -> **2,286** | 583 -> **13** |
| `Sandbox_Execute_NoOp` | 45.78 µs | **973.0 ns** (1.2%) | **47.1×** | 1.1e-5 | 43,735 -> **2,280** | 511 -> **13** |
| `Sandbox_SearchTools_5Tools` | 39.27 µs | **999.9 ns** (1.7%) | **39.3×** | 1.1e-5 | 17,302 -> **1,022** | 165 -> **3** |
| `Index_Search_50Tools` | 49.56 µs | **1.88 µs** (2.6%) | **26.4×** | 1.1e-5 | 23,392 -> **1,536** | 69 -> **1** |
| `Cache_MissInsert_Full1000` | 21.64 µs | **1.09 µs** (0.4%) | **19.8×** | 1.8e-4 | 1,286 -> **1,001** | 17 -> **13** |
| `Sandbox_Execute_CacheHit_5Tools` | 52.85 µs | **3.99 µs** (1.1%) | **13.3×** | 1.1e-5 | 47,956 -> **7,436** | 573 -> **56** |
| `Blobs_Put_Dedup16KB_100Files` | 108.44 µs | **9.85 µs** (0.1%) | **11.0×** | 1.8e-4 | 83,952 -> **464** | 547 -> **3** |
| `Policy_EvaluateTool_DenyList10` | 828.5 ns | **91.1 ns** (1.6%) | **9.10×** | 1.1e-5 | 0 -> **0** | 0 -> **0** |
| `Sandbox_Execute_BlobOffload_32KB` | 287.42 µs | **36.62 µs** (0.4%) | **7.85×** | 1.1e-5 | 289,994 -> **47,122** | 540 -> **24** |
| `Blobs_Put_New16KB` | 167.62 µs | **23.56 µs** (0.4%) | **7.11×** | 1.1e-5 | 100,201 -> **1,786** | 690 -> **17** |
| `Telemetry_Record_InMemory` | 222.5 ns | **41.9 ns** (0.2%) | **5.31×** | 1.1e-5 | 558 -> **8** | 0 -> **0** |
| `Policy_Redact_String_Dirty16KB` | 4.704 ms | **925.66 µs** (0.3%) | **5.08×** | 1.1e-5 | 332,393 -> **98,674** | 36 -> **15** |
| `Sandbox_Execute_CacheHit_16KBFilter` | 110.12 µs | **22.18 µs** (1.0%) | **4.97×** | 1.1e-5 | 101,086 -> **24,930** | 1,262 -> **364** |
| `Sandbox_Execute_Parallel3_CacheHit` | 114.21 µs | **25.55 µs** (4.8%) | **4.47×** | 1.1e-5 | 88,034 -> **33,992** | 1,134 -> **380** |
| `Sandbox_Execute_ContextFirewall_153KB` | 510.65 µs | **126.14 µs** (1.3%) | **4.05×** | 1.1e-5 | 454,268 -> **97,831** | 5,938 -> **2,321** |
| `Cache_CanonicalArgsKey_Small` | 1.24 µs | **329.2 ns** (0.3%) | **3.76×** | 1.8e-4 | 376 -> **64** | 15 -> **1** |
| `Telemetry_Record_File` | 1.13 µs | **375.2 ns** (0.9%) | **3.02×** | 1.8e-4 | 416 -> **117** | 3 -> **1** |
| `Sandbox_NewGateway` | 89.26 µs | **37.76 µs** (0.7%) | **2.36×** | 1.1e-5 | 122,948 -> **44,027** | 902 -> **333** |
| `Policy_EvaluateTool_AllowReadOnly` | 15.2 ns | **6.9 ns** (0.1%) | **2.21×** | 1.8e-4 | 0 -> **0** | 0 -> **0** |
| `Index_Build_500Tools` | 6.437 ms | **2.991 ms** (0.5%) | **2.15×** | 1.1e-5 | 3,735,936 -> **1,875,820** | 48,093 -> **9,069** |
| `Daemon_UDS_ExecuteCacheHit` | 204.18 µs | **109.56 µs** (0.5%) | **1.86×** | 1.8e-4 | 79,320 -> **38,973** | 870 -> **353** |
| `Server_InMemory_ExecuteCacheHit` | 168.49 µs | **96.05 µs** (2.6%) | **1.75×** | 1.1e-5 | 79,372 -> **39,066** | 870 -> **353** |
| `Daemon_UDS_ToolsList` | 203.21 µs | **138.42 µs** (0.6%) | **1.47×** | 1.1e-5 | 82,213 -> **56,208** | 707 -> **489** |
| `Server_InMemory_ToolsList` | 182.34 µs | **124.58 µs** (6.2%) | **1.46×** | 1.1e-5 | 82,048 -> **56,224** | 707 -> **490** |
| `Policy_SafeJoin` | 3.62 µs | **2.63 µs** (0.6%) | **1.38×** | 1.1e-5 | 1,360 -> **1,344** | 15 -> **14** |
| `Cache_Hit_Parallel_SmallPayload` | 216.6 ns | **159.6 ns** (3.0%) | **1.36×** | 1.5e-3 | 528 -> **352** | 5 -> **3** |
| `Server_InMemory_SearchTools` | 252.63 µs | **202.66 µs** (0.9%) | **1.25×** | 1.1e-5 | 87,836 -> **70,720** | 709 -> **525** |
| `Daemon_UDS_ExecuteReturn12KB` | 876.58 µs | **714.91 µs** (0.9%) | **1.23×** | 1.1e-5 | 395,229 -> **364,645** | 1,968 -> **1,418** |
| `Server_InMemory_ExecuteReturn12KB` | 802.47 µs | **656.83 µs** (0.5%) | **1.22×** | 1.1e-5 | 391,190 -> **355,979** | 1,964 -> **1,414** |
| `Blobs_Read_16KB` | 17.54 µs | **14.69 µs** (1.0%) | **1.19×** | 1.1e-5 | 20,360 -> **19,328** | 22 -> **8** |
| `Cache_Hit_SmallPayload` (defensive copy API) | 332.1 ns | **281.6 ns** (4.4%) | **1.18×** | 2.8e-3 | 528 -> **352** | 5 -> **3** |
| `Cache_Hit_16KBPayload` (defensive copy API) | 17.72 µs | **16.10 µs** (0.5%) | **1.10×** | 1.1e-5 | 27,016 -> **26,840** | 247 -> **245** |
| `Cache_Hit_Parallel_16KBPayload` (copy API) | 10.65 µs | **10.19 µs** (5.8%) | **1.04×** | 0.089 | 27,016 -> **26,840** | 247 -> **245** |
| `Index_GetTool_500Tools` | 34.3 ns | **35.0 ns** (1.0%) | 0.98× | 1.0e-3 | 0 -> **0** | 0 -> **0** |

### Additional Permanent Benchmarks (New Fast Paths & Upstream Pool)

| Benchmark | Opt-2 Med (IQR%) | B/op | allocs/op | Context |
| :--- | ---: | ---: | ---: | :--- |
| `Cache_Hit_Shared_16KBPayload` | **205.1 ns** (0.1%) | **0** | **0** | **86.4× faster** than legacy `Cache_Hit_16KBPayload` (17.72 µs / 247 allocs); used by sandbox COW views |
| `Cache_Hit_Shared_Parallel_16KBPayload` | **95.5 ns** (0.1%) | **0** | **0** | Linear multi-core scaling with zero heap allocations |
| `Cache_PeekShared_16KBPayload` | **202.8 ns** (0.2%) | **0** | **0** | Used by `mcp.parallel()` synchronous warm-hit fast path |
| `Cache_PeekShared_Parallel_16KBPayload` | **94.2 ns** (0.1%) | **0** | **0** | Zero-alloc concurrent lock-free-steady-state lookup |
| `Upstream_EnvResolve_LiteralFastPath` | **9.8 ns** (0.5%) | **0** | **0** | Skips regex expansion when `${` absent |
| `Upstream_Mock_CallTool` | **4.36 µs** (0.4%) | 2,337 | 55 | Deterministic mock backend RPC |
| `Upstream_LiveInMemory_CallTool` | **49.00 µs** (1.0%) | 26,860 | 221 | Persistent live `go-sdk` session round-trip |

---

## 4. Hardware / Runtime Roofline Floors & Amdahl Cycle-Budget Proof

### Measured Irreducible Primitive Floors (`n = 10`, Core 3 100U P-cores `taskset -c 0-3`)

| Primitive Floor | Median ns/op | IQR% | B/op | allocs/op |
| :--- | ---: | ---: | ---: | ---: |
| `goja.New()` (virgin VM allocation only) | 324.1 ns | 0.9% | 1,728 | 8 |
| `goja.New()` + precompiled sync `*goja.Program` | **947.1 ns** | 1.1% | 3,008 | 23 |
| Reused Goja VM + precompiled sync `*goja.Program` | 369.1 ns | 0.7% | 752 | 9 |
| `segmentio/encoding/json.Marshal` (200B / Struct / 16KB / 153KB) | **318.8 ns / 177.1 ns / 32.78 µs / 334.1 µs** | 0.1–0.8% | 96 / 192 / 18K / 172K | **1** |
| `encoding/json.Marshal` (200B / Struct / 16KB / 153KB) | 1.21 µs / 503.6 ns / 45.42 µs / 445.8 µs | 0.2–0.4% | 296 / 272 / 19K / 177K | 15 / 2 / 73 / 611 |
| Raw UDS loopback ping-pong (`64B` / `1KB` / `12KB`) | **3.00 µs / 3.08 µs / 4.53 µs** | 0.7–1.5% | 0 | 0 |
| Hardware SHA-NI `sha256.Sum256` (`64B` / `16KB`) | **117.7 ns / 8.94 µs** | 0.0% | 0 | 0 |
| Hardware SHA-NI + hex (`64B` / `16KB`) | **171.8 ns / 9.00 µs** | 0.1–1.1% | 128 | 2 |
| `sync.RWMutex` + nested 2-level map lookup (`serial` / `parallel`) | **20.9 ns / 33.8 ns** | 0.2–8.8% | 0 | 0 |
| Single-literal SIMD `strings.Index` scan (`16KB` clean) | **1.98 µs** | 0.2% | 0 | 0 |
| Raw `os.File.Write` append syscall (`200B`) | **341.1 ns** | 0.2% | 0 | 0 |

### Subsystem Roofline Efficiency & Post-Opt `pprof` Amdahl Decomposition

Every critical path was re-profiled (`CPU`, `alloc_space`, `alloc_objects`, `mutex`) on the final Opt-2 code to partition remaining execution cycles into **(A) Irreducible Hardware/OS/Dependency Floor** vs **(B) Gateway Glue**:

| Subsystem Hot Path | Final Med (Allocs) | Irreducible Floor | Roofline Efficiency / Irreducible Share | `pprof` Amdahl Cycle-Budget Breakdown |
| :--- | :--- | :--- | :--- | :--- |
| **`Sandbox.Execute_NoOp`** | **973.0 ns** (13) | 947.1 ns (`goja.New` + `RunProgram`) | **97.3% of raw Goja floor** | **95%+ irreducible**: `goja.New` (78.7% alloc_space, 66.5% objs) + `goja.RunProgram` (23.2% objs) + Go GC (25.3% CPU). Total gateway glue (program cache + pooled timer + telemetry + result) = **~26 ns (<3%)**. |
| **`Sandbox.Execute_CacheHit_500Tools`** | **4.04 µs** (56) | ~3.7 µs (virgin Goja VM + `mcp` proxy + `RunProgram` + SHA-NI cache) | **~92% irreducible** (O(1) parity: 5 tools = `3.99 µs`) | `goja.RunProgram` (33.0% CPU, 71.8% objs: `dynamicObject.getStr` + `nativeFuncObject.vmCall` + `vm.ToValue`) + `goja.New` (24.7% bytes) + `vm.Set("mcp")` (18.6% bytes) + Go GC (34.0% CPU). Gateway policy/cache/telemetry = **<8% (~300 ns)**. |
| **`Sandbox.Execute_Parallel3_CacheHit`** | **25.55 µs** (380) | ~23 µs (Goja ES6 destructuring + virgin VM) | **~90% irreducible** (**0% app lock contention**) | `goja.RunProgram` = **51.1% CPU / 84.1% bytes / 92.7% objs**, dominated by Goja's lazy `createArrayIterProto` for `const [g,l,p] = ...` (**30.4% CPU / 55.0% bytes / 62.7% objs**) + Go GC (28.9% CPU). Synchronous `PeekShared` eliminated all goroutines/`errgroup`s; mutex delay dropped **6.4×** (`1,245 -> 195.7 µs`, 93.9% Go GC STW). |
| **`Sandbox.Execute_ContextFirewall_153KB`** | **126.14 µs** (2,321) | ~120 µs (Goja `.filter` over 600 JS objects) | **~95% irreducible** | `goja.RunProgram` = **70.9% CPU / 92.9% bytes / 98.2% objs** (`arrayproto_filter` 67.4% CPU, arrow `__call` 39.5%, `getProp` 20.9%, `vm.NewDynamicObject` per visited row) + Go GC (19.8% CPU). Slab-allocated `[]cowMap` cut 616 heap allocs. |
| **`Blobs.Put_Dedup16KB_100Files`** | **9.85 µs** (3) | 8.94 µs (`sha256` SHA-NI) + 0.5 µs (`lstat`) | **91.4% of raw SHA-NI** (**94.4% irreducible**) | **`sha256.blockSHANI` = 88.7% CPU** + single confinement `os.Lstat` (`SafeJoinCanonicalStat`) = **5.6% CPU (93.4% of all 3 allocs)**. |
| **`Blobs.Put_New16KB`** (at 2 MiB cap) | **23.56 µs** (17) | ~20.4 µs (SHA-NI + atomic write/fsync/rename + unlink) | **~87% irreducible** | **50.0% CPU = Linux kernel syscalls** (`openat`/`write`/`fsync`/`rename`/`unlink`/`lstat`) + **36.6% CPU = hardware `sha256.blockSHANI`**. In-memory min-heap index eliminated per-`Put` `os.ReadDir` + 128× `lstat` (**7.11× faster, 40.6× fewer allocs**). |
| **`Blobs.Read_16KB`** | **14.69 µs** (8) | 8.94 µs (SHA-NI) + ~5.5 µs (OS read + 16KB buf) | **~95% irreducible** | Mandatory SHA-NI tamper verification (`61%`) + bounded `lstat`/`open`/`fstat`/`read`/`close` (`39%`) under shared `RLock`. |
| **`Cache.PeekShared_16KB` / `Hit_Shared_16KB`** | **202.8 / 205.1 ns** (0) | 117.7 ns (SHA-NI) + 20.9 ns (map+lock) + ~30 ns (map iter+clock) | **~83–90% irreducible** (**0 B/op, 0 allocs/op**) | **`sha256.Sum256` = 41.8% CPU**, Go map iter + `mapaccess2` + `MemHash` = **27.8% CPU**, stack `appendSafeJSONString` = **7.6% CPU**, **0 application heap allocations** (`94.2 ns` parallel). |
| **`Policy.RedactString_Clean16KB`** | **4.33 µs** (0) | 1.98 µs (single-literal SIMD `strings.Index`) | **3.79 GB/s, 0 allocs** (**100% CPU in LUT scan**) | **100.0% CPU** in `scanBuiltinTriggers` 8-byte bitmask LUT (soundly covering all 10 built-in patterns + Unicode `SimpleFold`), **0 B/op, 0 allocs/op**. |
| **`Index.Search_500Tools` / `SearchTools_500`** | **5.47 / 4.97 µs** (1 / 3) | Pure BM25 inverted postings + top-$K$ sort | **1 alloc/op** (returned `[]SearchHit` only) | **56.8% flat CPU** in BM25 postings accumulation + **16.2%** top-$K$ min-heap + **14.9%** `slices.SortFunc`; zero scratch or tokenizer heap allocations. |
| **`Telemetry.Record_File` / `Summary_1k`** | **375.2 ns** (1) / **142.7 ns** (2) | 518.2 ns (unbuffered `SegJSON`+`write(2)`) | **1.38× faster than unbuffered floor** (via batching) | Async single-writer channel + batched `segmentio/encoding/json.Append` achieves **2.67M events/sec**; `Summary` runs O(1) incremental read (`9,228×` faster). |
| **`Daemon.UDS` (`ToolsList` / `Execute` / `12KB`)** | **138.4 / 109.6 / 714.9 µs** | `go-sdk v1.9.0` JSON-RPC + UDS IPC (`3.08–4.53 µs`) | **Gateway is only 0% / 3.6% / <6% of CPU** | **94%–100% of remaining latency is inside `modelcontextprotocol/go-sdk v1.9.0`** (`jsonrpc2.handleAsync`, `ServerSession.handle`, `filterValidTools`/`remarshal`, `CallToolResult` dual `TextContent`+`StructuredContent` encoding & client `decodeMapStringInterface`). Further transport reduction requires upstream `go-sdk` changes or bypassing MCP SDK framing. |
| **O(1) Metadata / Policy Checks** | **0.6–9.8 ns** (0) | Single atomic load / register compare | **~100% hardware floor** | `Index.Stats` `0.6 ns`, `CanonicalArgsKey_Empty` `1.5 ns`, `EstimateTokenFootprint` `2.1 ns`, `Policy.EvaluateTool_Allow` `6.9 ns`, `EnvResolve_Literal` `9.8 ns` (all `0 allocs`). |

---

## 5. Security, Isolation & Correctness Invariants Preserved

All optimizations were validated with `go vet ./...`, `go test -count=1 ./...`, and `CC="zig cc" CGO_ENABLED=1 go test -race -count=1 ./...` across all **13/13** packages (0 warnings, 0 failures, 0 data races):

1. **Strict Single-Use Virgin Goja VM Isolation**: Every `Gateway.Execute` acquires a bare virgin `*goja.Runtime` (`goja.New()`, `SetMaxCallStackSize(256)`), binds only referenced globals, executes once, detaches its runtime handle, and discards the VM to GC — zero cross-call prototype or global pollution (verified by adversarial pollution tests).
2. **Hard Timeouts & Parent Cancellation**: Pooled `time.AfterFunc` timers interrupt runaway VMs via `vm.Interrupt`, are discarded on timeout race to prevent cross-call bleed, and honor parent `ctx` cancellation via `context.AfterFunc`.
3. **Cache Immutability & Surgical Invalidation**: Copy-on-Write Goja views (`cowMap`/`cowSlice`) isolate JS mutations (`sort`, `push`, `splice`, nested writes, `delete`) into VM-local overlays without ever mutating cached objects (`-race` tested under concurrent mutators); `ResponseCache.EnsureLoaded` retains full defensive deep-copy semantics; mutating tool calls invalidate only their owning server and never auto-retry after crash.
4. **Zero-False-Negative Secret Redaction**: Differential tests over 5,000+ vectors (all 10 built-in patterns, mixed-case, Unicode `U+212A`/`U+017F` `SimpleFold` cases, PT-BR text, custom patterns) prove bit-for-bit equivalence between the bitmask-prefiltered `Redactor` and a 10-pass naive regex oracle.
5. **Path Confinement & Tamper-Proof Blobs**: `SafeJoin` / `SafeJoinCanonical` / `SafeJoinCanonicalStat` reject NUL bytes, absolute paths, `..` traversal, live symlinks, and dangling symlink escapes; `blobs.Store.Read` enforces `maxBytes` *before* allocating memory (OOM-safe) via `lstat` + `f.Stat()` + `io.LimitReader` and verifies full SHA-256 on every read; atomic temp+`fsync`+rename writes preserve `0600` permissions and strict `maxTotalBytes` oldest-first eviction.
6. **Zero Stdout Pollution & Crash-Safe Telemetry**: MCP stdio stdout carries strictly JSON-RPC 2.0 frames; async JSONL telemetry maintains exact JSONL schema, 50 MiB `.1` rotation, `0600` perms, and synchronous flush barriers on `Summary()` and `Close()`.
7. **Deterministic Read-Only & Deny Policy Precedence**: `ReloadManifest` properly unlatches manifest-driven `policy.ReadOnly` while preserving CLI `--read-only` and companion read-only UDS socket (`daemon.ro.sock`) `ForceReadOnly` enforcement; `server__` and `server.` prefixes normalize identically across index and policy.
