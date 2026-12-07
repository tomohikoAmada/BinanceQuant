/**
 * M-WB5 5.2 / 5.4 Settings, Diagnostics, Isolated Benchmark, In-App Glossary & Notices Page:
 * - Appearance 3-state selector (system / light / dark — syncs native window titlebar!)
 * - Toolchain Diagnostics (`diagnose_toolchain`)
 * - Cache & SQLite v4 Index Inventory
 * - Independent Benchmark (moved cleanly OUT of Data business page per C13!)
 * - In-App Glossary (`GLOSSARY_ITEMS`)
 * - About & Third-Party Open-Source Licenses (Lightweight Charts Apache 2.0 + React/Zustand/TanStack/Radix MIT)
 */
import React, { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useWorkbenchStore } from "../stores/workbenchStore";
import { useToastStore } from "../stores/toastStore";
import {
  diagnoseToolchain,
  inspectIndexInventory,
  listBenchmarkSuites,
  runIsolatedBenchmark,
} from "../tauri/commands";
import { queryKeys } from "../queries/keys";
import { GLOSSARY_ITEMS } from "../i18n/zhCN";
import type { BenchmarkReport, ThemePreference } from "../types";
import { sanitizeError } from "../utils/format";

export const SettingsPage: React.FC = () => {
  const {
    dataRoot,
    revisionId,
    themePref,
    themeResolved,
    setTheme,
  } = useWorkbenchStore();
  const { pushSuccess, pushError } = useToastStore();

  const [selectedSuite, setSelectedSuite] = useState("sqlite_index_1m_synthetic");
  const [benchRunning, setBenchRunning] = useState(false);
  const [benchReport, setBenchReport] = useState<BenchmarkReport | null>(null);

  const diagQuery = useQuery({
    queryKey: queryKeys.toolchain(),
    queryFn: diagnoseToolchain,
  });

  const invQuery = useQuery({
    queryKey: queryKeys.indexInventory(dataRoot, revisionId),
    queryFn: () => inspectIndexInventory(dataRoot, revisionId),
    enabled: Boolean(dataRoot),
  });

  const suitesQuery = useQuery({
    queryKey: queryKeys.benchmarkSuites(),
    queryFn: listBenchmarkSuites,
  });

  const handleRunBench = async () => {
    setBenchRunning(true);
    try {
      const rep = await runIsolatedBenchmark({ suite: selectedSuite });
      setBenchReport(rep);
      pushSuccess(`独立基准 ${rep.suite} 已完成`);
    } catch (e) {
      pushError(sanitizeError(e, "BENCHMARK_ERROR"));
    } finally {
      setBenchRunning(false);
    }
  };

  return (
    <div className="col" data-testid="settings-page">
      {/* Appearance */}
      <section className="card col">
        <div className="card-head">
          <h2>外观主题</h2>
          <span className="sub">当前生效：{themeResolved === "dark" ? "深色" : "浅色"}</span>
        </div>
        <div className="segmented" role="radiogroup" aria-label="外观主题选择">
          {(
            [
              ["system", "跟随系统"],
              ["light", "浅色"],
              ["dark", "深色"],
            ] as Array<[ThemePreference, string]>
          ).map(([pref, label]) => (
            <button
              key={pref}
              role="radio"
              aria-checked={themePref === pref}
              aria-pressed={themePref === pref}
              data-testid={`theme-${pref}`}
              onClick={() => setTheme(pref)}
            >
              {label}
            </button>
          ))}
        </div>
      </section>

      {/* Toolchain Diagnostics */}
      <section className="card col">
        <div className="card-head">
          <h2>工具链诊断</h2>
          <button className="sm" onClick={() => void diagQuery.refetch()}>重新检查</button>
        </div>
        <table className="wb-table">
          <thead><tr><th>组件</th><th>状态</th><th>解析路径</th><th>说明</th></tr></thead>
          <tbody>
            {(diagQuery.data?.items ?? []).map((item) => (
              <tr key={item.name}>
                <td>{item.name}</td>
                <td><span className={`tag ${item.ok ? "ok" : "err"}`}>{item.ok ? "正常" : "缺失"}</span></td>
                <td className="mono">{item.resolved_path || "—"}</td>
                <td className="sub">{item.detail}{item.remediation ? ` · 建议：${item.remediation}` : ""}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>

      {/* Cache & SQLite Index */}
      <section className="card col">
        <div className="card-head"><h2>缓存与本地 SQLite v4 索引</h2></div>
        <div className="sub mono">索引路径：{invQuery.data?.index_path ?? "—"}</div>
        <div className="row">
          <span className="tag info">Schema v{invQuery.data?.schema_version ?? "—"}</span>
          <span className="mono">成交 {(invQuery.data?.trades_count ?? 0).toLocaleString()}</span>
          <span className="mono">报价 {(invQuery.data?.quotes_count ?? 0).toLocaleString()}</span>
          <span className="mono">盘口帧 {(invQuery.data?.l2_frames_count ?? 0).toLocaleString()}</span>
        </div>
      </section>

      {/* Independent Benchmark (Moved out of Data page per C13!) */}
      <section className="card col" data-testid="settings-benchmark">
        <div className="card-head">
          <h2>独立性能基准（隔离缓存目录 · 零业务目录副作用）</h2>
        </div>
        <div className="row">
          <select value={selectedSuite} onChange={(e) => setSelectedSuite(e.target.value)}>
            {(suitesQuery.data ?? []).map((s) => (
              <option key={s.id} value={s.id}>{s.id} — {s.description} ({s.data_origin})</option>
            ))}
          </select>
          <button className="primary" disabled={benchRunning} onClick={() => void handleRunBench()} data-testid="btn-run-bench">
            {benchRunning ? "基准运行中…" : "运行独立基准"}
          </button>
        </div>
        {benchReport && (
          <div className="card" style={{ background: "var(--surface-2)" }}>
            <div className="row" style={{ justifyContent: "space-between" }}>
              <strong>{benchReport.suite}</strong>
              <span className={`tag ${benchReport.semantic_verified && benchReport.within_budget ? "ok" : "err"}`}>
                {benchReport.data_origin} · {benchReport.within_budget ? "达标" : "超预算"}
              </span>
            </div>
            <div className="sub mono">
              冷建 {benchReport.cold_build_ms.toFixed(1)} ms · 缩放 p50 {benchReport.query_stats.p50_ms.toFixed(1)} ms / p95 {benchReport.query_stats.p95_ms.toFixed(1)} ms · {benchReport.budget_note}
            </div>
          </div>
        )}
      </section>

      {/* In-App Glossary (M-WB5 5.4) */}
      <section className="card col" data-testid="settings-glossary">
        <div className="card-head"><h2>术语帮助</h2></div>
        <div className="col">
          {GLOSSARY_ITEMS.map((g) => (
            <div key={g.id} style={{ borderBottom: "1px solid var(--border)", paddingBottom: 6 }}>
              <strong>{g.term}</strong> <span className="sub mono">({g.technicalName})</span>
              <div className="sub">{g.summary}</div>
            </div>
          ))}
        </div>
      </section>

      {/* About & Licenses */}
      <section className="card col">
        <div className="card-head"><h2>关于与第三方开源许可</h2></div>
        <div className="sub">
          BinanceResearchWorkbench · 图表由 TradingView Lightweight Charts v5.3.0 (Apache License 2.0) 提供支持；界面基于 React 19、Zustand、TanStack Query / Virtual、Radix UI Primitives (MIT) 与 Tauri 2 构建。完整声明见随包 <code>THIRD_PARTY_NOTICES.md</code>。
        </div>
      </section>
    </div>
  );
};
