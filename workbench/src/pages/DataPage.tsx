/**
 * M-WB3 Data, Coverage Heatmap & Local File Import Page (3.1 / 1.5 / C2 / C13):
 * - First-launch 3 onboarding cards when directory is empty ("打开本地目录" / "下载数据" / "导入文件")
 * - Coverage Heatmap (Symbol × Partition Date × Stream: verified / partial / missing / corrupted)
 *   clicking a cell opens Market or pre-fills Download Wizard!
 * - Virtualized (`@tanstack/react-virtual`) exported files table
 * - Independent Benchmark has been cleanly moved out to SettingsPage (C13).
 */
import React, { useMemo, useRef } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useVirtualizer } from "@tanstack/react-virtual";
import { useWorkbenchStore } from "../stores/workbenchStore";
import { useToastStore } from "../stores/toastStore";
import {
  inspectDataRoot,
  mcpCallTool,
  pickFilesDialog,
  pickFolderDialog,
  startImportTask,
  startScanTask,
} from "../tauri/commands";
import { queryKeys } from "../queries/keys";
import { formatBytes, type PartitionSummary } from "../types";
import { sanitizeError } from "../utils/format";
import { streamLabel } from "../i18n/zhCN";

export const DataPage: React.FC = () => {
  const {
    cfg,
    dataRoot,
    workspaceRoot,
    revisionId,
    online,
    setDataRoot,
    setRevisionId,
    setMarketSymbol,
    setPage,
    openDownloadWizard,
    setTaskDrawerOpen,
    setAdvancedQueryOpen,
  } = useWorkbenchStore();
  const { pushSuccess, pushError } = useToastStore();
  const qc = useQueryClient();
  const filesParentRef = useRef<HTMLDivElement | null>(null);

  const rootQuery = useQuery({
    queryKey: queryKeys.dataRoot(dataRoot, !online),
    queryFn: () => inspectDataRoot(dataRoot, !online),
    enabled: Boolean(dataRoot),
  });

  const insp = rootQuery.data;
  const isEmpty = !insp || (insp.indexed_chunks_total === 0 && insp.exported_files.length === 0);

  const exportedFiles = insp?.exported_files ?? [];
  const fileVirtualizer = useVirtualizer({
    count: exportedFiles.length,
    getScrollElement: () => filesParentRef.current,
    estimateSize: () => 34,
    overscan: 8,
  });

  const heatmapCells = useMemo(() => {
    const parts = insp?.partitions ?? [];
    return parts.map((p: PartitionSummary) => {
      let cls: "verified" | "partial" | "missing" | "corrupted" = "missing";
      let badge = "缺失";
      if (p.corrupted_chunks > 0) {
        cls = "corrupted";
        badge = `损坏 ${p.corrupted_chunks}`;
      } else if (p.indexed_chunks > 0 && p.verified_chunks >= p.indexed_chunks) {
        cls = "verified";
        badge = `已校验 ${p.verified_chunks}`;
      } else if (p.verified_chunks > 0) {
        cls = "partial";
        badge = `${p.verified_chunks}/${p.indexed_chunks}`;
      }
      return { part: p, cls, badge };
    });
  }, [insp]);

  const handleOpenDir = async () => {
    const picked = await pickFolderDialog("选择本地数据根目录", dataRoot);
    if (picked) {
      setDataRoot(picked);
      pushSuccess(`已切换数据目录：${picked}`);
    }
  };

  const handleImportFiles = async () => {
    const files = await pickFilesDialog("选择本地行情导出文件 (JSONL / CSV)", dataRoot);
    if (files.length === 0) return;
    try {
      await startImportTask({ dataRoot, revisionId, filePaths: files, appendExisting: true });
      pushSuccess(`已提交 ${files.length} 个文件的本地建索引任务`);
      setTaskDrawerOpen(true);
    } catch (e) {
      pushError(sanitizeError(e, "IMPORT_TASK_ERROR"));
    }
  };

  const handleVerifyArchive = async () => {
    if (!cfg) return;
    try {
      await mcpCallTool({
        server: "recorder",
        cfg,
        dataRoot,
        workspaceRoot,
        toolName: "manage_local_cache",
        arguments: { action: "inspect", verify: true, offline: true },
      });
      await startScanTask(dataRoot, true);
      pushSuccess("已启动本地归档逐字节校验与目录扫描");
      setTaskDrawerOpen(true);
      void qc.invalidateQueries({ queryKey: queryKeys.dataRoot(dataRoot, !online) });
    } catch (e) {
      pushError(sanitizeError(e, "VERIFY_ARCHIVE_ERROR"));
    }
  };

  return (
    <div className="col" data-testid="data-page">
      {/* Directory Summary Header */}
      <div className="card col">
        <div className="card-head">
          <div>
            <h2>本地数据目录与覆盖</h2>
            <div className="sub mono">
              {dataRoot || "未选择目录"} · 修订 {insp?.revision_id ?? "—"} · 清单校验{" "}
              {insp?.manifest_sha_verified ? "通过" : "未校验"}
            </div>
          </div>
          <div className="row">
            <button className="sm" onClick={() => void handleOpenDir()}>打开本地目录</button>
            <button className="sm" onClick={() => void handleVerifyArchive()}>校验归档</button>
            <button className="sm" onClick={() => void handleImportFiles()}>导入本地文件</button>
            <button className="sm" onClick={() => setAdvancedQueryOpen(true)}>高级端点查询</button>
            <button className="sm primary" onClick={() => openDownloadWizard()}>下载数据</button>
          </div>
        </div>

        {rootQuery.isLoading ? (
          <div className="col">
            <div className="skeleton" style={{ width: "60%" }} />
            <div className="skeleton" style={{ width: "40%" }} />
          </div>
        ) : (
          <div className="row">
            <div className="card" style={{ flex: 1, padding: 8 }}>
              <div className="sub">已校验块</div>
              <strong className="mono">{(insp?.verified_chunks_total ?? 0).toLocaleString()} / {(insp?.indexed_chunks_total ?? 0).toLocaleString()}</strong>
            </div>
            <div className="card" style={{ flex: 1, padding: 8 }}>
              <div className="sub">缺失 / 损坏</div>
              <strong className="mono">{insp?.missing_chunks_total ?? 0} / {insp?.corrupted_chunks_total ?? 0}</strong>
            </div>
            <div className="card" style={{ flex: 1, padding: 8 }}>
              <div className="sub">可桥接盘口块</div>
              <strong className="mono">{insp?.book_bridgeable_chunks_total ?? 0}</strong>
            </div>
            <div className="card" style={{ flex: 1, padding: 8 }}>
              <div className="sub">本地归档占用</div>
              <strong className="mono">{formatBytes(insp?.disk_usage?.recorder_bytes ?? 0)}</strong>
            </div>
            <div className="card" style={{ flex: 1, padding: 8 }}>
              <div className="sub">忽略未完成文件 (.partial)</div>
              <strong className="mono">{insp?.partial_files_ignored ?? 0}</strong>
            </div>
          </div>
        )}
      </div>

      {/* First-Launch Onboarding Cards (M-WB1 1.5) */}
      {isEmpty && !rootQuery.isLoading && (
        <div className="onboarding-grid" data-testid="onboarding-cards">
          <div className="card col">
            <h3>1. 打开本地目录</h3>
            <div className="sub">选择已下载的本地行情目录，直接读取不可变修订清单与只读索引。</div>
            <button className="primary" onClick={() => void handleOpenDir()}>打开本地目录</button>
          </div>
          <div className="card col">
            <h3>2. 下载数据</h3>
            <div className="sub">按市场、交易对、数据流和时间窗预览流量并安全下载归档。</div>
            <button className="primary" onClick={() => openDownloadWizard()}>下载数据</button>
          </div>
          <div className="card col">
            <h3>3. 导入本地文件</h3>
            <div className="sub">导入已有的 JSONL 或 CSV 导出文件，立即建立本地行情索引。</div>
            <button onClick={() => void handleImportFiles()}>导入文件</button>
          </div>
        </div>
      )}

      {/* Coverage Heatmap (M-WB3 3.1) */}
      <div className="card col">
        <div className="card-head">
          <h3>本地覆盖热图（标的 × 分区日期 × 流）</h3>
          <div className="row sub">
            <span className="tag ok">已校验</span>
            <span className="tag warn">部分覆盖</span>
            <span className="tag neutral">缺失</span>
            <span className="tag err">损坏</span>
          </div>
        </div>
        {heatmapCells.length > 0 ? (
          <div
            className="heatmap-grid"
            style={{ gridTemplateColumns: "repeat(auto-fill, minmax(180px, 1fr))" }}
            data-testid="coverage-heatmap"
          >
            {heatmapCells.map(({ part, cls, badge }, idx) => (
              <button
                key={`${part.partition_id}-${part.symbol}-${part.stream}-${idx}`}
                className={`heat-cell ${cls}`}
                onClick={() => {
                  if (cls === "verified") {
                    if (insp?.revision_id) setRevisionId(insp.revision_id);
                    setMarketSymbol(part.market.toLowerCase().includes("spot") ? "SPOT" : "USD_M", part.symbol);
                    setPage("market");
                  } else {
                    openDownloadWizard({
                      market: part.market,
                      symbol: part.symbol,
                      streams: [part.stream],
                    });
                  }
                }}
                title={cls === "verified" ? "点击直接在行情工作区打开" : "点击补齐下载该分区数据"}
              >
                <div style={{ fontWeight: 600 }}>{part.symbol} · {streamLabel(part.stream)}</div>
                <div className="mono" style={{ fontSize: 10 }}>{part.partition_id} · {badge}</div>
              </button>
            ))}
          </div>
        ) : (
          <div className="sub">当前目录暂无分区覆盖记录，可通过「下载数据」获取。</div>
        )}
      </div>

      {/* Virtualized Exported Files Table */}
      <div className="card col">
        <div className="card-head">
          <h3>本地导出文件 ({exportedFiles.length})</h3>
        </div>
        <div ref={filesParentRef} style={{ height: 180, overflow: "auto", border: "1px solid var(--border)", borderRadius: 6 }}>
          <div style={{ height: `${fileVirtualizer.getTotalSize()}px`, position: "relative" }}>
            {fileVirtualizer.getVirtualItems().map((vRow) => {
              const f = exportedFiles[vRow.index];
              return (
                <div
                  key={f.file_path}
                  style={{
                    position: "absolute",
                    top: 0,
                    left: 0,
                    width: "100%",
                    height: `${vRow.size}px`,
                    transform: `translateY(${vRow.start}px)`,
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    padding: "0 10px",
                    borderBottom: "1px solid var(--border)",
                  }}
                >
                  <span className="mono">{f.file_name}</span>
                  <span className="sub mono">
                    {f.market ?? "—"} {f.symbol ?? ""} · {formatBytes(f.size_bytes)} · ~{f.row_count_estimate} 行
                  </span>
                  <button
                    className="sm"
                    onClick={() =>
                      void startImportTask({
                        dataRoot,
                        revisionId: insp?.revision_id ?? revisionId,
                        filePaths: [f.file_path],
                        market: f.market ?? undefined,
                        symbol: f.symbol ?? undefined,
                        appendExisting: true,
                      }).then(() => {
                        pushSuccess(`已提交索引导入：${f.file_name}`);
                        setTaskDrawerOpen(true);
                      })
                    }
                  >
                    导入索引
                  </button>
                </div>
              );
            })}
            {exportedFiles.length === 0 && <div className="sub" style={{ padding: 12 }}>目录中暂无独立导出的 JSONL / CSV 文件。</div>}
          </div>
        </div>
      </div>
    </div>
  );
};
