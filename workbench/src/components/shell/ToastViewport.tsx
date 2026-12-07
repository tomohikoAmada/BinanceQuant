/**
 * Unified Toast & expandable UiError viewport (M-WB1 1.6 / C6).
 */
import React, { useState } from "react";
import { useToastStore, type ToastItem } from "../../stores/toastStore";

const ToastRow: React.FC<{ item: ToastItem; onDismiss: (id: string) => void }> = ({ item, onDismiss }) => {
  const [expanded, setExpanded] = useState(false);

  const handleCopy = () => {
    const txt = item.error ? `[${item.error.code}] ${item.error.summary}\n${item.error.detail}` : item.summary;
    void navigator.clipboard?.writeText(txt);
  };

  return (
    <div
      className={`toast-card ${item.kind}`}
      role={item.kind === "error" ? "alert" : "status"}
      aria-live={item.kind === "error" ? "assertive" : "polite"}
    >
      <div className="row" style={{ justifyContent: "space-between", flexWrap: "nowrap" }}>
        <strong style={{ fontSize: 12 }}>{item.summary}</strong>
        <button className="sm" aria-label="关闭提示" onClick={() => onDismiss(item.id)}>
          ✕
        </button>
      </div>
      {item.error && (
        <div style={{ marginTop: 6 }}>
          <div className="row">
            <button className="sm" onClick={() => setExpanded(!expanded)}>
              {expanded ? "收起技术详情" : "展开技术详情"}
            </button>
            <button className="sm" onClick={handleCopy}>
              复制详情
            </button>
          </div>
          {expanded && (
            <pre
              className="mono sub"
              style={{
                marginTop: 6,
                padding: 8,
                background: "var(--surface-2)",
                borderRadius: 4,
                whiteSpace: "pre-wrap",
                wordBreak: "break-all",
                maxHeight: 160,
                overflowY: "auto",
              }}
            >
              [{item.error.code}] {item.error.detail}
            </pre>
          )}
        </div>
      )}
    </div>
  );
};

export const ToastViewport: React.FC = () => {
  const { items, dismiss } = useToastStore();
  if (items.length === 0) return null;
  return (
    <div className="toast-viewport" data-testid="toast-viewport">
      {items.map((item) => (
        <ToastRow key={item.id} item={item} onDismiss={dismiss} />
      ))}
    </div>
  );
};
