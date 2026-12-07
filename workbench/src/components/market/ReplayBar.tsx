/**
 * Smooth Replay Bar (M-WB2 2.5 / A2 / Doc 20):
 * - Visible ONLY in Replay mode (`marketMode === "replay"`).
 * - Continuous slider uses rAF throttling & stays mounted without DOM replacement.
 * - Full keyboard navigation: Space, ←/→, Shift+←/→ (10 steps), Home/End, G (next gap), [ / ] (speed).
 * - Distinguishes pause reasons: manual ("已暂停"), gap ("缺口暂停"), modal ("打开面板时自动暂停").
 */
import React, { useEffect, useRef, useState } from "react";
import { formatNsTimestamp, type TimezoneMode } from "../../types";
import { isoToUtcNs } from "../../utils/format";

export type PauseReason = "manual" | "gap" | "modal";

export interface ReplayBarProps {
  totalSteps: number;
  stepIndex: number;
  cursorNs: string | null;
  timezone: TimezoneMode;
  gapTimestampsNs: string[];
  modalOpen: boolean;
  onSeekStep: (stepIndex: number) => void;
  onSeekTimestamp: (tsNs: string) => void;
}

const SPEEDS = [0.5, 1, 2, 5, 10];

export const ReplayBar: React.FC<ReplayBarProps> = ({
  totalSteps,
  stepIndex,
  cursorNs,
  timezone,
  gapTimestampsNs,
  modalOpen,
  onSeekStep,
  onSeekTimestamp,
}) => {
  const [playing, setPlaying] = useState(false);
  const [pauseReason, setPauseReason] = useState<PauseReason>("manual");
  const [speedIdx, setSpeedIdx] = useState(1); // 1x
  const [playBy, setPlayBy] = useState<"event" | "time">("event");
  const [jumpInput, setJumpInput] = useState("");
  const [localSlider, setLocalSlider] = useState(stepIndex);
  const rafRef = useRef<number | null>(null);

  useEffect(() => {
    setLocalSlider(stepIndex);
  }, [stepIndex]);

  // Auto-pause when modal opens (Doc 20 requirement)
  useEffect(() => {
    if (modalOpen && playing) {
      setPlaying(false);
      setPauseReason("modal");
    }
  }, [modalOpen, playing]);

  // Playback timer
  useEffect(() => {
    if (!playing || totalSteps <= 1) return;
    const ms = Math.max(40, Math.round(500 / SPEEDS[speedIdx]));
    const timer = window.setInterval(() => {
      const next = stepIndex + 1;
      if (next >= totalSteps) {
        setPlaying(false);
        setPauseReason("manual");
        return;
      }
      if (cursorNs && gapTimestampsNs.includes(cursorNs)) {
        setPlaying(false);
        setPauseReason("gap");
        return;
      }
      onSeekStep(next);
    }, ms);
    return () => window.clearInterval(timer);
  }, [playing, speedIdx, stepIndex, totalSteps, cursorNs, gapTimestampsNs, onSeekStep]);

  // Keyboard shortcuts
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const maxIdx = Math.max(0, totalSteps - 1);
      if (e.code === "Space") {
        e.preventDefault();
        setPlaying((p) => {
          if (p) setPauseReason("manual");
          return !p;
        });
      } else if (e.key === "ArrowRight") {
        e.preventDefault();
        onSeekStep(Math.min(maxIdx, stepIndex + (e.shiftKey ? 10 : 1)));
      } else if (e.key === "ArrowLeft") {
        e.preventDefault();
        onSeekStep(Math.max(0, stepIndex - (e.shiftKey ? 10 : 1)));
      } else if (e.key === "Home") {
        e.preventDefault();
        onSeekStep(0);
      } else if (e.key === "End") {
        e.preventDefault();
        onSeekStep(maxIdx);
      } else if (e.key.toLowerCase() === "g") {
        e.preventDefault();
        const cur = cursorNs ? BigInt(cursorNs) : 0n;
        const nextGap = gapTimestampsNs.find((g) => BigInt(g) > cur);
        if (nextGap) onSeekTimestamp(nextGap);
      } else if (e.key === "[") {
        setSpeedIdx((i) => Math.max(0, i - 1));
      } else if (e.key === "]") {
        setSpeedIdx((i) => Math.min(SPEEDS.length - 1, i + 1));
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [stepIndex, totalSteps, cursorNs, gapTimestampsNs, onSeekStep, onSeekTimestamp]);

  const handleSliderInput = (val: number) => {
    setLocalSlider(val);
    if (rafRef.current !== null) cancelAnimationFrame(rafRef.current);
    rafRef.current = requestAnimationFrame(() => {
      onSeekStep(val);
      rafRef.current = null;
    });
  };

  const handleJumpTime = () => {
    const ns = /^\d{16,20}$/.test(jumpInput.trim()) ? jumpInput.trim() : isoToUtcNs(jumpInput.trim());
    if (ns) onSeekTimestamp(ns);
  };

  const maxStep = Math.max(0, totalSteps - 1);
  const pauseText =
    pauseReason === "gap" ? "缺口暂停" : pauseReason === "modal" ? "打开面板时自动暂停" : "已暂停";

  return (
    <div className="replay-bar" data-testid="replay-bar" aria-label="回放控制条">
      <button className="sm" onClick={() => onSeekStep(0)} title="跳到起点 (Home)">⏮</button>
      <button className="sm" onClick={() => onSeekStep(Math.max(0, stepIndex - 1))} data-testid="btn-replay-prev" title="上一步 (←)">◀</button>
      <button
        className="sm primary"
        data-testid="btn-replay-play"
        onClick={() => {
          setPlaying((p) => {
            if (p) setPauseReason("manual");
            return !p;
          });
        }}
        title="播放 / 暂停 (Space)"
      >
        {playing ? "⏸ 暂停" : "▶ 播放"}
      </button>
      <button className="sm" onClick={() => onSeekStep(Math.min(maxStep, stepIndex + 1))} data-testid="btn-replay-next" title="下一步 (→)">▶</button>
      <button className="sm" onClick={() => onSeekStep(maxStep)} title="跳到终点 (End)">⏭</button>

      <input
        type="range"
        data-testid="replay-slider"
        min={0}
        max={maxStep}
        value={Math.min(localSlider, maxStep)}
        onChange={(e) => handleSliderInput(Number(e.target.value))}
        style={{ flex: "1 1 180px", minWidth: 120 }}
        aria-label="回放步进滑块"
      />

      <select
        aria-label="播放速度"
        value={speedIdx}
        onChange={(e) => setSpeedIdx(Number(e.target.value))}
      >
        {SPEEDS.map((s, i) => (
          <option key={s} value={i}>{s}x</option>
        ))}
      </select>

      <button
        className="sm"
        onClick={() => setPlayBy(playBy === "event" ? "time" : "event")}
        title="切换按事件步进或按时间间隔步进"
      >
        {playBy === "event" ? "按事件" : "按时间"}
      </button>

      <button
        className="sm"
        data-testid="btn-next-gap"
        disabled={gapTimestampsNs.length === 0}
        onClick={() => {
          const cur = cursorNs ? BigInt(cursorNs) : 0n;
          const nextGap = gapTimestampsNs.find((g) => BigInt(g) > cur) ?? gapTimestampsNs[0];
          if (nextGap) onSeekTimestamp(nextGap);
        }}
        title="跳到下一数据缺口 (G)"
      >
        跳到缺口 ({gapTimestampsNs.length})
      </button>

      <div className="row" style={{ gap: 4 }}>
        <input
          placeholder="跳到时间 (ISO 或 ns)"
          value={jumpInput}
          onChange={(e) => setJumpInput(e.target.value)}
          onKeyDown={(e) => { if (e.key === "Enter") handleJumpTime(); }}
          style={{ width: 155 }}
        />
        <button className="sm" onClick={handleJumpTime}>跳转</button>
      </div>

      <span className={`tag ${playing ? "ok" : pauseReason === "gap" ? "warn" : "neutral"}`}>
        {playing ? "回放中" : pauseText}
      </span>
      <span className="mono sub" data-testid="replay-cursor-label">
        {formatNsTimestamp(cursorNs, timezone)} · 第 {totalSteps > 0 ? stepIndex + 1 : 0}/{totalSteps} 步
      </span>
    </div>
  );
};
