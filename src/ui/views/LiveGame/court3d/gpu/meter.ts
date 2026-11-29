// THE FRAME RATE OVER THE PICTURE (see setting.ts): over the last couple of
// seconds, frames a second, how many came late, the time the page's own
// thread spent on each (the mean, and the slowest twentieth) and on each
// part of it (the game worked out - where everybody is, the camera, the
// clocks - then the men's poses and the drawing, or today's drawing), the
// time between frames off the page's own (the card, the browser), how long
// the card itself took over a frame now and then, the slowest frame and the
// part of it that took longest, the picture's size (and the page's sheet's -
// see floor.ts PageSheet) and - where the browser tells - the page's memory.

import { benchText } from "./bench.ts";
import { awayIn, logLine } from "../runLog.ts";
import { renderTaken } from "../renderTime.ts";

const SPAN_MS = 2000;
const EVERY_MS = 500;
// (Into the log - see runLog.ts: what the meter says, every so often; and
// the frames that came this long after the one before, a line a second at
// most - how many, and what took the slowest.)
const LOG_EVERY_MS = 10_000;
const SLOW_MS = 100;
const SLOW_EVERY_MS = 1000;

export type Parts = Record<string, number>;
export type Meter = {
	at: number[];
	work: number[];
	parts: Parts[];
	shownAt: number;
	loggedAt: number;
	slow: { n: number; gap: number; text: string; at: number };
};
export const makeMeter = (): Meter => ({
	at: [],
	work: [],
	parts: [],
	shownAt: 0,
	loggedAt: 0,
	slow: { n: 0, gap: 0, text: "", at: 0 },
});
const slowOut = (m: Meter, now: number) => {
	const { slow } = m;
	if (slow.n > 0 && now - slow.at >= SLOW_EVERY_MS) {
		logLine(
			slow.n === 1
				? `slow frame ${slow.text}`
				: `${slow.n} slow frames, the slowest ${slow.text}`,
		);
		slow.n = 0;
		slow.gap = 0;
		slow.at = now;
	}
};

export const meterTick = (
	m: Meter,
	el: HTMLElement | null,
	now: number,
	workMs: number,
	parts: Parts,
	{
		gpu,
		fps,
		w,
		h,
		sheet,
		card,
		where,
	}: {
		gpu: boolean | undefined;
		fps: number;
		w: number;
		h: number;
		sheet?: { wide: number; tall: number };
		// The card's own time on each part of a frame, now and then (see
		// GpuScene card).
		card?: Record<string, number>;
		// Where in the game the picture is, for the log.
		where?: string;
	},
) => {
	// (And the page's own drawing since the frame before - see renderTime.ts.)
	parts = { ...parts, page: renderTaken() };
	const gap = now - (m.at.at(-1) ?? now);
	if (gap > SLOW_MS && !awayIn(now - gap, now)) {
		m.slow.n += 1;
		if (gap > m.slow.gap) {
			const most = Object.entries(parts)
				.filter(([, ms]) => ms >= 1)
				.sort((a, b) => b[1] - a[1])
				.slice(0, 4)
				.map(([k, ms]) => `${k} ${Math.round(ms)}`);
			m.slow.gap = gap;
			m.slow.text = `${Math.round(gap)} ms · work ${Math.round(workMs)}${most.length > 0 ? ` (${most.join(", ")})` : ""}${where ? ` · ${where}` : ""}`;
		}
	}
	slowOut(m, now);
	m.at.push(now);
	m.work.push(workMs);
	m.parts.push(parts);
	while (m.at.length > 0 && m.at[0]! < now - SPAN_MS) {
		m.at.shift();
		m.work.shift();
		m.parts.shift();
	}
	if (now - m.shownAt < EVERY_MS || m.at.length < 2) {
		return;
	}
	m.shownAt = now;
	const span = (m.at.at(-1)! - m.at[0]!) / 1000;
	const rate = (m.at.length - 1) / span;
	const due = 1000 / fps;
	let late = 0;
	for (let i = 1; i < m.at.length; i++) {
		if (m.at[i]! - m.at[i - 1]! > due * 1.5) {
			late++;
		}
	}
	const n = m.work.length;
	const sorted = [...m.work].sort((a, b) => a - b);
	const mean = m.work.reduce((a, b) => a + b, 0) / n;
	const p95 = sorted[Math.floor(n * 0.95)] ?? mean;
	const each = Object.keys(parts).map((k) => {
		const sum = m.parts.reduce((a, p) => a + (p[k] ?? 0), 0);
		return `${k} ${(sum / n).toFixed(1)}`;
	});
	let worst = 0;
	for (let i = 1; i < n; i++) {
		if (m.work[i]! > m.work[worst]!) {
			worst = i;
		}
	}
	const wp = Object.entries(m.parts[worst] ?? {}).sort(
		(a, b) => b[1] - a[1],
	)[0];
	const mem = (performance as { memory?: { usedJSHeapSize: number } }).memory;
	const text = [
		gpu === undefined ? "Today" : gpu ? "GPU" : "GPU: none, today's",
		`${Math.round(rate)} fps${fps < 60 ? ` (held to ${fps})` : ""}`,
		`${Math.round((late / (m.at.length - 1)) * 100)}% late`,
		`${mean.toFixed(1)} ms (${p95.toFixed(1)})`,
		// (Between frames, off the page's own time: the card, the browser.)
		`between ${Math.max(0, 1000 / rate - mean).toFixed(1)}`,
		...each,
		...(card === undefined ? [] : [cardText(card)]),
		`worst ${Math.round(m.work[worst]!)}${wp ? ` (${wp[0]} ${Math.round(wp[1])})` : ""}`,
		`${w}×${h}${sheet ? ` (sheet ${sheet.wide}×${sheet.tall})` : ""}`,
		...(mem ? [`${Math.round(mem.usedJSHeapSize / 2 ** 20)} MB`] : []),
		// (The card put to the test, a tap away: see bench.ts.)
		...(gpu ? [benchText() || "tap to test the card"] : []),
	].join(" · ");
	if (el) {
		el.textContent = text;
	}
	if (now - m.loggedAt >= LOG_EVERY_MS) {
		m.loggedAt = now;
		logLine(
			`${where ? `${where} · ` : ""}${text.replace(/ · (tap to test the card|test \(card.*)$/, "")}`,
		);
	}
};

// The card's time on a frame, and on each part that took it any.
const cardText = (card: Record<string, number>) => {
	const all = Object.values(card).reduce((a, b) => a + b, 0);
	const most = Object.entries(card)
		.filter(([, ms]) => ms >= 0.5)
		.sort((a, b) => b[1] - a[1])
		.map(([k, ms]) => `${k} ${ms.toFixed(1)}`);
	return `card ${all.toFixed(1)}${most.length > 0 ? ` (${most.join(", ")})` : ""}`;
};
