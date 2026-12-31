import { useEffect, useState } from "react";
import { safeLocalStorage } from "./safeLocalStorage.ts";

// OPENING A LEAGUE, STEP BY STEP, for a league that sits loading on a phone
// with no console to look at (a league mate's Play button spun forever,
// 12-05). The page's own steps (viewManager.tsx) and the worker's (worker
// util/loadLog.ts, sent here as they happen) are kept in localStorage, so the
// record survives a worker that stops answering, a reload or the app being
// swiped away. The dashboard offers Copy log while a league is slow to open,
// or when the last one never finished.

const KEY = "leagueLoadLog";
const MAX_LINES = 400;

export type LoadLog = {
	lid: number | undefined;
	started: number;
	finished?: string;
	lines: string[];
};

const read = (): LoadLog | undefined => {
	try {
		const raw = safeLocalStorage.getItem(KEY);
		if (raw) {
			const parsed = JSON.parse(raw);
			if (Array.isArray(parsed?.lines)) {
				return parsed;
			}
		}
	} catch {}
	return undefined;
};

let current: LoadLog | undefined;
let start = 0;
const listeners = new Set<() => void>();

const save = () => {
	if (current) {
		safeLocalStorage.setItem(KEY, JSON.stringify(current));
	}
	for (const listener of listeners) {
		listener();
	}
};

const push = (text: string) => {
	if (!current) {
		return;
	}
	current.lines.push(text);
	if (current.lines.length > MAX_LINES) {
		current.lines.splice(1, current.lines.length - MAX_LINES);
	}
	save();
};

export const loadLogBegin = (lid: number | undefined, why: string) => {
	start = performance.now();
	current = {
		lid,
		started: Date.now(),
		lines: [],
	};
	push(`p +0ms open league ${lid} (${why})`);
};

// A step of the page's.
export const loadLogStep = (text: string) => {
	if (!current || current.finished !== undefined) {
		return;
	}
	push(`p +${Math.round(performance.now() - start)}ms ${text}`);
};

// A step of the worker's (already stamped with its own clock).
export const loadLogWorkerLine = (text: string) => {
	if (!current) {
		current = { lid: undefined, started: Date.now(), lines: [] };
		start = performance.now();
	}
	push(text);
};

export const loadLogFinish = (how: string) => {
	if (!current || current.finished !== undefined) {
		return;
	}
	loadLogStep(how);
	current.finished = how;
	save();
};

const errorText = (error: unknown) =>
	error instanceof Error ? `${error.name}: ${error.message}` : String(error);

// Device facts worth having beside the steps. Async (the browser's database
// list and storage numbers), so gathered ahead of the Copy tap: Safari only
// lets the clipboard be written right in the tap.
export const loadLogDeviceInfo = async (lid: number | undefined) => {
	const lines = [
		`build ${window.bbgmVersion}`,
		`agent ${navigator.userAgent}`,
		`installed app ${
			(navigator as any).standalone === true ||
			window.matchMedia?.("(display-mode: standalone)").matches
		}, shared worker ${window.useSharedWorker}`,
	];
	if (lid !== undefined) {
		lines.push(
			`shared league session saved ${
				safeLocalStorage.getItem(`syncSession-${lid}`) !== null
			}`,
		);
	}
	try {
		const dbs = await indexedDB.databases?.();
		if (dbs) {
			lines.push(
				`databases ${dbs
					.filter(
						(db) =>
							db.name === "meta" ||
							(lid !== undefined &&
								(db.name === `league${lid}` ||
									db.name === `league${lid}moved`)),
					)
					.map((db) => `${db.name} v${db.version}`)
					.join(", ")}`,
			);
		}
	} catch (error) {
		lines.push(`databases ? ${errorText(error)}`);
	}
	try {
		const { usage, quota } = await navigator.storage.estimate();
		if (usage !== undefined && quota !== undefined) {
			lines.push(
				`storage ${Math.round(usage / 1e6)} MB of ${Math.round(quota / 1e6)} MB`,
			);
		}
	} catch (error) {
		lines.push(`storage ? ${errorText(error)}`);
	}
	return lines;
};

export const loadLogText = (log: LoadLog, deviceInfo: string[]) =>
	[
		`League open log, started ${new Date(log.started).toISOString()}${
			log.finished !== undefined ? `, ended: ${log.finished}` : ", never ended"
		}, copied ${new Date().toISOString()}`,
		...deviceInfo,
		...log.lines,
	].join("\n");

// The current log, kept fresh in a component.
export const useLoadLog = () => {
	const [, setCount] = useState(0);
	useEffect(() => {
		const listener = () => {
			setCount((count) => count + 1);
		};
		listeners.add(listener);
		return () => {
			listeners.delete(listener);
		};
	}, []);
	return current ?? read();
};
