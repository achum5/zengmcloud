// THE 3D GAME'S LOG ("Copy log", under the frame rate meter - see
// gpu/setting.ts): what each run of the 3D game did on this device, as text
// to paste - how long it took to come up (each part of the game staged, the
// pregame show, the first frame of the game), the frame rate every few
// seconds, the slow frames and what took them, the card's test (see
// gpu/bench.ts). The last few runs, kept in this browser.

const KEY = "court3dLog";
// (Runs kept; lines a run - its first ones kept, how it came up, the rest
// the latest; a line staged ahead of a run, how long before it still told.)
const RUNS = 3;
const LINES = 300;
const FIRST = 60;
const BEFORE_MS = 5 * 60_000;
const SAVE_MS = 5000;

type Run = { at: number; head: string; lines: string[] };
type Pending = { t: number; text: string };

let runs: Run[] | undefined;
// The run now: when it began (performance.now()).
let now: { run: Run; t0: number } | undefined;
// Told before any run began (a game staged ahead of its page - see
// prestage.ts).
let pending: Pending[] = [];
let saving: ReturnType<typeof setTimeout> | undefined;

const loaded = (): Run[] => {
	if (!runs) {
		runs = [];
		try {
			const v = JSON.parse(localStorage.getItem(KEY) ?? "[]") as unknown;
			if (Array.isArray(v)) {
				runs = v.filter(
					(r): r is Run =>
						!!r &&
						typeof r === "object" &&
						typeof (r as Run).head === "string" &&
						Array.isArray((r as Run).lines),
				);
			}
		} catch {
			// (Nothing kept, or nowhere to keep it.)
		}
	}
	return runs;
};

const save = () => {
	if (saving !== undefined) {
		return;
	}
	saving = setTimeout(() => {
		saving = undefined;
		try {
			localStorage.setItem(KEY, JSON.stringify(loaded()));
		} catch {
			// (Kept in this tab only.)
		}
	}, SAVE_MS);
};

const secs = (ms: number) =>
	`${ms < 0 ? "-" : "+"}${(Math.abs(ms) / 1000).toFixed(1)}s`;

// A RUN BEGINS: the game, how it is to be shown.
export const logRun = (head: string) => {
	const all = loaded();
	const t0 = performance.now();
	const run: Run = {
		at: Date.now(),
		head,
		lines: pending
			.filter((p) => p.t > t0 - BEFORE_MS)
			.map((p) => `${secs(p.t - t0)} ${p.text}`),
	};
	pending = [];
	all.push(run);
	all.splice(0, Math.max(0, all.length - RUNS));
	now = { run, t0 };
	save();
};

// Something that happened, now.
export const logLine = (text: string) => {
	const t = performance.now();
	if (!now) {
		pending.push({ t, text });
		pending.splice(0, Math.max(0, pending.length - FIRST));
		return;
	}
	const { lines } = now.run;
	lines.push(`${secs(t - now.t0)} ${text}`);
	if (lines.length > LINES) {
		lines.splice(FIRST, lines.length - LINES);
	}
	save();
};

// When the run now began (performance.now()), if one has.
export const runAt = (): number | undefined => now?.t0;

// ALL OF IT, to paste: the device, then each run kept, the latest last.
export const logText = (): string => {
	const nav = navigator as Navigator & { deviceMemory?: number };
	const scr = typeof screen === "undefined" ? undefined : screen;
	const head = [
		`3D log · ${new Date().toISOString()}`,
		`build ${(window as { bbgmVersion?: string }).bbgmVersion ?? "?"}`,
		nav.userAgent,
		`screen ${scr ? `${scr.width}x${scr.height}` : "?"} @${window.devicePixelRatio}x · window ${window.innerWidth}x${window.innerHeight}`,
		`cores ${nav.hardwareConcurrency ?? "?"}${nav.deviceMemory ? ` · ${nav.deviceMemory} GB` : ""}`,
	];
	const out = [...head];
	for (const r of loaded()) {
		out.push("", `== ${new Date(r.at).toISOString()} ${r.head}`, ...r.lines);
	}
	if (pending.length > 0) {
		const t = performance.now();
		out.push(
			"",
			"== (no run yet)",
			...pending.map((p) => `${secs(p.t - t)} ${p.text}`),
		);
	}
	return out.join("\n");
};

// Onto the clipboard - or, where the browser won't, picked out to copy by
// hand. Whether it went.
export const copyLog = async (): Promise<boolean> => {
	const text = logText();
	try {
		await navigator.clipboard.writeText(text);
		return true;
	} catch {
		const area = document.createElement("textarea");
		area.value = text;
		area.setAttribute("readonly", "");
		area.style.position = "fixed";
		area.style.top = "0";
		area.style.opacity = "0";
		document.body.append(area);
		area.select();
		let ok = false;
		try {
			ok = document.execCommand("copy");
		} catch {
			ok = false;
		}
		area.remove();
		return ok;
	}
};
