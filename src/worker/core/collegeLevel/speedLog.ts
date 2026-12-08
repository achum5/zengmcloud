import { PHASE, PHASE_TEXT } from "../../../common/constants.ts";
import type { Phase } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { COLLEGE_GID_MIN } from "../../../common/college.ts";
import { g } from "../../util/index.ts";

// THE COLLEGE SPEED LOG: how long each sim and phase change took on this
// device, how much of it was the college level, and the save's size - text
// to paste (Copy log on the Speed Log page in the Tools menu,
// views/SpeedLog.tsx). Always on in a league running its college level
// (Alex 12-06). Kept on this device only (the meta database), never synced.

const KEY = "collegeSpeedLog";
const MAX_LINES = 2000;
const SAVE_MS = 2000;

type Saved = { on: boolean; lines: string[]; lid?: number };

let saved: Saved | undefined;
let loading: Promise<Saved> | undefined;
let saving: ReturnType<typeof setTimeout> | undefined;
// Lines told before the saved log was read (the first sim after a reload).
let pending: string[] = [];

const load = async (): Promise<Saved> => {
	if (saved) {
		return saved;
	}
	if (!loading) {
		loading = (async () => {
			const value = (await idb.meta.get("attributes", KEY)) as
				| Saved
				| undefined;
			saved =
				value && Array.isArray(value.lines) ? value : { on: false, lines: [] };
			flushPending();
			return saved;
		})().finally(() => {
			loading = undefined;
		});
	}
	return loading;
};

const save = () => {
	if (saving === undefined) {
		saving = setTimeout(() => {
			saving = undefined;
			if (saved) {
				idb.meta.put("attributes", saved, KEY).catch(() => {});
			}
		}, SAVE_MS);
	}
};

const secs = (ms: number) => (ms / 1000).toFixed(1);

const gameAttribute = <T>(key: string): T | undefined => {
	try {
		return (g as any).get(key) as T;
	} catch {
		return undefined;
	}
};

// On in a league running its college level, or wherever the Test page
// turned it on.
const isOn = () =>
	gameAttribute<boolean>("collegeLevel") === true || saved?.on === true;

const phaseName = (p: number) => (PHASE_TEXT as any)[p] ?? `phase ${p}`;

const deviceLine = () => {
	const nav = typeof navigator !== "undefined" ? navigator : undefined;
	return `Device: ${nav?.userAgent ?? "?"}, ${nav?.hardwareConcurrency ?? "?"} cores. League ${g.lid}, ${gameAttribute<number>("season")} ${phaseName(gameAttribute<number>("phase") ?? -1)}, college level ${gameAttribute<boolean>("collegeLevel") ? "on" : "off"}`;
};

const clock = () => {
	const d = new Date();
	return `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}:${String(d.getSeconds()).padStart(2, "0")}`;
};

const flushPending = () => {
	if (!saved || pending.length === 0) {
		return;
	}
	for (const text of pending) {
		// (A new league, or the first line ever: who is talking.)
		if (saved.lid !== g.lid || saved.lines.length === 0) {
			saved.lid = g.lid;
			saved.lines.push(`${text.slice(0, 8)} ${deviceLine()}`);
		}
		saved.lines.push(text);
	}
	pending = [];
	if (saved.lines.length > MAX_LINES) {
		saved.lines.splice(0, saved.lines.length - MAX_LINES);
	}
	save();
};

export const line = (text: string) => {
	if (!isOn()) {
		return;
	}
	pending.push(`${clock()} ${text}`);
	if (saved) {
		flushPending();
	} else {
		void load();
	}
};

// What is being timed now: a sim (play) and the phase changes and college
// games inside it.
type Span = {
	t0: number;
	// Pro days played (play.ts cbPlayGames).
	days: number;
	college: number;
	collegeGames: number;
	collegeDays: number;
	// Of the college games, those played on the second worker (helper.ts),
	// and the time spent waiting for them.
	ahead: number;
	aheadWait: number;
	phase: number;
};
let play: Span | undefined;
let phase: (Span & { name: string }) | undefined;

// This season so far (reset at each season's summary).
const newSeason = () => ({
	sim: 0,
	college: 0,
	collegeGames: 0,
	ahead: 0,
	phases: 0,
	regularSeason: 0,
});
let season = newSeason();
let lastUsage: number | undefined;

export const speedLogOn = async () => {
	await load();
	return isOn();
};

export const beginPlay = () => {
	// (Timed whether or not the log is on: cheap, and the log is read in
	// the meantime, so the first sim after a reload is told too.)
	void load();
	play = {
		t0: performance.now(),
		days: 0,
		college: 0,
		collegeGames: 0,
		collegeDays: 0,
		ahead: 0,
		aheadWait: 0,
		phase: 0,
	};
};

export const endPlay = (startPhase: number) => {
	const span = play;
	play = undefined;
	if (!span || !isOn()) {
		return;
	}
	const total = performance.now() - span.t0;
	// Phase changes inside a sim (the playoffs starting) are told on their own.
	const own = total - span.phase;
	const pro = own - span.college;
	season.sim += own;
	if (
		startPhase === PHASE.REGULAR_SEASON ||
		startPhase === PHASE.AFTER_TRADE_DEADLINE
	) {
		season.regularSeason += own;
	}
	let text = `Sim ${g.get("season")} ${phaseName(startPhase)}: ${secs(own)} s`;
	if (span.days > 0) {
		text += `, ${span.days} ${span.days === 1 ? "day" : "days"}`;
	}
	if (span.collegeGames > 0) {
		text += ` (pro ${secs(pro)} s, college ${secs(span.college)} s for ${span.collegeGames} games over ${span.collegeDays} nights${aheadText(span)})`;
	}
	void (async () => {
		const mb = await storageMB();
		line(mb === undefined ? text : `${text}, storage ${mb.toFixed(0)} MB`);
	})();
};

// A pro day played inside the sim being timed.
export const noteProDay = () => {
	if (play) {
		play.days += 1;
	}
};

const storageMB = async () => {
	try {
		const estimate = await navigator.storage?.estimate?.();
		return estimate?.usage === undefined ? undefined : estimate.usage / 1e6;
	} catch {
		return undefined;
	}
};

export const beginPhase = (to: Phase) => {
	void load();
	phase = {
		t0: performance.now(),
		days: 0,
		college: 0,
		collegeGames: 0,
		collegeDays: 0,
		ahead: 0,
		aheadWait: 0,
		phase: 0,
		name: phaseName(to),
	};
};

export const endPhase = async (to: Phase) => {
	const span = phase;
	phase = undefined;
	if (!span || !isOn()) {
		return;
	}
	const ms = performance.now() - span.t0;
	season.phases += ms;
	if (play) {
		play.phase += ms;
	}
	let text = `New phase ${g.get("season")} ${span.name}: ${secs(ms)} s`;
	if (span.collegeGames > 0 || span.college > 100) {
		text += ` (college ${secs(span.college)} s${span.collegeGames > 0 ? ` for ${span.collegeGames} games` : ""}${aheadText(span)})`;
	}
	line(text);
	if (to === PHASE.DRAFT_LOTTERY) {
		await seasonSummary();
	}
};

const aheadText = (span: Span) =>
	span.ahead > 0
		? `, ${span.ahead} played on the second worker, ${secs(span.aheadWait)} s waiting for it`
		: "";

// College games played on the second worker, and the wait for them.
export const noteAhead = (games: number, waitMs: number) => {
	const span = phase ?? play;
	if (span) {
		span.ahead += games;
		span.aheadWait += waitMs;
	}
	season.ahead += games;
};

// College work: games played (or 0 for other college work).
export const noteCollege = (ms: number, games: number, days: number) => {
	const span = phase ?? play;
	if (span) {
		span.college += ms;
		span.collegeGames += games;
		span.collegeDays += days;
	}
	season.college += ms;
	season.collegeGames += games;
};

const count = async (store: string, range?: IDBKeyRange) => {
	try {
		return await (idb.league as any).count(store, range);
	} catch {
		return 0;
	}
};

const seasonSummary = async () => {
	const s = season;
	season = newSeason();
	const parts = [
		`SEASON ${g.get("season")}: sims ${secs(s.sim)} s (regular season ${secs(s.regularSeason)} s), phase changes ${secs(s.phases)} s`,
	];
	if (s.collegeGames > 0) {
		parts.push(
			`college ${secs(s.college)} s for ${s.collegeGames} games${s.ahead > 0 ? ` (${s.ahead} on the second worker)` : ""}`,
		);
	}
	line(parts.join(", "));

	const sizes: string[] = [];
	const mb = await storageMB();
	if (mb !== undefined) {
		sizes.push(
			`storage ${mb.toFixed(0)} MB${lastUsage !== undefined ? ` (${mb - lastUsage >= 0 ? "+" : ""}${(mb - lastUsage).toFixed(0)})` : ""}`,
		);
		lastUsage = mb;
	}
	const memory = (performance as any).memory;
	if (memory?.usedJSHeapSize) {
		sizes.push(`heap ${(memory.usedJSHeapSize / 1e6).toFixed(0)} MB`);
	}
	const players = await count("players");
	// (College games are the games store's gids from COLLEGE_GID_MIN.)
	const collegeGames = await count(
		"games",
		IDBKeyRange.lowerBound(COLLEGE_GID_MIN),
	);
	const games = (await count("games")) - collegeGames;
	sizes.push(
		`rows: players ${players}, games ${games}, college games ${collegeGames}`,
	);
	line(`  ${sizes.join(", ")}`);
};

export const getSpeedLog = async () => {
	const s = await load();
	return { on: isOn(), lines: s.lines };
};

// The log wiped (the Speed Log page's Clear), on or off as it was.
export const clearSpeedLog = async () => setSpeedLog((await load()).on, true);

export const setSpeedLog = async (on: boolean, clear?: boolean) => {
	const s = await load();
	s.on = on;
	if (clear) {
		s.lines = [];
		s.lid = undefined;
		season = newSeason();
		lastUsage = undefined;
	}
	if (isOn() && s.lines.length === 0) {
		line("Log started");
	}
	save();
	return { on: isOn(), lines: s.lines };
};
