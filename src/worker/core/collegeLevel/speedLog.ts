import { PHASE, PHASE_TEXT } from "../../../common/constants.ts";
import type { Phase } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { COLLEGE_GID_MIN } from "../../../common/college.ts";
import { g } from "../../util/index.ts";

// THE COLLEGE SPEED LOG (the College Test page): how long each sim and phase
// change took on this device, how much of it was the college level, and the
// save's size each season - text to paste. Kept on this device only (the
// meta database), never synced. Off until the Test page turns it on.

const KEY = "collegeSpeedLog";
const MAX_LINES = 600;
const SAVE_MS = 2000;

type Saved = { on: boolean; lines: string[] };

let saved: Saved | undefined;
let saving: ReturnType<typeof setTimeout> | undefined;

const load = async (): Promise<Saved> => {
	if (!saved) {
		const value = (await idb.meta.get("attributes", KEY)) as Saved | undefined;
		saved =
			value && Array.isArray(value.lines) ? value : { on: false, lines: [] };
	}
	return saved;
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

export const line = (text: string) => {
	if (!saved?.on) {
		return;
	}
	const d = new Date();
	const hhmm = `${String(d.getHours()).padStart(2, "0")}:${String(d.getMinutes()).padStart(2, "0")}:${String(d.getSeconds()).padStart(2, "0")}`;
	saved.lines.push(`${hhmm} ${text}`);
	if (saved.lines.length > MAX_LINES) {
		saved.lines.splice(0, saved.lines.length - MAX_LINES);
	}
	save();
};

// What is being timed now: a sim (play) and the phase changes and college
// games inside it.
type Span = {
	t0: number;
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

const phaseName = (p: number) => (PHASE_TEXT as any)[p] ?? `phase ${p}`;

export const speedLogOn = async () => (await load()).on;

export const beginPlay = () => {
	if (!saved?.on) {
		// Read once, so the first sim after a reload logs too.
		void load();
		return;
	}
	play = {
		t0: performance.now(),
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
	if (!span || !saved?.on) {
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
	if (span.collegeGames > 0) {
		text += ` (pro ${secs(pro)} s, college ${secs(span.college)} s for ${span.collegeGames} games over ${span.collegeDays} days${aheadText(span)})`;
	}
	line(text);
};

export const beginPhase = (to: Phase) => {
	if (!saved?.on) {
		return;
	}
	phase = {
		t0: performance.now(),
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
	if (!span || !saved?.on) {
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
	if (!saved?.on) {
		return;
	}
	const span = phase ?? play;
	if (span) {
		span.ahead += games;
		span.aheadWait += waitMs;
	}
	season.ahead += games;
};

// College work: games played (or 0 for other college work).
export const noteCollege = (ms: number, games: number, days: number) => {
	if (!saved?.on) {
		return;
	}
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
	try {
		const estimate = await navigator.storage?.estimate?.();
		if (estimate?.usage !== undefined) {
			const mb = estimate.usage / 1e6;
			sizes.push(
				`storage ${mb.toFixed(0)} MB${lastUsage !== undefined ? ` (${mb - lastUsage >= 0 ? "+" : ""}${(mb - lastUsage).toFixed(0)})` : ""}`,
			);
			lastUsage = mb;
		}
	} catch {}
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
	return { on: s.on, lines: s.lines };
};

export const setSpeedLog = async (on: boolean, clear?: boolean) => {
	const s = await load();
	s.on = on;
	if (clear) {
		s.lines = [];
		season = newSeason();
		lastUsage = undefined;
	}
	if (on && s.lines.length === 0) {
		const nav = typeof navigator !== "undefined" ? navigator : undefined;
		line(
			`Device: ${nav?.userAgent ?? "?"}, ${nav?.hardwareConcurrency ?? "?"} cores. League ${g.get("lid")}, ${g.get("season")} ${phaseName(g.get("phase"))}, college level ${g.get("collegeLevel") ? "on" : "off"}`,
		);
	}
	save();
	return { on: s.on, lines: s.lines };
};
