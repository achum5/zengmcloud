import { assert } from "vitest";
import * as views from "../worker/views/index.ts";

// READING PAGES AS THE APP DOES, AND TELLING TWO READINGS APART: for the
// tests that a day whose games are still being played live leaves every page
// as it was (util/liveGameGate.pages.league.test.ts, its college twin).

const conditions = {} as any;

// Pages, with the URL parameters to open them with.
export type LivePage = { id: string; params: Record<string, string> };

// What a day moves on whatever was played in it.
const ALLOWED = [
	// Money, and what it feeds.
	/(revenue|profit|cash|payments|expenses|hype|att|ticketprice)/i,
	/\.mood\./,
	/\.contractDesired\./,
	// A player's trade value, kept fresh from his numbers each day.
	/\.value(NoPot)?(Fuzz)?$/,
	// Rows sorted by it.
	/\[order by pid]$/,
	// An injury's notoriety, dropped as it heals.
	/injury\.score$/,
	// A CPU team's lineup, sorted again at the day's end (an injury healing).
	/\.rosterOrder$/,
];

// As a page is sent to the UI, for comparing.
export const norm = (x: unknown) => {
	try {
		return JSON.parse(
			JSON.stringify(x, (_k, v) =>
				v instanceof Map
					? Object.fromEntries(v)
					: v instanceof Set
						? [...v]
						: typeof v === "function"
							? "fn"
							: v,
			),
		);
	} catch (error) {
		return `unserializable ${error}`;
	}
};

export const diff = (
	a: any,
	b: any,
	path: string,
	out: string[],
	// How far apart two numbers may be (of the first, when it's past 1).
	tolerance = 1e-9,
): void => {
	if (out.length > 3000) {
		return;
	}
	if (typeof a !== typeof b || Array.isArray(a) !== Array.isArray(b)) {
		out.push(
			`${path}: ${JSON.stringify(a)?.slice(0, 80)} -> ${JSON.stringify(b)?.slice(0, 80)}`,
		);
		return;
	}
	if (a && typeof a === "object") {
		if (Array.isArray(a) && a.length !== b.length) {
			out.push(`${path}: len ${a.length} -> ${b.length}`);
		}
		if (
			Array.isArray(a) &&
			a.length === b.length &&
			a.every((x: any) => typeof x === "number") &&
			b.every((x: any) => typeof x === "number")
		) {
			a = [...a].sort((x: number, y: number) => x - y);
			b = [...b].sort((x: number, y: number) => x - y);
		}
		if (Array.isArray(a)) {
			const idKey = ["pid", "gid", "eid", "tid", "dpid"].find(
				(k) =>
					a.length > 0 &&
					a.every(
						(x: any) => x && typeof x === "object" && x[k] !== undefined,
					) &&
					b.every((x: any) => x && typeof x === "object" && x[k] !== undefined),
			);
			if (idKey) {
				const ma = new Map(a.map((x: any) => [x[idKey], x]));
				const mb = new Map(b.map((x: any) => [x[idKey], x]));
				const order = (m: Map<any, any>, other: Map<any, any>) =>
					[...m.keys()].filter((k) => other.has(k)).join(",");
				if (order(ma, mb) !== order(mb, ma)) {
					out.push(
						`${path}[order by ${idKey}]: ${order(ma, mb).slice(0, 60)} -> ${order(mb, ma).slice(0, 60)}`,
					);
				}
				for (const k of new Set([...ma.keys(), ...mb.keys()])) {
					diff(ma.get(k), mb.get(k), `${path}.${idKey}=${k}`, out, tolerance);
				}
				return;
			}
		}
		const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
		for (const k of keys) {
			diff(a[k], b[k], `${path}.${k}`, out, tolerance);
		}
		return;
	}
	if (
		typeof a === "number" &&
		typeof b === "number" &&
		// (Counts - wins, games, ranks - are never a hair off.)
		!(Number.isInteger(a) && Number.isInteger(b)) &&
		Math.abs(a - b) <= tolerance * Math.max(1, Math.abs(a))
	) {
		return;
	}
	if (a !== b) {
		out.push(
			`${path}: ${JSON.stringify(a)?.slice(0, 80)} -> ${JSON.stringify(b)?.slice(0, 80)}`,
		);
	}
};

export const readPages = async (pages: Record<string, LivePage>) => {
	const out: Record<string, unknown> = {};
	for (const [name, { id, params }] of Object.entries(pages)) {
		const view = (views as Record<string, any>)[id];
		assert.isDefined(view, id);
		const inputs = view.processInputs?.(params, {}) ?? {};
		out[name] = norm(
			await view.load({
				inputs,
				updateEvents: new Set(["firstRun"]),
				prevInputs: undefined,
				prevOutput: {},
				conditions,
			}),
		);
	}
	return out;
};

// What reads otherwise on any page, besides what a day moves on whatever
// was played in it.
export const pageLeaks = (
	before: Record<string, unknown>,
	now: Record<string, unknown>,
	{ allowed = [], tolerance }: { allowed?: RegExp[]; tolerance?: number } = {},
) => {
	const leaks: string[] = [];
	for (const name of Object.keys(before)) {
		const d: string[] = [];
		diff(before[name], now[name], "", d, tolerance);
		for (const line of d) {
			const path = `${name}${line.split(": ")[0]!}`;
			if (![...ALLOWED, ...allowed].some((re) => re.test(path))) {
				leaks.push(`${name}${line}`);
			}
		}
	}
	return leaks;
};
