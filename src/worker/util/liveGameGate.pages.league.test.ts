import { afterAll, assert, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { createArenaLeague } from "../../test/arena/runLeague.ts";
import { game, phase, season } from "../core/index.ts";
import setGameAttributes from "../core/league/setGameAttributes.ts";
import {
	setLiveClockProvider,
	setLiveSpoilerProvider,
} from "./liveSpoilers.ts";
import { getLiveShown } from "./liveGameShown.ts";
import {
	releaseHeldNotifications,
	showOrHoldNotification,
} from "./liveNotifications.ts";
import * as views from "../views/index.ts";

// EVERY PAGE, WITH A DAY'S GAMES STILL BEING PLAYED LIVE: a real league plays
// a day - its games simmed in full, then the day closed after them, as at
// midnight on the real clock - and with all of them held back as still live,
// before the close and after it, each page must read exactly as it did
// before the day was played. What a day moves on that says nothing of how a
// game went (the money, the moods the money and records feed, injuries
// healing, the date) is let through by name below; anything else that
// differs is a game giving itself away.

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;
const conditions = {} as any;

// Pages, with the URL parameters to open them with (a team, a player and a
// game of the day held back are filled in).
const PAGES: [string, "none" | "picked"][] = [
	["awardRaces", "none"],
	["awardSettings", "none"],
	["colleges", "none"],
	["countries", "none"],
	["draftHistory", "none"],
	["draftTeamHistory", "picked"],
	["frivolitiesDraftClasses", "none"],
	["frivolitiesDraftPosition", "none"],
	["frivolitiesJerseyNumbers", "none"],
	["gmHistory", "none"],
	["headToHeadAll", "none"],
	["history", "none"],
	["injuries", "none"],
	["leaders", "none"],
	["leagueStats", "none"],
	["lineups", "picked"],
	["newTeam", "none"],
	["player", "picked"],
	["playerFeats", "none"],
	["playerGameLog", "picked"],
	["playerRatings", "none"],
	["playerStats", "none"],
	["playoffs", "none"],
	["powerRankings", "none"],
	["relatives", "picked"],
	["roster", "picked"],
	["standings", "none"],
	["teamHistory", "picked"],
	["teamRecords", "none"],
	["teamStats", "none"],
	["watchList", "none"],
];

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

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(23);
	(idb as any).league = undefined;
	await createArenaLeague(9411);
	await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
	await game.play(12, conditions);
	// (No trades or signings between days: a roster move changes the
	// advanced stats rebuilt for the shown games, which isn't the games.)
	await setGameAttributes({ aiTradesFactor: 0 });
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.FREE_AGENT,
	)) {
		await idb.cache.players.delete(p.pid);
	}
	await idb.cache.flush();
}, 600_000);

afterAll(() => {
	Math.random = realRandom;
	setLiveSpoilerProvider(undefined);
	setLiveClockProvider(undefined);
});

const norm = (x: unknown) => {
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

const diff = (a: any, b: any, path: string, out: string[]): void => {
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
					diff(ma.get(k), mb.get(k), `${path}.${idKey}=${k}`, out);
				}
				return;
			}
		}
		const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
		for (const k of keys) {
			diff(a[k], b[k], `${path}.${k}`, out);
		}
		return;
	}
	if (
		typeof a === "number" &&
		typeof b === "number" &&
		Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a))
	) {
		return;
	}
	if (a !== b) {
		out.push(
			`${path}: ${JSON.stringify(a)?.slice(0, 80)} -> ${JSON.stringify(b)?.slice(0, 80)}`,
		);
	}
};

const runPages = async (picked: Record<string, string>) => {
	const out: Record<string, unknown> = {};
	for (const [id, kind] of PAGES) {
		const view = (views as Record<string, any>)[id];
		assert.isDefined(view, id);
		const inputs =
			view.processInputs?.(kind === "picked" ? picked : {}, {}) ?? {};
		out[id] = norm(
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

test("every page reads as before the day while its games are live", async () => {
	const today = await season.getSchedule(true);
	const gids = today.map((x) => x.gid);
	assert.isAbove(gids.length, 0);
	const tid = today[0]!.homeTid;
	const players = await idb.cache.players.indexGetAll("playersByTid", tid);
	const picked = {
		abbrev: g.get("teamInfoCache")[tid]!.abbrev,
		tid: String(tid),
		pid: String(players[0]!.pid),
		season: String(g.get("season")),
	};

	const before = await runPages(picked);
	const leaksNow = async () => {
		const now = await runPages(picked);
		const leaks: string[] = [];
		for (const [id] of PAGES) {
			const d: string[] = [];
			diff(before[id], now[id], "", d);
			for (const line of d) {
				const path = line.split(": ")[0]!;
				if (!ALLOWED.some((re) => re.test(path))) {
					leaks.push(`${id}${line}`);
				}
			}
		}
		return leaks.slice(0, 40);
	};

	// The games are in the file, their day not closed yet.
	setLiveClockProvider(() => new Set(gids));
	await game.play(1, conditions, undefined, undefined, { holdDayClose: true });
	assert.isDefined(g.get("dayCloseDue"));
	assert.deepEqual(await leaksNow(), []);

	// The day closes with the games still on.
	await game.closeDay(conditions);
	assert.isUndefined(g.get("dayCloseDue"));
	assert.deepEqual(await leaksNow(), []);

	// A man traded while his game is still on: his numbers, and his old
	// teammates', stay as they were going into it.
	const pid = players.reduce((best, p) =>
		(p.stats.at(-1)?.min ?? 0) > (best.stats.at(-1)?.min ?? 0) ? p : best,
	).pid;
	const advanced = async () => {
		const shown = await getLiveShown();
		return (await idb.cache.players.getAll())
			.filter((p) => pids.has(p.pid))
			.map((p) => {
				const row = shown!.player(p).stats.at(-1)!;
				return [p.pid, row.per, row.vorp, row.ows, row.dws, row.obpm, row.dbpm];
			});
	};
	const pids = new Set(players.map((p) => p.pid));
	const traded = await idb.cache.players.get(pid);
	const going = await advanced();
	const moved = async () => {
		const d: string[] = [];
		diff(going, await advanced(), "", d);
		return d;
	};
	const otherTid = today.find((x) => x.homeTid !== tid)!.homeTid;
	await idb.cache.players.put({ ...traded!, tid: otherTid });
	assert.deepEqual(await moved(), []);
	await idb.cache.players.put({ ...traded!, tid: PLAYER.FREE_AGENT });
	assert.deepEqual(await moved(), []);
	await idb.cache.players.put(traded!);

	// A pop-up that gives one of the games away waits till it's over.
	const popped: string[] = [];
	const pop = (text: string) =>
		showOrHoldNotification({ text, type: "gameWon" }, () => {
			popped.push(text);
		});
	const story = `<a href="/l/1/game_log/${picked.abbrev}/${picked.season}/${gids[0]}">won</a>`;
	await pop(story);
	await pop("Something else");
	await releaseHeldNotifications();
	assert.deepEqual(popped, ["Something else"]);

	// And once they're over, the day's results are there.
	setLiveClockProvider(undefined);
	await releaseHeldNotifications();
	assert.deepEqual(popped, ["Something else", story]);
	const over = await runPages(picked);
	const d: string[] = [];
	diff(before.standings, over.standings, "", d);
	assert.isAbove(d.length, 0, "standings with the day in");
}, 600_000);
