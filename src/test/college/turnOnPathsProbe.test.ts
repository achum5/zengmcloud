import { afterAll, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import { SCHOOL_TID_OFFSET } from "../../common/college.ts";
import type { GetLeagueOptions, Player } from "../../common/types.ts";
import {
	draft,
	freeAgents,
	game,
	league,
	phase,
	realRosters,
	season as seasonCore,
	team,
} from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";
import { ovrNow } from "../../worker/core/collegeLevel/setup.ts";
import { enableCollegeLevelNow } from "../../worker/core/collegeLevel/season.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";

// EVERY WAY COLLEGE GETS TURNED ON, CHECKED AGAINST THE SAME LEAGUE WITHOUT
// IT (college-pro bug hunt, 2026-12-08, after Turn On College took four
// seasons of growth off real prospects and the integrity audit, which only
// ran made-up leagues made with college, didn't see it). A league - real
// players from PATHS_YEAR (2026, 2000...), random, or legends - is played to
// the turn-on point and college turned on there as League Settings' Turn On
// College does (api turnOnCollegeLevel: preseason now, regular season caught
// up, any other phase next preseason), then played through PATHS_DRAFTS
// drafts. One JSON line per event to PATHS_OUT:
// - "turnOn": every prospect's ratings AS OF TODAY (a row dated after today
//   taken back by the average gains in between, Draft Scouting's ovrNow)
//   before and after, and where he went. Nobody's ratings as of today should
//   move when college arrives: that's the check the draft class bug failed.
// - "preseason": pro strength (team ovr, top players), invariant breaks
//   (prospects' rows, college rows, ages, injuries carried into a season).
// - "seasonEnd": injuries as the pro regular season ends, college beside
//   pro: out now (classic days left, showing days / games out) and hurt this
//   season (lengths in classic days, days, games out). College injuries heal
//   by days as pros' do (collegeLevel/injuryDays.ts), so its short ones are
//   over by then.
// - "draft": the class as its draft starts and where each was picked.
// PATHS_WHEN: preseason | day:N (regular season day N) | pending (after the
// first draft: starts next preseason) | pro (never). PATHS_REPLACE 1 (as
// Turn On College sets it in a real league) or 0 (real classes kept: set
// back by hand after). PATHS_STOP=1 stops after turn-on (fast check).
// PATHS_CALENDAR=1: Real Calendar on (default off, Day N).
// Skipped unless PATHS_OUT is set (~3-15 min a run, 3-5 GB).

const env = (globalThis as any).process?.env ?? {};
const OUT = env.PATHS_OUT as string | undefined;
const LEAGUE = (env.PATHS_LEAGUE ?? "real") as "real" | "random" | "legends";
const YEAR = Number(env.PATHS_YEAR ?? 2026);
const WHEN = (env.PATHS_WHEN ?? "day:45") as string;
const REPLACE = env.PATHS_REPLACE !== "0";
const SEED = Number(env.PATHS_SEED ?? 1);
const DRAFTS = Number(env.PATHS_DRAFTS ?? 2);
const STOP = !!env.PATHS_STOP;
const RANDOM_DEBUTS = !!env.PATHS_RANDOM_DEBUTS;
const CALENDAR = !!env.PATHS_CALENDAR;

const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(SEED);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

const createFileLeague = async (lid: number) => {
	idb.cache.stopAutoFlush();
	const getLeagueOptions: GetLeagueOptions =
		LEAGUE === "legends"
			? { type: "legends", decade: "2000s" }
			: {
					type: "real",
					season: YEAR,
					phase: PHASE.PRESEASON,
					randomDebuts: RANDOM_DEBUTS,
					randomDebutsKeepCurrent: false,
					realDraftRatings: "rookie",
					realStats: "none",
					includePlayers: true,
				};
	const realLeague = await realRosters.getLeague(getLeagueOptions);
	const keptKeys = new Set(Object.keys(realLeague));
	await league.createStream(realLeague, {
		conditions,
		confs: realLeague.gameAttributes.confs,
		divs: realLeague.gameAttributes.divs,
		fromFile: {
			gameAttributes: realLeague.gameAttributes,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: realLeague.startingSeason,
			teams: realLeague.teams,
			version: realLeague.version,
		},
		getLeagueOptions,
		keptKeys,
		lid,
		name: "Turn on paths probe",
		setLeagueCreationStatus: () => {},
		settings: {
			...helpers.deepCopy(testDefaultSettings()),
			realDraftRatings: "rookie",
			// (PATHS_CALENDAR=1: on the NBA calendar, as a new league is.)
			nbaCalendar: CALENDAR,
		},
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: realLeague.teams,
		tid: 0,
	} as any);
	await league.loadGameAttributes();
	await league.setGameAttributes({
		spectator: true,
		realisticFaces: false,
	} as any);
	await noExpansion();
};

// (No expansion draft along the way.)
const noExpansion = async () => {
	for (const event of await idb.cache.scheduledEvents.getAll()) {
		if (event.type === "expansionDraft") {
			await idb.cache.scheduledEvents.delete(event.id);
		}
	}
};

// A player's ovr as of this season, whatever season his last row is dated:
// a row dated later (a draft prospect's) taken back by the average gains in
// between (Draft Scouting's ovrNow).
const ovrToday = (p: Player) => {
	const r = p.ratings.at(-1)!;
	return r.season > g.get("season")
		? ovrNow(r.ovr, p.born.year, r.season, g.get("season"))
		: r.ovr;
};

const placeOf = (p: Player) => {
	if (p.tid === PLAYER.UNDRAFTED) {
		if (p.collegeRecruitYear0 !== undefined) {
			return "hidden";
		}
		return p.school ? "committed" : "prospect";
	}
	if (p.tid === PLAYER.COLLEGE) {
		return p.recruit ? "recruit" : "college?";
	}
	if (p.tid >= 0 && p.school && p.school.exit === undefined) {
		return "school";
	}
	return `tid${p.tid}`;
};

const snapshotProspects = async () => {
	const out = new Map<
		number,
		{
			name: string;
			real: boolean;
			draftYear: number;
			rowSeason: number;
			born: number;
			ovrToday: number;
			ovr: number;
			pot: number;
			value: number;
		}
	>();
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	)) {
		const r = p.ratings.at(-1)!;
		out.set(p.pid, {
			name: `${p.firstName} ${p.lastName}`,
			real: !!p.real,
			draftYear: p.draft.year,
			rowSeason: r.season,
			born: p.born.year,
			ovrToday: ovrToday(p),
			ovr: r.ovr,
			pot: r.pot,
			value: Math.round(p.value * 10) / 10,
		});
	}
	return out;
};

// Things that should never be, by BBGM's own rules for a player's dates.
const invariants = async () => {
	const season = g.get("season");
	const ph = g.get("phase");
	const breaks: Record<string, number> = {};
	const examples: Record<string, string[]> = {};
	const add = (key: string, p: Player, detail = "") => {
		breaks[key] = (breaks[key] ?? 0) + 1;
		const list = (examples[key] ??= []);
		if (list.length < 4) {
			list.push(`${p.pid} ${p.firstName} ${p.lastName} ${detail}`);
		}
	};
	const prospects = await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.UNDRAFTED,
	);
	for (const p of prospects) {
		const r = p.ratings.at(-1)!;
		if (
			p.draft.year < season ||
			(p.draft.year === season && ph > PHASE.DRAFT)
		) {
			add("prospect past his draft", p, `draft ${p.draft.year}`);
		}
		if (
			!p.school &&
			p.collegeRecruitYear0 === undefined &&
			r.season !== p.draft.year
		) {
			add(
				"prospect row not dated his draft",
				p,
				`row ${r.season} draft ${p.draft.year}`,
			);
		}
		const age = p.draft.year - p.born.year;
		if (age < 18 || age > 26) {
			add("prospect age at draft out of 18-26", p, `age ${age}`);
		}
		if (p.injury.gamesRemaining > 0) {
			add("prospect injured", p, `${p.injury.gamesRemaining}`);
		}
	}
	const college = g.get("collegeLevel") ? await collegeLevelPlayers() : [];
	for (const p of college) {
		const r = p.ratings.at(-1)!;
		const atSchool = p.tid >= 0 && p.school && p.school.exit === undefined;
		if (!atSchool) {
			continue;
		}
		if (r.season !== season) {
			add("school player row not this season", p, `row ${r.season}`);
		}
		const age = season - p.born.year;
		const year = season - p.school!.year0 + 1;
		if (age - year < 16 || age - year > 21) {
			add("school player age vs class", p, `age ${age} year ${year}`);
		}
		if (ph === PHASE.PRESEASON && p.injury.gamesRemaining > 0) {
			add(
				"school player injured at preseason",
				p,
				`${p.injury.gamesRemaining} games`,
			);
		}
	}
	return { breaks, examples };
};

// Out now and hurt this season, at each level: injury lengths in classic
// days (games) and as shown (days), out now with what they show.
const injuriesNow = async () => {
	const season = g.get("season");
	const level = (players: Player[]) => {
		const out = players.filter((p) => p.injury.gamesRemaining > 0);
		const hurt = players.flatMap((p) =>
			p.injuries.filter((injury) => injury.season === season),
		);
		const mean = (xs: number[]) =>
			xs.length === 0
				? null
				: Math.round((xs.reduce((a, b) => a + b, 0) / xs.length) * 10) / 10;
		return {
			players: players.length,
			out: out.length,
			outClassicDays: mean(out.map((p) => p.injury.gamesRemaining)),
			outShowingDays: out.filter((p) => p.injury.daysRemaining !== undefined)
				.length,
			outShowingGames: out.filter((p) => p.injury.gamesOut !== undefined)
				.length,
			hurtThisSeason: hurt.length,
			hurtClassicDays: mean(hurt.map((injury) => injury.games)),
			hurtDays: mean(
				hurt.flatMap((injury) =>
					injury.days === undefined ? [] : [injury.days],
				),
			),
			hurtGamesOut: mean(
				hurt.flatMap((injury) =>
					injury.gamesOut === undefined ? [] : [injury.gamesOut.n],
				),
			),
		};
	};
	return {
		pro: level(
			(
				await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])
			).filter((p) => p.tid < SCHOOL_TID_OFFSET),
		),
		college: g.get("collegeLevel")
			? level(
					(await collegeLevelPlayers()).filter(
						(p) => p.tid >= SCHOOL_TID_OFFSET,
					),
				)
			: null,
	};
};

const proStrength = async () => {
	const teams = (await idb.cache.teams.getAll()).filter((t) => !t.disabled);
	const ovrs: number[] = [];
	const all: number[] = [];
	for (const t of teams) {
		const players = await idb.cache.players.indexGetAll("playersByTid", t.tid);
		ovrs.push(
			team.ovr(
				players.map((p) => ({
					pid: p.pid,
					value: p.value,
					ratings: {
						ovr: p.ratings.at(-1)!.ovr,
						ovrs: p.ratings.at(-1)!.ovrs,
						pos: p.ratings.at(-1)!.pos,
					},
				})) as any,
			),
		);
		all.push(...players.map((p) => p.ratings.at(-1)!.ovr));
	}
	all.sort((a, b) => b - a);
	const mean = (xs: number[]) =>
		Math.round((10 * xs.reduce((s, x) => s + x, 0)) / Math.max(1, xs.length)) /
		10;
	return {
		teamOvr: mean(ovrs),
		top30: mean(all.slice(0, 30)),
		top150: mean(all.slice(0, 150)),
		top300: mean(all.slice(0, 300)),
		n: all.length,
	};
};

const classNow = async (season: number) => {
	const prospects = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.draft.year === season);
	return prospects
		.sort((a, b) => b.value - a.value)
		.map((p) => {
			const r = p.ratings.at(-1)!;
			return {
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`,
				real: !!p.real,
				ovr: r.ovr,
				pot: r.pot,
				value: Math.round(p.value * 10) / 10,
				age: season - p.born.year,
				school: p.school ? season - p.school.year0 + 1 : undefined,
				inj: p.injury.gamesRemaining || undefined,
			};
		});
};

test.skipIf(!OUT)(
	"college turned on every way vs pro only",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (row: Record<string, unknown>) =>
			fs.appendFileSync(
				OUT,
				`${JSON.stringify({ league: LEAGUE, year: YEAR, when: WHEN, replace: REPLACE, seed: SEED, ...row })}\n`,
			);
		const t0 = performance.now();
		const secs = () => Math.round((performance.now() - t0) / 1000);
		if (LEAGUE === "random") {
			await createLeague(9941, false);
		} else {
			await createFileLeague(9941);
		}
		const api = (await import("../../worker/api/index.ts")).default as any;

		let turnedOn = WHEN === "pro";
		const turnOn = async () => {
			const before = await snapshotProspects();
			const at = { season: g.get("season"), phase: g.get("phase") };
			if (REPLACE) {
				await api.main.turnOnCollegeLevel();
			} else {
				// Real classes kept: a new league made with College on and the
				// setting switched off (only in a preseason).
				if (g.get("phase") !== PHASE.PRESEASON) {
					throw new Error("PATHS_REPLACE=0 is a preseason turn-on");
				}
				await league.setGameAttributes({
					collegeLevel: true,
					collegeReplaceRealClasses: false,
				});
				await enableCollegeLevelNow();
			}
			turnedOn = true;
			const moved: Record<string, { n: number; d: number[] }> = {};
			const rows = [];
			for (const [pid, b] of before) {
				const p = await idb.cache.players.get(pid);
				if (!p) {
					continue;
				}
				const place = placeOf(p);
				const now = ovrToday(p);
				const key = `${b.real ? "real" : "made-up"} ${place}`;
				const m = (moved[key] ??= { n: 0, d: [] });
				m.n += 1;
				m.d.push(now - b.ovrToday);
				rows.push({
					pid,
					name: b.name,
					real: b.real,
					place,
					draftBefore: b.draftYear,
					draftAfter: p.draft.year,
					rowBefore: b.rowSeason,
					rowAfter: p.ratings.at(-1)!.season,
					bornBefore: b.born,
					bornAfter: p.born.year,
					todayBefore: b.ovrToday,
					todayAfter: now,
					valueBefore: b.value,
					valueAfter: Math.round(p.value * 10) / 10,
				});
			}
			const summary: Record<string, unknown> = {};
			for (const [key, m] of Object.entries(moved)) {
				const sorted = [...m.d].sort((a, b) => a - b);
				summary[key] = {
					n: m.n,
					meanMove:
						Math.round((10 * m.d.reduce((s, x) => s + x, 0)) / m.n) / 10,
					min: sorted[0],
					max: sorted.at(-1),
					over3: m.d.filter((x) => Math.abs(x) > 3).length,
				};
			}
			write({
				type: "turnOn",
				secs: secs(),
				at,
				pending: !!g.get("collegeLevelPending"),
				summary,
				invariants: await invariants(),
				rows,
			});
			console.log(`turned on ${JSON.stringify(at)}: ${secs()} s`);
		};

		{
			const c: Record<string, number> = {};
			for (const p of await idb.cache.players.indexGetAll(
				"playersByTid",
				PLAYER.UNDRAFTED,
			)) {
				const r = p.ratings.at(-1)!;
				const k = `draft ${p.draft.year} row ${r.season} ${p.real ? "real" : "-"}`;
				c[k] = (c[k] ?? 0) + 1;
			}
			write({
				type: "created",
				secs: secs(),
				season: g.get("season"),
				phase: g.get("phase"),
				prospects: c,
				invariants: await invariants(),
				pro: await proStrength(),
			});
		}

		if (WHEN === "preseason") {
			await turnOn();
		}
		if (STOP && turnedOn) {
			return;
		}
		let drafts = 0;
		let guard = 0;
		while (drafts < DRAFTS) {
			guard += 1;
			if (guard > 60) {
				throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
			}
			// (A real league's later seasons can bring an expansion: none here.)
			await noExpansion();
			const ph = g.get("phase");
			if (ph === PHASE.PRESEASON) {
				write({
					type: "preseason",
					secs: secs(),
					season: g.get("season"),
					college: !!g.get("collegeLevel"),
					invariants: await invariants(),
					pro: await proStrength(),
				});
				await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
				if (!turnedOn && WHEN.startsWith("day:")) {
					await game.play(Number(WHEN.slice(4)), conditions);
					await turnOn();
					if (STOP) {
						return;
					}
				}
			} else if (
				ph === PHASE.REGULAR_SEASON ||
				ph === PHASE.AFTER_TRADE_DEADLINE
			) {
				await game.play(
					(await seasonCore.getDaysLeftSchedule()) + 10,
					conditions,
				);
			} else if (ph === PHASE.PLAYOFFS) {
				// The season's injuries, college beside pro, as the regular
				// season ends: how many are out, for how long, how they show.
				write({
					type: "seasonEnd",
					secs: secs(),
					season: g.get("season"),
					college: !!g.get("collegeLevel"),
					injuries: await injuriesNow(),
				});
				await game.play(100, conditions);
			} else if (ph === PHASE.DRAFT_LOTTERY) {
				await phase.newPhase(PHASE.DRAFT, conditions);
			} else if (ph === PHASE.DRAFT) {
				const season = g.get("season");
				const before = await classNow(season);
				await draft.runPicks({ type: "untilEnd" }, conditions);
				const picks = new Map<number, number>();
				for (const p of await idb.cache.players.getAll()) {
					if (p.draft.year === season && p.draft.round > 0) {
						picks.set(
							p.pid,
							(p.draft.round - 1) * g.get("numActiveTeams") + p.draft.pick,
						);
					}
				}
				write({
					type: "draft",
					secs: secs(),
					season,
					college: !!g.get("collegeLevel"),
					players: before.map((row) => ({ ...row, pick: picks.get(row.pid) })),
				});
				console.log(`draft ${season}: ${secs()} s`);
				drafts += 1;
				await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
				if (!turnedOn && WHEN === "pending") {
					await turnOn();
				}
			} else if (ph === PHASE.AFTER_DRAFT) {
				await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
			} else if (ph === PHASE.RESIGN_PLAYERS) {
				await phase.newPhase(PHASE.FREE_AGENCY, conditions);
			} else if (ph === PHASE.FREE_AGENCY) {
				await freeAgents.play(g.get("daysLeft"), conditions);
			} else {
				throw new Error(`phase ${ph}`);
			}
		}
	},
);
