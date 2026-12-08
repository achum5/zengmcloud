import { afterAll, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { GetLeagueOptionsReal, Player } from "../../common/types.ts";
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
import { enableCollegeLevelNow } from "../../worker/core/collegeLevel/season.ts";
import {
	NON_PRO_TUNING,
	ovrNow,
} from "../../worker/core/collegeLevel/setup.ts";
import { ovrGainToDraft } from "../../worker/views/draftScouting.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { last } from "../../common/utils.ts";
import { isSchoolTid } from "../../common/college.ts";
import { conditions, snapshot } from "./proCollegeRun.ts";
import getPickValues from "../../worker/core/trade/getPickValues.ts";
import { projectCollegeProspects } from "../../worker/core/collegeLevel/draftClass.ts";
import { boardValueOf } from "../../worker/core/collegeLevel/declare.ts";

// PRO TALENT WITH AND WITHOUT COLLEGE (Alex, 2026-12-08: "in 10 years won't
// leagues with college enabled be far more talented than an NBA league with
// normal BBGM draft generation?"). A league played TALENT_SEASONS seasons,
// drafts made; one JSON line a season at the draft lottery (pro talent, the
// class about to be drafted, past drafts' players since) and one at each
// draft (who went where) to TALENT_OUT.
//
// TALENT_MODE: made (random players league), real (real players 2026), file
// (TALENT_FILE, a league file as exported, .json or .json.gz).
// TALENT_COLLEGE: 0 no college; new = on from the start (New League's College
// switch); turnon = League Settings' Turn On College at the first preseason
// (real leagues: classes run free). A file keeps its own setting.
// TALENT_TURN_ON_SEASON=n with turnon: turned on at the n-th preseason
// instead (0 = the first).
// Skipped unless TALENT_OUT is set. ~2.5 min a season with college, 3-5 GB.

const env = (globalThis as any).process?.env ?? {};
const OUT = env.TALENT_OUT as string | undefined;
const MODE = (env.TALENT_MODE ?? "made") as "made" | "real" | "file";
const COLLEGE = (env.TALENT_COLLEGE ?? "0") as "0" | "new" | "turnon";
const TURN_ON_SEASON = Number(env.TALENT_TURN_ON_SEASON ?? 0);
const SEED = Number(env.TALENT_SEED ?? 1);
const SEASONS = Number(env.TALENT_SEASONS ?? 12);

// TALENT_TUNE='{"mid":8}': other non-pro ratings (setup.ts NON_PRO_TUNING).
if (env.TALENT_TUNE) {
	Object.assign(NON_PRO_TUNING, JSON.parse(env.TALENT_TUNE));
}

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

const createMade = async (lid: number) => {
	idb.cache.stopAutoFlush();
	await league.createStream({}, {
		confs: last(defaultGameAttributes.confs).value,
		divs: last(defaultGameAttributes.divs).value,
		fromFile: {
			gameAttributes: undefined,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: undefined,
			teams: undefined,
			version: undefined,
		},
		getLeagueOptions: undefined,
		keptKeys: new Set(),
		lid,
		name: "Talent probe",
		setLeagueCreationStatus: () => {},
		settings: helpers.deepCopy(testDefaultSettings()),
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: helpers.addPopRank(helpers.getTeamsDefault()),
		tid: 0,
	} as any);
};

const createReal = async (lid: number) => {
	idb.cache.stopAutoFlush();
	const getLeagueOptions: GetLeagueOptionsReal = {
		type: "real",
		season: 2026,
		phase: PHASE.PRESEASON,
		randomDebuts: false,
		randomDebutsKeepCurrent: false,
		realDraftRatings: "rookie",
		realStats: "none",
		includePlayers: true,
	};
	const realLeague = await realRosters.getLeague(getLeagueOptions);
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
		keptKeys: new Set(Object.keys(realLeague)),
		lid,
		name: "Talent probe",
		setLeagueCreationStatus: () => {},
		settings: {
			...helpers.deepCopy(testDefaultSettings()),
			realDraftRatings: "rookie",
		},
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: realLeague.teams,
		tid: 0,
	} as any);
};

// A league file as the New League page imports it: its own settings.
const createFromFile = async (lid: number, file: string) => {
	idb.cache.stopAutoFlush();
	const fs = await importNode("node:fs");
	const zlib = await importNode("node:zlib");
	let buf = fs.readFileSync(file);
	if (file.endsWith(".gz")) {
		buf = zlib.gunzipSync(buf);
	}
	const data = JSON.parse(buf.toString("utf8"));
	const ga: Record<string, any> = Array.isArray(data.gameAttributes)
		? Object.fromEntries(
				data.gameAttributes.map((row: any) => [row.key, row.value]),
			)
		: data.gameAttributes;
	const current = (value: any) =>
		Array.isArray(value) &&
		value.length > 0 &&
		value[0] &&
		typeof value[0] === "object" &&
		"start" in value[0]
			? last(value as any[]).value
			: value;
	const settings: Record<string, unknown> = helpers.deepCopy(
		testDefaultSettings(),
	);
	for (const key of Object.keys(settings)) {
		if (ga[key] !== undefined) {
			settings[key] = current(ga[key]);
		}
	}
	// (Schools come in the teams list too; createStream takes them from the
	// stream, the pro teams from here.)
	const proTeams = data.teams.filter((t: any) => !isSchoolTid(t.tid));
	await league.createStream(data, {
		conditions,
		confs: current(ga.confs),
		divs: current(ga.divs),
		fromFile: {
			gameAttributes: ga,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: data.startingSeason ?? ga.startingSeason,
			teams: proTeams,
			version: data.version,
		},
		getLeagueOptions: undefined,
		keptKeys: new Set(Object.keys(data)),
		lid,
		name: "Talent probe (file)",
		setLeagueCreationStatus: () => {},
		settings,
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: proTeams,
		tid: 0,
	} as any);
};

const round1 = (x: number) => Math.round(10 * x) / 10;
const mean = (xs: number[]) =>
	xs.length > 0 ? round1(xs.reduce((a, b) => a + b, 0) / xs.length) : null;
const ovrOf = (p: Player) => last(p.ratings).ovr;
const potOf = (p: Player) => last(p.ratings).pot;

// Where a pro came from: college (a school), made in a BBGM draft class
// (no school, drafted after the league began), or at the start.
const originOf = (p: Player, firstSeason: number) =>
	p.school
		? "college"
		: p.draft.year >= firstSeason && !p.real
			? "bbgmClass"
			: p.draft.year >= firstSeason
				? "realClass"
				: "start";

const drafts = new Map<number, number[]>();

const proTalent = async (season: number, firstSeason: number) => {
	const pros = await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	]);
	const byOvr = [...pros].sort((a, b) => ovrOf(b) - ovrOf(a));
	const ovrs = byOvr.map(ovrOf);
	const top = (n: number) => mean(ovrs.slice(0, n));
	const count = (min: number) => ovrs.filter((x) => x >= min).length;
	const teamOvrs: number[] = [];
	for (const players of Map.groupBy(pros, (p) => p.tid).values()) {
		teamOvrs.push(
			team.ovr(
				players.map((p) => ({
					pid: p.pid,
					injury: { type: "Healthy", gamesRemaining: 0 },
					value: p.value,
					ratings: {
						ovr: ovrOf(p),
						ovrs: last(p.ratings).ovrs,
						pos: last(p.ratings).pos,
					},
				})),
			),
		);
	}
	teamOvrs.sort((a, b) => b - a);
	const fas = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.FREE_AGENT)
	)
		.map(ovrOf)
		.sort((a, b) => b - a);
	const top50 = byOvr.slice(0, 50);
	const origin: Record<string, number> = {};
	for (const p of top50) {
		const o = originOf(p, firstSeason);
		origin[o] = (origin[o] ?? 0) + 1;
	}
	return {
		n: pros.length,
		top1: ovrs[0],
		top5: top(5),
		top10: top(10),
		top50: top(50),
		top150: top(150),
		all: mean(ovrs),
		count70: count(70),
		count65: count(65),
		count60: count(60),
		count55: count(55),
		teamOvr: mean(teamOvrs),
		teamOvrBest: round1(teamOvrs[0]!),
		teamOvrWorst: round1(teamOvrs.at(-1)!),
		ageAll: mean(pros.map((p) => season - p.born.year)),
		ageTop50: mean(top50.map((p) => season - p.born.year)),
		faTop10: mean(fas.slice(0, 10)),
		origin50: origin,
		// By age: players and mean ovr; 60+ players by where they came from.
		byAge: Object.fromEntries(
			(
				[
					["<=22", 0, 22],
					["23-26", 23, 26],
					["27-30", 27, 30],
					["31+", 31, 99],
				] as const
			).map(([key, lo, hi]) => {
				const list = pros.filter(
					(p) => season - p.born.year >= lo && season - p.born.year <= hi,
				);
				return [key, [list.length, mean(list.map(ovrOf))]];
			}),
		),
		origin60: Object.fromEntries(
			Object.entries(
				Object.groupBy(
					byOvr.filter((p) => ovrOf(p) >= 60),
					(p) => originOf(p, firstSeason),
				),
			).map(([k, v]) => [k, v!.length]),
		),
	};
};

const group = (list: Player[], season: number, from: number, to: number) => {
	const slice = list.slice(from, to);
	return {
		ovr: mean(slice.map(ovrOf)),
		pot: mean(slice.map(potOf)),
		age: mean(slice.map((p) => season - p.born.year)),
	};
};

const GROUPS: [string, number, number][] = [
	["1-5", 0, 5],
	["6-14", 5, 14],
	["15-30", 14, 30],
	["31-60", 30, 60],
];

// The class about to be drafted, by value (as the draft goes).
const classNow = async (season: number) => {
	const prospects = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	)
		.filter((p) => p.draft.year === season)
		.sort((a, b) => b.value - a.value);
	return {
		n: prospects.length,
		college: prospects.filter((p) => p.school).length,
		real: prospects.filter((p) => p.real).length,
		...Object.fromEntries(
			GROUPS.map(([key, from, to]) => [
				key,
				group(prospects, season, from, to),
			]),
		),
	};
};

// Every past draft's picks now: mean ovr of the first round and the top 5
// picks still playing, the best of them.
const pastDrafts = async (season: number) => {
	const out: Record<string, unknown> = {};
	for (const [year, pids] of drafts) {
		const players = (await idb.cache.players.getAll()).filter(
			(p) => pids.includes(p.pid) && p.tid !== PLAYER.RETIRED,
		);
		const byPick = new Map(players.map((p) => [p.pid, p]));
		const r1 = pids.slice(0, 30).flatMap((pid) => byPick.get(pid) ?? []);
		const t5 = pids.slice(0, 5).flatMap((pid) => byPick.get(pid) ?? []);
		const all = pids.flatMap((pid) => byPick.get(pid) ?? []);
		out[year] = {
			yrs: season - year,
			r1: mean(r1.map(ovrOf)),
			top5: mean(t5.map(ovrOf)),
			best: Math.max(...all.map(ovrOf)),
			active: all.length,
		};
	}
	return out;
};

// Draft Scouting's columns as the page shows them (without the scouts'
// fuzz): each class's ovr today and projected to its draft, best first, and
// its pids, to compare with the class as it's drafted.
const scoutingNow = async (season: number) => {
	const prospects = (await idb.cache.players.getAllWithSchools()).filter(
		(p) =>
			(p.tid === PLAYER.UNDRAFTED || p.school) &&
			p.draft.year >= season &&
			p.draft.year <= season + 2 &&
			p.tid !== PLAYER.RETIRED &&
			p.draft.round === 0,
	);
	const out: Record<string, unknown> = {};
	for (let y = season; y <= season + 2; y++) {
		const list = prospects.filter((p) => p.draft.year === y);
		const now = list.map((p) => {
			const row = last(p.ratings);
			const today = g.get("collegeLevel")
				? ovrNow(row.ovr, p.born.year, row.season, season)
				: row.ovr;
			const proj = g.get("collegeLevel")
				? today + ovrGainToDraft(p, y, season)
				: row.ovr;
			return { pid: p.pid, today, proj, age: season - p.born.year };
		});
		const top = (key: "today" | "proj", n: number) =>
			mean(
				now
					.map((x) => x[key])
					.sort((a, b) => b - a)
					.slice(0, n),
			);
		out[y] = {
			n: list.length,
			today: {
				top5: top("today", 5),
				top14: top("today", 14),
				top30: top("today", 30),
				top60: top("today", 60),
			},
			proj: {
				top5: top("proj", 5),
				top14: top("proj", 14),
				top30: top("proj", 30),
				top60: top("proj", 60),
			},
			age: mean(now.map((x) => x.age)),
			pids: now.map((x) => x.pid),
		};
	}
	return out;
};

test.skipIf(!OUT)(
	"pro talent with and without college",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const write = (line: object) =>
			fs.appendFileSync(
				OUT,
				`${JSON.stringify({ mode: MODE, college: COLLEGE, seed: SEED, tune: env.TALENT_TUNE, ...line })}\n`,
			);
		const t0 = performance.now();
		if (MODE === "made") {
			await createMade(7700 + SEED);
		} else if (MODE === "real") {
			await createReal(7800 + SEED);
		} else {
			await createFromFile(7900 + SEED, env.TALENT_FILE);
		}
		await league.loadGameAttributes();
		await league.setGameAttributes({
			spectator: true,
			realisticFaces: false,
		} as any);
		for (const event of await idb.cache.scheduledEvents.getAll()) {
			if (event.type === "expansionDraft") {
				await idb.cache.scheduledEvents.delete(event.id);
			}
		}
		if (MODE !== "file" && COLLEGE === "new") {
			// New League's College switch (startCollegeLeague, no school).
			await league.setGameAttributes({ collegeLevel: true });
			await enableCollegeLevelNow();
		}
		const firstSeason = g.get("season");
		if (env.TALENT_LOAD_ONLY) {
			const players = await idb.cache.players.getAll();
			fs.appendFileSync(
				OUT,
				`loaded: season ${firstSeason} phase ${g.get("phase")} college ${g.get("collegeLevel")} players ${players.length} schools ${(await idb.cache.schools.getAll()).length}\n`,
			);
			// What the trade AI prices each season's picks at.
			const pv = await getPickValues();
			const sum = (xs: number[] | undefined, from: number, to: number) =>
				xs ? mean(xs.slice(from, to)) : null;
			for (const [key, xs] of Object.entries(pv)) {
				write({
					pickValues: key,
					n: (xs as number[]).length,
					"1-5": sum(xs as number[], 0, 5),
					"6-14": sum(xs as number[], 5, 14),
					"15-30": sum(xs as number[], 14, 30),
					"31-60": sum(xs as number[], 30, 60),
				});
			}
			write({ scouting: firstSeason, classes: await scoutingNow(firstSeason) });
			// Draft Scouting's own lists (views/draftScouting.ts, no fuzz).
			if (g.get("collegeLevel")) {
				const projected = await projectCollegeProspects();
				const scoutValue = await boardValueOf("scouts");
				const rows: object[] = [];
				const add = (p: Player, y: number) => {
					const row = last(p.ratings);
					const today = ovrNow(row.ovr, p.born.year, row.season, firstSeason);
					rows.push({
						pid: p.pid,
						y,
						age: firstSeason - p.born.year,
						today,
						proj: today + ovrGainToDraft(p, y, firstSeason),
						pot: row.pot,
						value: Math.round(10 * scoutValue(p)) / 10,
						school: p.school ? firstSeason - p.school.year0 + 1 : null,
					});
				};
				for (const p of await idb.cache.players.indexGetAll(
					"playersByTid",
					PLAYER.UNDRAFTED,
				)) {
					add(p, p.draft.year);
				}
				for (const [y, list] of projected.classes) {
					for (const p of list) {
						add(p, y);
					}
				}
				write({ scoutingRows: rows });
			}
			return;
		}
		write({
			scouting: firstSeason,
			classes: await scoutingNow(firstSeason),
		});
		write({
			created: true,
			season: firstSeason,
			phase: g.get("phase"),
			collegeLevel: !!g.get("collegeLevel"),
			secs: Math.round((performance.now() - t0) / 1000),
		});
		const target = firstSeason + SEASONS;
		let preseasons = 0;
		let guard = 0;
		let started = performance.now();
		while (
			!(g.get("season") === target && g.get("phase") === PHASE.PRESEASON)
		) {
			guard += 1;
			if (guard > SEASONS * 60) {
				throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
			}
			// (No expansion drafts along the way: real leagues schedule them.)
			for (const event of await idb.cache.scheduledEvents.getAll()) {
				if (event.type === "expansionDraft") {
					await idb.cache.scheduledEvents.delete(event.id);
				}
			}
			const ph = g.get("phase");
			if (ph === PHASE.PRESEASON) {
				if (
					MODE !== "file" &&
					COLLEGE === "turnon" &&
					preseasons === TURN_ON_SEASON
				) {
					// League Settings' Turn On College in a preseason
					// (api turnOnCollegeLevel).
					const free = (
						await idb.cache.players.indexGetAll(
							"playersByTid",
							PLAYER.UNDRAFTED,
						)
					).some((p) => p.real)
						? { collegeReplaceRealClasses: true }
						: {};
					await league.setGameAttributes({ collegeLevel: true, ...free });
					await enableCollegeLevelNow();
					write({ turnedOn: g.get("season") });
				}
				preseasons += 1;
				await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
			} else if (
				ph === PHASE.REGULAR_SEASON ||
				ph === PHASE.AFTER_TRADE_DEADLINE
			) {
				await game.play(
					(await seasonCore.getDaysLeftSchedule()) + 10,
					conditions,
				);
			} else if (ph === PHASE.PLAYOFFS) {
				await game.play(100, conditions);
			} else if (ph === PHASE.DRAFT_LOTTERY) {
				const season = g.get("season");
				const everyone = await idb.cache.players.getAllWithSchools();
				write({
					season,
					// High schoolers waiting for their recruiting class, and
					// ones committed to a school before enrolling.
					waiting: everyone.filter((p) => p.collegeRecruitYear0 !== undefined)
						.length,
					committed: everyone.filter(
						(p) =>
							p.tid === PLAYER.COLLEGE &&
							p.school &&
							p.school.year0 > season &&
							!p.school.recruited,
					).length,
					secs: Math.round((performance.now() - started) / 1000),
					pro: await proTalent(season, firstSeason),
					cls: await classNow(season),
					past: await pastDrafts(season),
					// The college season (proCollegeRun's look at it).
					...(g.get("collegeLevel")
						? { collegeSeason: ((await snapshot(season, true)) as any).college }
						: {}),
				});
				console.log(
					`season ${season}: ${Math.round((performance.now() - started) / 1000)} s`,
				);
				started = performance.now();
				await phase.newPhase(PHASE.DRAFT, conditions);
			} else if (ph === PHASE.DRAFT) {
				const season = g.get("season");
				await draft.runPicks({ type: "untilEnd" }, conditions);
				const picked = (await idb.cache.players.getAll())
					.filter((p) => p.draft.year === season && p.draft.round > 0)
					.sort(
						(a, b) =>
							a.draft.round - b.draft.round || a.draft.pick - b.draft.pick,
					);
				drafts.set(
					season,
					picked.map((p) => p.pid),
				);
				const byOvr = picked.map(ovrOf).sort((a, b) => b - a);
				write({
					draft: season,
					n: picked.length,
					byOvr: {
						top5: mean(byOvr.slice(0, 5)),
						top14: mean(byOvr.slice(0, 14)),
						top30: mean(byOvr.slice(0, 30)),
						top60: mean(byOvr.slice(0, 60)),
					},
					pids: picked.map((p) => p.pid),
					fromCollege: picked.filter((p) => p.school).length,
					...Object.fromEntries(
						GROUPS.map(([key, from, to]) => [
							key,
							group(picked, season, from, to),
						]),
					),
				});
				await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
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
		// The last preseason: everyone developed once more.
		write({ end: true, pro: await proTalent(g.get("season"), firstSeason) });
	},
);
