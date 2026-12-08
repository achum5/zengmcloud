import { afterAll, beforeAll, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { makeSeededRandom } from "../../common/random.ts";
import type { GetLeagueOptionsReal } from "../../common/types.ts";
import {
	draft,
	freeAgents,
	game,
	league,
	phase,
	realRosters,
	season as seasonCore,
} from "../../worker/core/index.ts";
import { catchUpCollegeSeason } from "../../worker/core/collegeLevel/season.ts";
import { ovrNow } from "../../worker/core/collegeLevel/setup.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import { conditions } from "./proCollegeRun.ts";

// DRAFT CLASSES AFTER COLLEGE IS TURNED ON MID-SEASON IN A REAL PLAYERS
// LEAGUE (Alex, 2026-12-08: the 2026 class far better, AJ Dybantsa from #1
// to #19, the 2027 class "awful"). A real players league from the 2026
// season is played TURN_ON_DAYS days, then (TURN_ON_MODE=college) college is
// turned on as League Settings' Turn On College does (classes run free), or
// (pro) not; then played through TURN_ON_DRAFTS drafts. Each class as its
// draft starts (everyone in it, by value) and where each was picked: one
// JSON line a draft to TURN_ON_OUT. Skipped unless TURN_ON_OUT is set
// (~10 min a run, ~4 GB).

const env = (globalThis as any).process?.env ?? {};
const OUT = env.TURN_ON_OUT as string | undefined;
const MODE = (env.TURN_ON_MODE ?? "college") as "college" | "pro";
const SEED = Number(env.TURN_ON_SEED ?? 1);
const DAYS = Number(env.TURN_ON_DAYS ?? 90);
const DRAFTS = Number(env.TURN_ON_DRAFTS ?? 2);
// TURN_ON_SNAPSHOT=1: also one line as college is turned on (or not), every
// real prospect not yet drafted as Draft Scouting shows him then (ratings as
// of now) with his real draft year.
const SNAPSHOT = !!env.TURN_ON_SNAPSHOT;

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

const createRealLeague = async (lid: number) => {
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
			// (Without it, every prospect is put in this season's class.)
			version: realLeague.version,
		},
		getLeagueOptions,
		keptKeys,
		lid,
		name: "Turn on classes probe",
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
	await league.loadGameAttributes();
	await league.setGameAttributes({
		spectator: true,
		realisticFaces: false,
	} as any);
	// (No expansion draft along the way.)
	for (const event of await idb.cache.scheduledEvents.getAll()) {
		if (event.type === "expansionDraft") {
			await idb.cache.scheduledEvents.delete(event.id);
		}
	}
};

// Everyone in this season's class as its draft starts.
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
				// Seasons at school (college leavers), or none.
				school: p.school ? season - p.school.year0 + 1 : undefined,
			};
		});
};

test.skipIf(!OUT)(
	"draft classes after college turned on mid-season",
	{ timeout: 24 * 3600 * 1000 },
	async () => {
		const fs = await importNode("node:fs");
		const t0 = performance.now();
		await createRealLeague(9931);
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		await game.play(DAYS, conditions);
		console.log(
			`created + ${DAYS} days: ${Math.round((performance.now() - t0) / 1000)} s, phase ${g.get("phase")}`,
		);
		// Each real prospect's real draft year, before college moves it.
		const realYear = new Map<number, number>();
		for (const p of await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		)) {
			if (p.real) {
				realYear.set(p.pid, p.draft.year);
			}
		}
		if (MODE === "college") {
			await league.setGameAttributes({
				collegeLevel: true,
				collegeReplaceRealClasses: true,
			});
			const nights = await catchUpCollegeSeason(async (done, of) => {
				if (done % 10 === 0 || done === of) {
					console.log(
						`caught up ${done}/${of}: ${Math.round((performance.now() - t0) / 1000)} s`,
					);
				}
			});
			console.log(
				`college on, ${nights} nights caught up: ${Math.round((performance.now() - t0) / 1000)} s`,
			);
		}
		if (SNAPSHOT) {
			const season = g.get("season");
			const players = [];
			for (const [pid, dy] of realYear) {
				const p = await idb.cache.players.get(pid);
				if (!p) {
					continue;
				}
				const r = p.ratings.at(-1)!;
				players.push({
					pid,
					name: `${p.firstName} ${p.lastName}`,
					dy,
					ovr: ovrNow(r.ovr, p.born.year, r.season, season),
					pot: r.pot,
					value: Math.round(p.value * 10) / 10,
					school: p.school !== undefined,
				});
			}
			fs.appendFileSync(
				OUT,
				`${JSON.stringify({ snapshot: true, mode: MODE, seed: SEED, season, players })}\n`,
			);
		}
		let drafts = 0;
		let guard = 0;
		while (drafts < DRAFTS) {
			guard += 1;
			if (guard > 40) {
				throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
			}
			const ph = g.get("phase");
			if (ph === PHASE.PRESEASON) {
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
				fs.appendFileSync(
					OUT,
					`${JSON.stringify({
						mode: MODE,
						seed: SEED,
						season,
						secs: Math.round((performance.now() - t0) / 1000),
						players: before.map((row) => ({
							...row,
							pick: picks.get(row.pid),
						})),
					})}\n`,
				);
				console.log(
					`draft ${season}: ${Math.round((performance.now() - t0) / 1000)} s`,
				);
				drafts += 1;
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
	},
);
