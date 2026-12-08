import { afterAll, beforeAll, test } from "vitest";
import { makeSeededRandom } from "../../common/random.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { idb } from "../../worker/db/index.ts";
import { g } from "../../worker/util/index.ts";
import { game, league, phase } from "../../worker/core/index.ts";
import { season as seasonCore } from "../../worker/core/index.ts";
import { enableCollegeLevel } from "../../worker/core/collegeLevel/index.ts";
import draftScouting from "../../worker/views/draftScouting.ts";
import { conditions, createLeague } from "./proCollegeRun.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";

// Draft Scouting with a college level, in a league whose made-up classes
// are marked real and replaced by college (collegeReplaceRealClasses): the
// classes after turn-on, the page's projected classes, and how many of the
// projected class actually declare. Skipped unless DRAFT_SCOUTING_PROBE=1.

const env = (globalThis as any).process?.env ?? {};
const importNode = (name: string) => import(/* @vite-ignore */ name);
const realRandom = Math.random;

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	Math.random = makeSeededRandom(3);
	(idb as any).league = undefined;
});
afterAll(() => {
	Math.random = realRandom;
});

// Every class, a load each (the page shows one class at a time).
const view = async () => {
	const load = async (focusSeason?: number) =>
		(await (draftScouting as any).load({
			updateEvents: new Set(["firstRun"]),
			inputs: { focusSeason },
		})) as {
			draftYears: number[];
			season: number;
			players: {
				pid: number;
				rank: number;
				lastName: string;
				ovr: number;
				pot: number;
				age: number;
				school?: { region: string };
			}[];
		};
	const first = await load();
	const seasons = [first];
	for (const year of first.draftYears.slice(1)) {
		seasons.push(await load(year));
	}
	return { seasons };
};

const show = async (label: string) => {
	const { seasons } = await view();
	console.log(
		`--- ${label} (season ${g.get("season")} phase ${g.get("phase")})`,
	);
	for (const s of seasons) {
		const fromSchool = s.players.filter((p) => p.school).length;
		console.log(
			`${s.season}: ${s.players.length} prospects, ${fromSchool} from college; top 8: ${s.players
				.slice(0, 8)
				.map(
					(p) =>
						`${p.age}/${p.ovr}/${p.pot}${p.school ? ` ${p.school.region}` : " -"}`,
				)
				.join(", ")}`,
		);
	}
	return seasons;
};

test.skipIf(!env.DRAFT_SCOUTING_PROBE)(
	"draft scouting probe",
	{ timeout: 3600 * 1000 },
	async () => {
		await createLeague(9900, false);
		for (const p of await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		)) {
			p.real = true;
			p.college = "Real U";
			await idb.cache.players.put(p);
		}
		await league.setGameAttributes({
			collegeLevel: true,
			collegeReplaceRealClasses: true,
		});
		await enableCollegeLevel();
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		const college = await collegeLevelPlayers();
		console.log(
			`after turn-on: ${prospects.length} prospects (${prospects.filter((p) => p.real && !p.school).length} real kept, ${prospects.filter((p) => p.school).length} committed), ${college.length} college players (${college.filter((p) => p.real).length} real)`,
		);
		for (const [year, ps] of Map.groupBy(prospects, (p) => p.draft.year)) {
			console.log(
				`  class ${year}: ${ps.length}, kept colleges ${[...new Set(ps.filter((p) => !p.school).map((p) => p.college))].join("|")}`,
			);
		}

		await show("preseason");
		await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		const projected = await show("regular season");
		const projectedTop = new Set(
			projected[0]!.players
				.filter((p) => p.school)
				.slice(0, 30)
				.map((p) => p.pid),
		);
		await game.play((await seasonCore.getDaysLeftSchedule()) + 10, conditions);
		await game.play(100, conditions);
		await show("draft lottery");
		const declared = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
		).filter((p) => p.draft.year === g.get("season") && p.school);
		const hit = declared.filter((p) => projectedTop.has(p.pid)).length;
		console.log(
			`${declared.length} from college in the class; ${hit} of the projected top 30 college players are in it`,
		);
		await phase.newPhase(PHASE.DRAFT, conditions);
		await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
		await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
		await show("re-signing");
	},
);
