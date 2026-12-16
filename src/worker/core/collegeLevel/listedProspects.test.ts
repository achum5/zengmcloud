import { afterEach, assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { draft } from "../index.ts";
import { enableCollegeLevel } from "./setup.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import draftScouting from "../../views/draftScouting.ts";
import { getPlayers } from "../../views/playerRatings.ts";
import { listedCollegeProspects } from "./draftClass.ts";

// Pro-side Player Ratings lists a league with college's draft prospects as
// BBGM lists its own: the declared and overseas ones and the college players
// Draft Scouting lists in a coming class, as "DP" (a league mate 12-16 could
// only scout the declared and overseas ones there).

const SEASON = 2026;
const realRandom = Math.random;

beforeEach(async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	idb.league = mockIDBLeague();
	Math.random = makeSeededRandom(2);
});
afterEach(() => {
	Math.random = realRandom;
});

test(
	"Player Ratings lists Draft Scouting's college prospects as draft prospects",
	{ timeout: 600_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		await enableCollegeLevel();

		const listed = new Map(
			[...(await listedCollegeProspects())].map(([p, year]) => [p.pid, year]),
		);
		assert.isAbove(listed.size, 60);

		const rows = await getPlayers(SEASON, "all", [], [], []);
		const byPid = new Map(rows.map((row) => [row.pid, row]));
		// Every listed college player, as a draft prospect of his class.
		for (const [pid, year] of listed) {
			const row = byPid.get(pid);
			assert.isDefined(row, `${pid} listed`);
			assert.strictEqual(row!.tid, PLAYER.UNDRAFTED);
			assert.strictEqual(row!.stats.abbrev, "DP");
			assert.strictEqual(row!.draft.year, year);
			assert.isAbove(row!.ratings.ovr, 0);
			assert.isDefined(row!.contract);
		}
		// No other college player.
		const all = await idb.cache.players.getAll();
		for (const p of all) {
			if (p.school && p.school.exit !== "draft" && !listed.has(p.pid)) {
				assert.isFalse(byPid.has(p.pid), `${p.pid} not listed`);
			}
		}

		// The coming class on Draft Scouting: all on Player Ratings.
		const out: any = await (draftScouting as any).load({
			updateEvents: new Set(["firstRun"]),
			inputs: {},
			prevOutput: {},
			conditions: {},
		});
		assert.isAbove(out.players.length, 40);
		for (const row of out.players) {
			assert.isTrue(byPid.has(row.pid), `#${row.rank} on Player Ratings`);
		}

		// Not on a pro team's list, nor in a past season's.
		const team = await getPlayers(SEASON, 0, [], [], []);
		assert.isFalse(team.some((row) => listed.has(row.pid)));
		const past = await getPlayers(SEASON - 1, "all", [], [], []);
		assert.isFalse(past.some((row) => listed.has(row.pid)));
	},
);
