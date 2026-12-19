import { afterEach, assert, describe, test } from "vitest";
import { RATINGS } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { player, team } from "../index.ts";
import { g, helpers } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { setSyncEngine } from "../sync/engineHolder.ts";

// Roster composition ranks every team on its true ratings, whatever this device
// shows of them: Coarse Ratings (and its "Your team exempt") changes only the
// players' numbers shown, never where a team ranks.

const OWN = 0;
const BETTER = 1;
const WORSE = 2;

// Every rating of every player on each team
const LEVELS = new Map([
	[OWN, 55],
	[BETTER, 58],
	[WORSE, 52],
]);

const setup = async ({
	coarse,
	exceptUserTeam = false,
}: {
	coarse: boolean;
	exceptUserTeam?: boolean;
}) => {
	resetG();
	g.setWithoutSavingToDB("season", 2010);
	g.setWithoutSavingToDB("numTeams", LEVELS.size);
	g.setWithoutSavingToDB("numActiveTeams", LEVELS.size);
	g.setWithoutSavingToDB("userTid", OWN);
	// (A cloud league: every mate's team, so no fuzz.)
	g.setWithoutSavingToDB("userTids", [OWN, BETTER]);
	g.setWithoutSavingToDB("hideRatingsOnesDigit", coarse);
	g.setWithoutSavingToDB("hideRatingsOnesDigitExceptUserTeam", exceptUserTeam);
	g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamCloudOnly", false);
	g.setWithoutSavingToDB("hideRatingsOnesDigitUserTeamToo", false);

	const players = [];
	let pid = 0;
	for (const [tid, level] of LEVELS) {
		for (let i = 0; i < 13; i++) {
			const p: any = {
				pid,
				...player.generate(tid, 25, 2006, false, DEFAULT_LEVEL),
			};
			pid += 1;
			p.tid = tid;
			const row: any = { ...p.ratings[0], season: 2010, fuzz: 0 };
			for (const rating of RATINGS) {
				row[rating] = level;
			}
			row.ovr = level;
			row.pot = level + 5;
			p.ratings = [row];
			players.push(p);
		}
	}

	const teams = helpers
		.getTeamsDefault()
		.slice(0, LEVELS.size)
		.map(team.generate);
	await resetCache({ players, teams });
};

const ranksOf = async (tid: number) => {
	const rosterComposition = await team.getRosterComposition(tid);
	assert(rosterComposition);
	return Object.values(rosterComposition.byKey).map((groups) =>
		groups.map((group) => group.rank),
	);
};

afterEach(() => {
	setSyncEngine(undefined);
});

describe.skipIf(__SPORT !== "basketball")(
	"Roster composition ranks on true ratings",
	() => {
		test("own team exact, everyone else's tens digit: still ranked on the true ratings", async () => {
			await setup({ coarse: false });
			const exact = await ranksOf(OWN);
			for (const groups of exact) {
				assert.deepStrictEqual(groups, [2, 2]);
			}

			await setup({ coarse: true, exceptUserTeam: true });
			assert.deepStrictEqual(await ranksOf(OWN), exact);
		});

		test("everyone on the tens digit: no ties at the same decade", async () => {
			// (55, 58 and 52 are all a 5.)
			await setup({ coarse: true });
			for (const groups of await ranksOf(OWN)) {
				assert.deepStrictEqual(groups, [2, 2]);
			}
		});

		test("the players' numbers are shown as this device shows them", async () => {
			await setup({ coarse: true, exceptUserTeam: true });

			const own = await team.getRosterComposition(OWN);
			const ownPlayer = own!.byKey.hgt![0]!.players[0]!;
			assert.strictEqual(ownPlayer.ovr, 55);
			assert.strictEqual(ownPlayer.pot, 60);
			assert.strictEqual(ownPlayer.value, 55);

			const other = await team.getRosterComposition(BETTER);
			const otherPlayer = other!.byKey.hgt![0]!.players[0]!;
			assert.strictEqual(otherPlayer.ovr, 5);
			assert.strictEqual(otherPlayer.pot, 6);
			assert.strictEqual(otherPlayer.value, 5);
		});
	},
);
