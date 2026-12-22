import { g, helpers } from "../util/index.ts";
import { idb } from "../db/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import {
	getGameProps,
	type GamePropsBoard,
} from "../core/sportsbook/getGameProps.ts";
import { walletShown } from "../core/sportsbook/liveHold.ts";
import { bookSchools } from "../core/sportsbook/bookSchools.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { isCollegeGid } from "../../common/college.ts";
import { collegeBettorTid } from "../core/sportsbook/collegeLines.ts";

// When it is and how its teams stand, for the top of its page - and in college
// who they are (schools aren't in the UI's teamInfoCache).
const goingIn = async ({ gid, home, away }: GamePropsBoard) => {
	const tids = [home.tid, away.tid];
	const college = isCollegeGid(gid);
	const game = college
		? (await idb.cache.collegeSchedule()).find((row) => row.gid === gid)
		: await idb.cache.schedule.get(gid);
	const records = await Promise.all(
		tids.map(async (tid) => {
			const ts = await idb.cache.teamSeasons.indexGet(
				"teamSeasonsByTidSeason",
				[tid, g.get("season")],
			);
			return ts && helpers.formatRecord(ts);
		}),
	);
	return {
		date: game?.date,
		tip: game?.tip,
		records,
		// (Its best men, by what the book has them down for.)
		men: [home, away].map(
			({ players: [man] }) => man && { pid: man.pid, name: man.name },
		),
		schools: college ? await bookSchools(tids) : undefined,
	};
};

// The "click into a game" prop board - one specific game's full player/team/
// game props, computed on demand (see getGameProps.ts for why this is kept
// separate from the main sportsbook board).
const processInputs = (params: RouteParams<"sportsbookGame">) => ({
	gid: params.gid !== undefined ? Number.parseInt(params.gid) : -1,
});

const updateSportsbookGame = async ({
	inputs,
	updateEvents,
	prevInputs,
}: ViewArgs<typeof processInputs>) => {
	if (
		inputs.gid !== prevInputs?.gid ||
		updateEvents.has("firstRun") ||
		updateEvents.has("gameSim") ||
		updateEvents.has("newPhase") ||
		updateEvents.has("playerMovement") ||
		updateEvents.has("gameAttributes") ||
		updateEvents.has("watchList") ||
		updateEvents.has("liveGames")
	) {
		let board: GamePropsBoard | undefined;
		try {
			board = await getGameProps(inputs.gid);
		} catch (error) {
			console.error("Sportsbook game props unavailable", error);
			board = undefined;
		}

		// A college game's bets come from the school this device coaches
		// (none: -1, lines only).
		const college = isCollegeGid(inputs.gid);
		const userTid = college ? (collegeBettorTid() ?? -1) : g.get("userTid");
		const t = await idb.cache.teams.get(userTid);
		const wallet = {
			tid: userTid,
			canBet: userTid >= 0,
			// (Without what a game still shown live paid - see liveHold.ts.)
			balance: walletShown(t?.sportsbook, await getLiveGate(), g.get("season"))
				.balance,
		};

		return {
			gid: inputs.gid,
			board,
			going: board ? await goingIn(board) : undefined,
			wallet,
			season: g.get("season"),
			college,
		};
	}
};

export default defineView({
	id: "sportsbookGame",
	processInputs,
	load: updateSportsbookGame,
});
