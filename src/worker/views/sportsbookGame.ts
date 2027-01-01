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
import type { LiveBoard } from "../core/sportsbook/liveProps.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { getLiveShown } from "../util/liveGameShown.ts";
import { collegeNightsDated } from "../core/collegeLevel/proDays.ts";
import { player } from "../core/index.ts";
import { collegeDayDate, isCollegeGid } from "../../common/college.ts";
import { collegeBettorTid } from "../core/sportsbook/collegeLines.ts";

// A side's best man, by what the book has him down for, and his season.
const bestMan = async (
	{ players: [man], tid }: GamePropsBoard["home"],
	college: boolean,
): Promise<LiveBoard["going"]["men"][number]> => {
	const row = man && (await idb.cache.players.get(man.pid));
	if (!row) {
		return undefined;
	}
	const p = await player.format(row, {
		attrs: ["pid"],
		season: g.get("season"),
		stats: ["pts", "trb", "ast"],
		showNoStats: true,
		showRookies: true,
		tid,
		// (Averages as they stood before any league mate's live game.)
		liveShown: await getLiveShown(),
		level: college ? "college" : "pro",
	});
	return {
		pid: man.pid,
		name: man.name,
		averages: p && {
			pts: p.stats.pts ?? 0,
			reb: p.stats.trb ?? 0,
			ast: p.stats.ast ?? 0,
		},
	};
};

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
		date:
			game && college
				? collegeNightsDated(g.get("season"))
					? collegeDayDate(g.get("season"), game.day)
					: undefined
				: game?.date,
		tip: game?.tip,
		records,
		men: await Promise.all([home, away].map((side) => bestMan(side, college))),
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
