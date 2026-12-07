import { g } from "../util/index.ts";
import { idb } from "../db/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getGameProps } from "../core/sportsbook/getGameProps.ts";
import { SPORTSBOOK_PRESEASON_GRANT } from "../../common/sportsbook.ts";
import { walletBeforeLiveGames } from "../core/sportsbook/liveHold.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { isCollegeGid } from "../../common/college.ts";
import { collegeBettorTid } from "../core/sportsbook/collegeLines.ts";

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
		let board: Awaited<ReturnType<typeof getGameProps>>;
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
		const sb = t?.sportsbook;
		const gate = await getLiveGate();
		const wallet = {
			tid: userTid,
			canBet: userTid >= 0,
			// (Without what a game still shown live paid - see liveHold.ts.)
			balance: walletBeforeLiveGames(
				{
					balance: sb?.balance ?? SPORTSBOOK_PRESEASON_GRANT,
					bets: sb?.bets ?? [],
					history: sb?.history ?? [],
				},
				gate.hidden,
				gate.phase === undefined
					? undefined
					: { phase: gate.phase, season: g.get("season") },
			).balance,
		};

		return {
			gid: inputs.gid,
			board,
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
