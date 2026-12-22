import { g, helpers } from "../util/index.ts";
import { idb } from "../db/index.ts";
import { defineView, type ViewArgs } from "../util/defineView.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getGameProps } from "../core/sportsbook/getGameProps.ts";
import { SPORTSBOOK_PRESEASON_GRANT } from "../../common/sportsbook.ts";
import { walletBeforeLiveGames } from "../core/sportsbook/liveHold.ts";
import type { SportsbookTeamInfo } from "../core/sportsbook/getLines.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { isCollegeGid, sidOfTid } from "../../common/college.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { collegeBettorTid } from "../core/sportsbook/collegeLines.ts";

// When it is and how its teams stand, for the top of its page - and in college
// who they are (schools aren't in the UI's teamInfoCache).
const goingIn = async (gid: number, tids: [number, number]) => {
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
	let schools: SportsbookTeamInfo | undefined;
	if (college) {
		schools = {};
		for (const tid of tids) {
			const school = await idb.cache.schools.get(sidOfTid(tid));
			if (school) {
				schools[tid] = {
					abbrev: school.abbrev,
					region: school.region,
					name: school.name,
					imgURL: schoolLogo(school),
					colors: school.colors,
				};
			}
		}
	}
	return {
		date: game?.date,
		tip: game?.tip,
		records,
		schools,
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
			going: board
				? await goingIn(inputs.gid, [board.home.tid, board.away.tid])
				: undefined,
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
