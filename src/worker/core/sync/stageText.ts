import { PHASE } from "../../../common/constants.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import type { PlayoffSeries } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { phaseTextOf } from "../../util/updatePhase.ts";
import { season } from "../index.ts";

const playoffRound = ({ currentRound }: PlayoffSeries) =>
	currentRound === -1 ? "play-in" : `round ${currentRound + 1}`;

// Where in its season the league is, for a save of it to be known by.
export const stageText = async () => {
	const phase = g.get("phase");
	let more: string | undefined;
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		const next = (await season.getSchedule())[0];
		more =
			next && `${bySport({ football: "week", default: "day" })} ${next.day}`;
	} else if (phase === PHASE.PLAYOFFS) {
		const series = await idb.cache.playoffSeries.get(g.get("season"));
		more = series && playoffRound(series);
	} else if (phase === PHASE.FREE_AGENCY) {
		const days = g.get("daysLeft");
		more = `${days} ${days === 1 ? "day" : "days"} left`;
	}
	return more === undefined
		? phaseTextOf(phase)
		: `${phaseTextOf(phase)}, ${more}`;
};

// The season whose end this is after, if it's after one.
export const seasonOver = () =>
	g.get("phase") > PHASE.PLAYOFFS ? g.get("season") : undefined;
