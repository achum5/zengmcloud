import {
	NO_LOTTERY_DRAFT_TYPES,
	PHASE_TEXT,
	PHASE,
} from "../../common/constants.ts";
import { COLLEGE_PHASE_TEXT } from "../../common/college.ts";
import g from "./g.ts";
import local from "./local.ts";
import { toUI, toUIWithoutWaiting } from "./toUI.ts";
import type { Conditions, Phase } from "../../common/types.ts";
import { league } from "../core/index.ts";
import { getPhaseShown } from "./liveGameGate.ts";

export const phaseTextOf = (phase: Phase) => {
	let text: string = PHASE_TEXT[phase];

	if (
		phase === PHASE.DRAFT_LOTTERY &&
		(g.get("repeatSeason") ||
			g.get("forceHistoricalRosters") ||
			NO_LOTTERY_DRAFT_TYPES.has(g.get("draftType")))
	) {
		text = "after playoffs";
	}

	if (g.get("college")) {
		text = COLLEGE_PHASE_TEXT[phase] ?? text;
	}

	return `${g.get("season")} ${text}`;
};

// Calculate phase text in worker rather than UI, because here we can easily cache it in the meta database
//
// The phase shown, which isn't the real one while a game whose tip-off moved it
// on is still being played live (see util/liveGameGate.ts).
async function updatePhase(conditions?: Conditions) {
	const phaseText = phaseTextOf(await getPhaseShown());

	if (phaseText !== local.phaseText) {
		local.phaseText = phaseText;
		toUI("updateLocal", [
			{
				phaseText,
			},
		]);

		// Update phase in meta database. No need to have this block updating the UI or anything.
		league.updateMeta({
			phaseText,
			season: g.get("season"),
		});
	} else if (conditions !== undefined) {
		toUIWithoutWaiting(
			"updateLocal",
			[
				{
					phaseText,
				},
			],
			conditions,
		);
	}
}

export default updatePhase;
