import type { CourtSwitches } from "../../../../common/types.ts";
import { possessionSimHere } from "./possession/setting.ts";

// Every man stepped (see stepper.ts) - unless this device says not to:
// court3dStep = "0" in its local storage.
export const stepHere = () => {
	try {
		return localStorage.getItem("court3dStep") !== "0";
	} catch {
		return true;
	}
};

// THIS DEVICE'S OWN 3D SWITCHES decide only the games it sims: told to the
// worker (see util/tellCourtSwitches.ts), which keeps them with each game
// (see worker/util/courtRatings.ts), and every device then stages that game
// the way this one does (see stageCourt.ts). A game that kept none: each
// device its own.
export const courtSwitchesHere = (): CourtSwitches => ({
	possession: possessionSimHere(),
	step: stepHere(),
});

// A game's own switches, if it kept them (see the live game's box score,
// worker/views/liveGame.ts).
export const switchesOf = (boxScore: unknown): CourtSwitches | undefined => {
	const s = (boxScore as { courtSwitches?: unknown } | undefined)
		?.courtSwitches as Partial<CourtSwitches> | undefined;
	return s && typeof s.possession === "boolean" && typeof s.step === "boolean"
		? { possession: s.possession, step: s.step }
		: undefined;
};
