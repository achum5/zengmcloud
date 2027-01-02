import type { TurnoverKind as SimKind } from "../../../../worker/core/GameSim.basketball/turnovers.ts";
import type { Call, RawEvent } from "./director.ts";
import type { TurnoverKind } from "./plays.ts";

// HOW THE BALL IS LOST, as the game has it (the worker's turnovers.ts): the
// director stages that, and where it says, and the pass meant for the man it was
// meant for. The original engine says none of it (and no game played before this
// did): then it is drawn, in the shares the NBA loses it (see beatTurnover).
const STAGED: Record<SimKind, TurnoverKind> = {
	badPass: "pass",
	lostBall: "lost",
	travel: "travel",
	charge: "charge",
	screen: "screen",
	stepOut: "stepOut",
	backcourt: "backcourt",
	threeSeconds: "threeSeconds",
	doubleDribble: "doubleDribble",
	shotClock: "shotClock",
	fiveSeconds: "fiveSeconds",
};

export type HowLost = {
	kind: TurnoverKind;
	// Who it was meant for
	to?: number;
	// [feet from the baseline his team goes at, across]
	spot?: readonly [number, number];
};

export const howLost = (e: RawEvent): HowLost | undefined => {
	const kind = STAGED[e.kind as SimKind];
	// (Read here, not with common/shotSpots.ts's spotOf: staging may only use
	// math that comes out the same in every browser - see sameMath.ts.)
	const spot = e.spot as readonly [number, number] | undefined;
	return (
		kind && {
			kind,
			to: e.pidTo,
			spot: spot?.every(Number.isFinite) ? spot : undefined,
		}
	);
};

// The sets it can go wrong in that way: most ways of losing it off the dribble
// are any drive's, and a man is caught in the lane where a big man goes to screen.
export const IN_SETS: Partial<
	Record<TurnoverKind, Partial<Record<TurnoverKind, number>>>
> = {
	travel: { travel: 0.4, lost: 0.6 },
	stepOut: { lost: 1 },
	backcourt: { lost: 1 },
	doubleDribble: { lost: 1 },
	threeSeconds: { screen: 1 },
};

// What the official calls
export const CALLED: Partial<Record<TurnoverKind, Call>> = {
	travel: "travel",
	charge: "offensive",
	screen: "offensive",
	stepOut: "out",
	backcourt: "violation",
	threeSeconds: "violation",
	doubleDribble: "violation",
	shotClock: "clock",
	fiveSeconds: "clock",
};

// Off to where he loses it, if that is farther than this from where he is, and no
// farther than that [feet]; on his own team's side of half court once he is there.
export const TO_IT = { least: 4, most: 20 };
// Caught going back over half court, or stepping out, from no farther than this
export const OVER_MOST = 24;
// Stood in the lane till it is called [ms]
export const IN_LANE_MS = 1700;
// Picked up, and dribbled again [ms]
export const DRIBBLED_AGAIN = { held: 450, on: 550 };

// Out of bounds with it: a step over the line (ft), and the whistle as the
// official has seen it (ms).
export const OVER_LINE = { by: 1, seen: 250 };

// TIED UP by two men, each with his hands on it: this long till it is whistled (ms).
export const TIED_FOR = 800;
