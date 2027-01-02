import type { TeamNum } from "../../../common/types";
import { PlayByPlayLoggerBase } from "../GameSim/PlayByPlayLoggerBase.ts";
import type { Spot, TurnoverKind } from "./turnovers.ts";

export type BlockType =
	| "blkAtRim"
	| "blkLowPost"
	| "blkMidRange"
	| "blkTp"
	| "blkTipIn"
	| "blkPutBack";
export type FgaType = "fgaAtRim" | "fgaLowPost" | "fgaMidRange" | "fgaPutBack";
export type FgMissType =
	| "missPutBack"
	| "missAtRim"
	| "missLowPost"
	| "missMidRange"
	| "missTp"
	| "missTipIn";
export type FgMakeNormalType =
	// fgAtRim/AndOne, ft,fgPutBack/AndOne excluded because they are handled separately
	| "fgLowPost"
	| "fgLowPostAndOne"
	| "fgMidRange"
	| "fgMidRangeAndOne"
	| "tp"
	| "tpAndOne"
	| "fgTipIn"
	| "fgTipInAndOne";

// (goaltend: counted, as he swatted it on its way down)
type FgMakeWithoutAstType = "fgPutBack" | "fgPutBackAndOne";
type FgMakeWithDefenderType = "fgAtRimAndOne" | "fgAtRim";
export type FgMakeType =
	| FgMakeNormalType
	| FgMakeWithoutAstType
	| FgMakeWithDefenderType;
type PlayByPlayEventInputScore =
	| {
			type: FgMakeWithDefenderType;
			t: TeamNum;
			pid: number;
			pidDefense: number;
			pidAst: number | undefined;
			clock: number;
			pidFoul: number | undefined;
			goaltend?: number;
	  }
	| {
			type: FgMakeNormalType;
			t: TeamNum;
			pid: number;
			pidAst: number | undefined;
			clock: number;
			pidFoul: number | undefined;
			goaltend?: number;
	  }
	| {
			type: FgMakeWithoutAstType;
			t: TeamNum;
			pid: number;
			clock: number;
			pidFoul: number | undefined;
			goaltend?: number;
			// Tipped back up, never in his hands
			tip?: true;
	  }
	| {
			type: "ft";
			t: TeamNum;
			pid: number;
			clock: number;
	  };

// How it was lost, where he had it and who his pass was meant for, as far as the
// engine says (see turnovers.ts)
type HowLost = {
	kind?: TurnoverKind;
	spot?: Spot;
	pidTo?: number;
};

type PlayByPlayEventInputNoScore =
	| {
			type: "fgaPutBack" | FgMissType;
			t: TeamNum;
			pid: number;
			clock: number;
			tip?: true;
	  }
	| {
			type:
				| BlockType
				| Exclude<FgaType, "fgaPutBack">
				| "drb"
				| "orb"
				| "foulOut"
				| "injury"
				| "missFt";
			t: TeamNum;
			pid: number;
			clock: number;
	  }
	| {
			type: "jumpBall";
			t: TeamNum;
			pid: number;
			pid2: number;
			clock: number;
			// Not at center, in the middle of a period: the circle they jump at [feet
			// from the baseline the winner's team goes at]
			circle?: number;
	  }
	| {
			// The ball tied up: who had it, who got his hands on it too, and where
			type: "heldBall";
			t: TeamNum;
			pid: number;
			pidBy: number;
			spot: Spot;
			clock: number;
	  }
	| {
			type: "fgaTp" | "fgaTpFake";
			t: TeamNum;
			pid: number;
			clock: number;
			desperation: boolean;
	  }
	| {
			type: "fgaTipIn";
			t: TeamNum;
			pid: number;
			clock: number;
			pidPass: number;
	  }
	| {
			type: "gameOver";
	  }
	| {
			type: "overtime";
			clock: number;
			period: number;
	  }
	| {
			type: "pfNonShooting";
			t: TeamNum;
			pid: number;
			clock: number;
			// Fouled on purpose, to stop the clock (or before a three)
			onPurpose?: true;
			// Under the boards, nobody having the ball: the man he went through
			pidLoose?: number;
	  }
	| {
			type: "pfBonus" | "pfFG" | "pfTP";
			t: TeamNum;
			pid: number;
			pidShooting: number;
			clock: number;
			onPurpose?: true;
			pidLoose?: number;
	  }
	| {
			type: "period";
			clock: number;
			period: number;
	  }
	| ({
			type: "stl";
			t: TeamNum;
			pid: number;
			pidTov: number;
			outOfBounds: boolean;
			clock: number;
	  } & HowLost)
	| {
			type: "sub";
			t: TeamNum;
			pids: number[];
			pidsOff: number[];
			clock: number;
	  }
	| ({
			type: "tov";
			t: TeamNum;
			pid: number;
			outOfBounds: boolean;
			clock: number;
	  } & HowLost)
	| {
			type: "elamActive";
			target: number;
	  }
	| {
			type: "timeout";
			t: TeamNum;
			numLeft: number;
			advancesBall: boolean;
			// Television's own, which costs neither team one
			official?: true;
			clock: number;
	  }
	| {
			type: "endOfPeriod";
			t: TeamNum;
			reason: "runOutClock" | "noShot" | "intentionalFoul";
			clock: number;
	  }
	| {
			type: "outOfBounds";
			t: TeamNum;
			on: "offense" | "defense";
			clock: number;
			// Not out at all: this man kicked it
			pidKicked?: number;
	  }
	| {
			type: "shootoutStart";
			rounds: number;
			clock: number;
	  }
	| {
			type: "shootoutTeam";
			t: TeamNum;
			pid: number;
	  }
	| {
			type: "shootoutShot";
			t: TeamNum;
			pid: number;
			made: boolean;
	  }
	| {
			type: "shootoutTie";
	  }
	| {
			type: "timeouts";
			timeouts: [number, number];
	  };

type PlayByPlayEventInput =
	| PlayByPlayEventInputScore
	| PlayByPlayEventInputNoScore;

// Only add period to scoring events, since they are used for scoringSummary
type PlayByPlayEventScore = PlayByPlayEventInputScore & { period: number };

// shotClock: seconds left on the shot clock when the event happened, on every
// event that carries a game clock. The sim runs one (a possession can't use more
// than SHOT_CLOCK seconds) but kept it to itself, so the live court had to guess
// it from who had the ball - and guessed wrong whenever the sim gave a fresh
// clock the court didn't know about (an offensive rebound, a foul, a timeout),
// running the one on screen down to 0 with play going on.
// thrownIn: who threw the ball in and who got it, on the first thing that happens
// on a trip that began with a throw-in.
// guards: who has whom on a trip, on the first thing that happens on it: the
// defenders, in the order of the men they have by then (common/whoGuards.ts).
// switched: two of them traded men on the way there: whose, and the clock as they
// did.
// touches: who had the ball on the way there, and the clock as it got to him
// (GameSim.basketball/passes.ts).
export type Touch = [pid: number, clock: number];
export type Switched = [man: number, other: number, clock: number];
export type PlayByPlayEventOutput = (
	| PlayByPlayEventScore
	| PlayByPlayEventInputNoScore
) & {
	shotClock?: number;
	thrownIn?: [thrower: number, catcher: number];
	guards?: number[];
	switched?: Switched;
	touches?: Touch[];
};

const scoringTypes: Set<PlayByPlayEventInput["type"]> = new Set([
	"fgAtRim",
	"fgAtRimAndOne",
	"fgLowPost",
	"fgLowPostAndOne",
	"fgMidRange",
	"fgMidRangeAndOne",
	"ft",
	"tp",
	"tpAndOne",
] satisfies PlayByPlayEventInputScore["type"][]);

const isScoringPlay = (
	event: PlayByPlayEventInput,
): event is PlayByPlayEventInputScore => {
	return scoringTypes.has(event.type);
};

class BasketballPlayByPlayLogger extends PlayByPlayLoggerBase<PlayByPlayEventOutput> {
	private period = 1;
	// Reads the sim's shot clock. Set by the game sim.
	shotClockSource: (() => number) | undefined;
	// The throw-in the next line is to carry
	thrownIn: [number, number] | undefined;
	// ... and who has whom
	guards: number[] | undefined;
	switched: Switched | undefined;
	// ... and who had the ball
	touches: Touch[] | undefined;
	constructor(active: boolean) {
		super(active);
	}

	// Nothing said of it yet
	tripBegins() {
		this.thrownIn = undefined;
		this.guards = undefined;
		this.switched = undefined;
		this.touches = undefined;
	}

	logEvent(event: PlayByPlayEventInput) {
		if (!this.active) {
			return;
		}

		if (event.type === "period" || event.type === "overtime") {
			this.period = event.period;
		}

		const shotClock =
			this.shotClockSource && "clock" in event
				? Math.max(0, Math.round(this.shotClockSource() * 10) / 10)
				: undefined;
		const added: Pick<
			PlayByPlayEventOutput,
			"shotClock" | "thrownIn" | "guards" | "switched" | "touches"
		> = shotClock === undefined ? {} : { shotClock };
		if (this.thrownIn) {
			added.thrownIn = this.thrownIn;
		}
		if (this.guards) {
			added.guards = this.guards;
		}
		if (this.switched) {
			added.switched = this.switched;
		}
		if (this.touches) {
			added.touches = this.touches;
		}
		this.tripBegins();

		if (isScoringPlay(event)) {
			this.playByPlay.push({
				...event,
				...added,
				period: this.period,
			});
		} else {
			this.playByPlay.push({ ...event, ...added });
		}
	}
}

export default BasketballPlayByPlayLogger;
