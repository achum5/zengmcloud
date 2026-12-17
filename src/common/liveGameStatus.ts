import { periodOfShort } from "./getPeriodName.ts";
import type { MpLiveGame } from "./types.ts";

// Where a game being played live stands, the way a scoreboard puts it: the
// period over the clock, Half (after Q2, or a college game's H1) or End Q3
// on a break, Final at the buzzer, Delayed while the screen playing it has
// gone quiet.
export const statusLines = (game: MpLiveGame): string[] => {
	if (game.gameOver) {
		return ["Final"];
	}
	const score = game.score;
	if (!score || !score.q) {
		return ["Live"];
	}
	const clock = score.clock.trim();
	if (/^[.0:]+$/.test(clock)) {
		const period = periodOfShort(score.q);
		return [
			period && period.period * 2 === period.numPeriods
				? "Half"
				: `End ${score.q}`,
		];
	}
	if (game.stalled) {
		return [`${score.q} ${clock}`.trim(), "Delayed"];
	}
	if (game.paused) {
		return [`${score.q} ${clock}`.trim(), "Paused"];
	}
	return clock ? [score.q, clock] : [score.q];
};
