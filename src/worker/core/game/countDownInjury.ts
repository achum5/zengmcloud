import type { PlayerInjury } from "../../../common/types.ts";

// ONE PLAYER'S INJURY AT THE END OF A DAY (play.ts countDownDay): `ticks`
// classic days closer to healed (calendarTicks.ts), healthy once none are
// left. Every player's, games played that day or not - a pro's and, at the
// college level, a school player's (collegeLevel/injuryDays.ts). `healed`:
// it's over, with the score it had (for the news).
export const countDownInjury = (p: { injury: PlayerInjury }, ticks: number) => {
	let changed = false;
	if (p.injury.gamesRemaining > 0) {
		p.injury.gamesRemaining = Math.max(0, p.injury.gamesRemaining - ticks);
		changed = true;
	}
	if (p.injury.type !== "Healthy" && p.injury.gamesRemaining <= 0) {
		const score = p.injury.score;
		p.injury = {
			type: "Healthy",
			gamesRemaining: 0,
		};
		return { changed: true, healed: { score } };
	}
	return { changed, healed: undefined };
};
