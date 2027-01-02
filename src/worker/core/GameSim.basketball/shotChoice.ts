import { realGauss, uniform } from "../../../common/random.ts";

// THE SHOT FITS THE PLAY (the realistic engine, realistic.ts). A team that has
// just won the ball runs at a defense on its way back, and every second it takes
// there is more of a defense to shoot over. How much of one - by how the ball
// was won and how long ago - is all the play has to say about the shot, and it
// says it here once: how soon it goes up (LIVE), who runs it down himself
// (ranDown), where it is from (shotFrom), how easy it is (easier) and who set it
// up (assistedOn). Who is good at what is the players' ratings' to say.
//
// Fit to the NBA's play-by-play of 2023-24, 1,230 games and 173,000 shots (tools:
// /mnt/project-files/threads/sim-engine). Times off a rebound are counted from
// the miss there, as the rebound's own are written down late.

export type PickedShot = "atRim" | "lowPost" | "midRange" | "threePointer";

// FROM THE BALL WON LIVE TO THE SHOT [seconds]: half are up by the median, and
// the rest spread as a log curve, more so on the late side of it.
export type Live = "drb" | "stl";
// A steal is run back from where it is [feet from his own basket]: every foot out
// from there is a hundredth off the time.
const LIVE: Record<Live, { median: number; sooner: number; later: number }> = {
	drb: { median: 9.5, sooner: 0.5, later: 0.5 },
	stl: { median: 4.6, sooner: 0.46, later: 0.67 },
};
// ... but nobody is there before he can have run it: from where it was won to a
// shot in close at the other end, at a sprint [seconds; feet, feet/second]. (118
// steals in 21 tracked games: from his own end 2, 10, 25 and 50% of them by 3.1,
// 3.7, 4.2 and 6.3 seconds.)
const SOONEST = { least: 1, off: 0.3, rim: 88.75, close: 8, pace: 23 };
export const liveSoonest = (feet: number) =>
	Math.max(
		SOONEST.least,
		SOONEST.off + (SOONEST.rim - SOONEST.close - feet) / SOONEST.pace,
	);
// A time drawn sooner than can be is that much later, the ones near it a little:
// as many quick ones as ever, none of them too quick.
export const noSooner = (seconds: number, soonest: number) =>
	Math.sqrt(Math.hypot(seconds ** 2, soonest ** 2));
const USUAL_STEAL = 23; // [feet]
const PER_FOOT = -0.01;
const medianFrom = (won: Live, feet: number) =>
	LIVE[won].median *
	(won === "stl" ? Math.exp(PER_FOOT * (feet - USUAL_STEAL)) : 1);

// How likely a shot `seconds` after the ball was won is, next to others'
export const liveUsual = (
	won: Live,
	seconds: number,
	feet: number = USUAL_STEAL,
) => {
	const { sooner, later } = LIVE[won];
	const x = Math.log(
		Math.max(SOONEST.least / 2, seconds) / medianFrom(won, feet),
	);
	return Math.exp(-((x / (x < 0 ? sooner : later)) ** 2) / 2) / seconds;
};

export const liveSeconds = (
	won: Live,
	latest: number,
	feet: number = USUAL_STEAL,
) => {
	const { sooner, later } = LIVE[won];
	const median = medianFrom(won, feet);
	const soonest = liveSoonest(feet);
	for (let tries = 0; tries < 20; tries++) {
		const x = realGauss(0, 1);
		// (Half of them on either side of the median)
		const seconds = noSooner(
			median * Math.exp(x * (x < 0 ? sooner : later)),
			soonest,
		);
		if (seconds <= latest) {
			return seconds;
		}
	}
	return uniform(Math.min(soonest, latest / 2), latest);
};

// How often the man who stole it takes it all the way himself, beyond his part of
// any other shot: 63% of the shots a second after a steal are his, 26% at five -
// near his own basket he has the whole floor and help ahead of him, out at half
// court there is nobody in front.
export const ranDown = (seconds: number, feet: number) =>
	Math.min(0.9, 0.2 + 0.02 * Math.min(feet, 47)) *
	Math.exp(-((seconds / 3.7) ** 2.5));

// WHAT THE SHOT IS UP AGAINST. `early`: how much of the defense isn't back yet,
// 1 as the ball is won and 0 from SET_BY on; a dead ball gives it all the time
// it wants. `late`: how far into the last seconds of the shot clock. `loose`: an
// own board just now - the defense is there, but turned round.
export type Look = {
	early: number;
	late: number;
	loose: number | undefined; // [seconds since]
};
const SET_BY = 10.3; // [seconds]
// Lost on the way to their own basket, they turn round for it this much later than
// off a miss they saw go up: shots at the rim 2.5, 4.5 and 6.5 seconds on are 69,
// 47 and 30% of the NBA's.
export const STOLEN_LATER = 1; // [seconds]
const LATE = 7.5; // [seconds]

const clamp = (x: number) => (x < 0 ? 0 : x > 1 ? 1 : x);

export const lookAt = ({
	sinceWon,
	sinceOwnBoard,
	shotClock,
}: {
	// [seconds], of a ball won live or taken out after a basket
	sinceWon: number | undefined;
	sinceOwnBoard: number | undefined;
	shotClock: number;
}): Look => ({
	early: sinceWon === undefined ? 0 : clamp(1 - sinceWon / SET_BY),
	late: clamp(1 - shotClock / LATE),
	loose: sinceOwnBoard,
});

// Nobody back at all: the first seconds of it
export const nobodyBack = (early: number) => early ** 3;

// WHERE IT IS FROM. Each on the odds (logs): what the play is worth to a shot
// from there, next to a set defense. Running at nobody it is a layup, a little
// later the open three, and no jumper from in between is worth stopping for;
// late in the clock it is whatever is left.
const FROM = {
	threePointer: { early: 0.95, nobodyBack: -4.2, late: 0 },
	atRim: { early: 0.8, nobodyBack: 2.35, late: 0 },
	lowPost: { early: -1.2, nobodyBack: 2.2, late: 0.4 },
	midRange: { early: -2.6, nobodyBack: -0.5, late: 0.7 },
};
// ... from a set, next to one at the rim, for a man as good at all of it.
const SET: Record<"atRim" | "lowPost" | "midRange", number> = {
	atRim: 1.37,
	lowPost: 1,
	midRange: 0.68,
};
// What he is good at is what he goes for: his rating from there, to these powers.
const HIS_GAME = { atRim: 1.35, lowPost: 0.88, midRange: 0.88 };

// After an own board: a three thrown out to, most of all about four seconds on,
// and hardly a jumper from in between.
const KICK_OUT = { odds: 1.2, at: 4, within: 2.7 };
const LOOSE = { atRim: 0.7, midRange: -0.9 };

const fromPlay = (shot: PickedShot, { early, late }: Look) => {
	const { early: a, nobodyBack: b, late: c } = FROM[shot];
	return a * early + b * nobodyBack(early) + c * late;
};

// How much likelier than from a set (its odds) the shot is a three
export const threeOdds = (look: Look) =>
	look.loose === undefined
		? Math.exp(fromPlay("threePointer", look))
		: 1 +
			KICK_OUT.odds *
				Math.exp(-(((look.loose - KICK_OUT.at) / KICK_OUT.within) ** 2));

// Which two it is, given how good he is from each place
export const twoFrom = (
	look: Look,
	ratings: Record<"atRim" | "lowPost" | "midRange", number>,
) => {
	const weight = (shot: "atRim" | "lowPost" | "midRange") =>
		SET[shot] *
		Math.max(0.05, ratings[shot]) ** HIS_GAME[shot] *
		Math.exp(
			fromPlay(shot, look) +
				(look.loose === undefined || shot === "lowPost"
					? 0
					: LOOSE[shot] * nobodyBack(clamp(1 - look.loose / SET_BY))),
		);
	const atRim = weight("atRim");
	const lowPost = weight("lowPost");
	let r = Math.random() * (atRim + lowPost + weight("midRange"));
	r -= atRim;
	if (r < 0) {
		return "atRim" as const;
	}
	return r < lowPost ? ("lowPost" as const) : ("midRange" as const);
};

// HOW EASY IT IS: with nobody back, this much of what he would miss goes in (80%
// of the NBA's shots at the rim in the first five seconds, 67% from a set), and
// fewer go in with the shot clock running out.
const OPEN = { atRim: 1.1, lowPost: 0.5, midRange: 0.2, threePointer: 0.08 };
const MOST_OPEN = 0.55;
const FORCED = 0.12;
export const easier = (probMake: number, shot: PickedShot, look: Look) =>
	(probMake +
		Math.max(0, 1 - probMake) *
			Math.min(MOST_OPEN, OPEN[shot] * nobodyBack(look.early))) *
	(1 - FORCED * look.late);

// WHO SET IT UP, next to a set (on the odds): the man who won the ball and goes
// himself had nobody's help; a man already ahead was thrown it.
const PASSED = { himself: -2.5, ahead: 1.75 };
// ... and right after it there is no time for two passes: whoever won it threw it,
// if anybody did. As likely as not so many seconds on (there, off a steal: 83% of
// those set up inside 3.5 seconds, 49% at six).
const ONE_PASS = 4;
export const timeForOnePass = (sinceWon: number) =>
	1 / (1 + (sinceWon / ONE_PASS) ** 4);
export const assistedOn = (look: Look, wonItHimself: boolean) =>
	Math.exp(
		wonItHimself
			? PASSED.himself * Math.sqrt(look.early)
			: PASSED.ahead * look.early,
	);
