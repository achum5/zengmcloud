import type { Miss, MissedFrom } from "./boards.ts";
import { nobodyBack, type Look } from "./shotChoice.ts";

// WHAT STOPS A TRIP SHORT, AND WHAT THE WHISTLE IS FOR (the realistic engine,
// realistic.ts). How a trip began says how likely the ball is lost on it, or a
// man fouled away from a shot: a team that has it in its front court already has
// less of either to get through. A shot draws its foul by how much of the
// defense is back - with nobody there, whoever gets there late hits him - and
// hardly any as the shot clock runs out. Under the boards men push. The rest is
// the small change of a real game: a pass kicked, the ball tied up, a shot
// swatted on its way down. Who loses it, who fouls and who draws it is the
// players' ratings' to say.
//
// Fit to the NBA's play-by-play of 2023-24, 1,230 games and 285,000 trips (tools:
// /mnt/project-files/threads/sim-engine, step5).

// BY HOW THE TRIP BEGAN: with the ball kept after a whistle, off an own board
// played on, off a steal, or any other way. Each next to the original's one
// chance for all of them.
export type Began = "kept" | "ownBoard" | "stl" | "fresh";
const LOST: Record<Began, number> = {
	kept: 0.89,
	ownBoard: 1.04,
	stl: 0.785,
	fresh: 0.855,
};
// (The ball is lost less often than in the original, and good hands are to be
// worth as much as there: so they count for more, next to the defense's.)
const HANDS = 1.35;
export const lostOn = (began: Began, prob: number, usual: number) =>
	usual > 0 ? LOST[began] * prob * (prob / usual) ** (HANDS - 1) : 0;
export const FOULED: Record<Began, number> = {
	kept: 0.45,
	ownBoard: 0.57,
	stl: 0.63,
	fresh: 0.765,
};

// More of them are taken from him than there.
export const STOLEN = 1.06;

// FOULED ON THE SHOT, next to a set defense with time on the shot clock: on the
// run, 28% of the shots up in the first two seconds after a steal (4% six seconds
// on), and in the last seconds of the clock half as many.
const ON_THE_RUN = { missed: 2.2, made: 1.2 };
const FORCED = -0.7;
const MOST = 0.5;
type Shot = { probMake: number; probMissAndFoul: number; probAndOne: number };
export const fouledOn = (
	{ probMake, probMissAndFoul, probAndOne }: Shot,
	{ early, late }: Look,
): Shot => {
	const nobody = nobodyBack(early);
	const make = Math.min(1, Math.max(0, probMake));
	// Fouled on a miss it is no shot. Of those that are, as many go in as before.
	const before = (1 - make) * probMissAndFoul;
	const now = Math.min(
		Math.max(MOST, before),
		before * Math.exp(ON_THE_RUN.missed * nobody + FORCED * late),
	);
	const left = before < 1 ? (make * (1 - now)) / (1 - before) : 0;
	return {
		probMake: left,
		probMissAndFoul: left < 1 ? now / (1 - left) : 0,
		probAndOne: probAndOne * Math.exp(ON_THE_RUN.made * nobody),
	};
};

// UNDER THE BOARDS, of all misses: a foul by the other side, which leaves it with
// the shooter's, and by one of his own, which loses it - on top of the ones that
// go out of bounds (boards.ts). The long ones more than the short ones: there is
// time to box out, and to go over somebody's back.
const LOOSE_BALL: Record<MissedFrom | "blocked", Record<LooseBall, number>> = {
	tip: { other: 0.013, own: 0.0077 },
	rim: { other: 0.0078, own: 0.0083 },
	post: { other: 0.0132, own: 0.0094 },
	mid: { other: 0.0142, own: 0.0103 },
	three: { other: 0.0163, own: 0.0107 },
	ft: { other: 0.0032, own: 0.0067 },
	blocked: { other: 0.0029, own: 0.0041 },
};
export type LooseBall = "other" | "own";
// `fouls`: how tightly the game is called, 1 in today's NBA
export const looseBallFoul = (
	{ from, blocked }: Miss,
	fouls: number,
): LooseBall | undefined => {
	const { other, own } = LOOSE_BALL[blocked ? "blocked" : from];
	const r = Math.random() / fouls;
	return r < other ? "other" : r < other + own ? "own" : undefined;
};
// Who: the men going for it, on either side, and the one in the best place to get
// it is who they go through. (Per point of his rebounding, on the odds; and the
// power it counts to.)
export const GOES_FOR_IT: Record<LooseBall, number> = { other: 1.3, own: 5.4 };
export const IN_THE_WAY = 4;

// PLAY STOPS, AND NOBODY HAS DONE MUCH WRONG, of all trips: the ball knocked out
// of bounds by the defense, kicked by it, or tied up by two men who then jump for
// it.
export type Stop = "knockedOut" | "kicked" | "heldBall";
const STOPS: Record<Stop, number> = {
	knockedOut: 0.01,
	kicked: 0.0035,
	heldBall: 0.0028,
};
export const playStops = (): Stop | undefined => {
	let r = Math.random();
	for (const [stop, often] of Object.entries(STOPS) as [Stop, number][]) {
		r -= often;
		if (r < 0) {
			return stop;
		}
	}
};
// The jump is won by who had the ball this often, against a man who jumps as well
// as he does.
export const KEEPS_JUMP = 0.7;

// SWATTED ON ITS WAY DOWN, or off the rim: of the shots that count as made. By
// the shot blockers (the power their blocking counts to).
const GOALTENDED: Record<string, number> = {
	atRim: 0.0118,
	lowPost: 0.0133,
	midRange: 0.0009,
	putBack: 0.0052,
};
export const goaltended = (shot: string) =>
	Math.random() < (GOALTENDED[shot] ?? 0);
export const GOALTENDER = 7;
