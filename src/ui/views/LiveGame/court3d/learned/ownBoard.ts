// WHO GETS HIS OWN SIDE'S MISS, AND FROM WHERE. The game says which of the
// four mates comes down with a miss, by his ratings; where he was as it went up
// was drawn as if nobody knew, so he was anywhere: 25 ft from the rim at the
// median, NBA ones 10.6.
//
// Of the four, an NBA one is likelier to be the one who gets it the nearer he
// is, and so, told who it is, he is likelier to be near: each place he may be
// laid in for the shot, or at a catch just before it, is worth as much more as
// NBA men there got it more often. Nobody is moved in who was not on his way:
// it is only which of them has the place by the rim. (The run in off the shot
// NBA ones made too is creepIn's, floor/inGame.ts.)
//
// 505 of them, 81 SportVU games of 2015-16, conditional on the other three.

import { between } from "./offRoom.ts";

// How far from the rim he is, ft.
const OWN_AT = [3, 6, 9, 12, 16, 20, 24, 28];
// The log of how much likelier he is the one, so long before it leaves the
// shooter's hand (OWN_BEFORE, s), next to a man 16 ft out.
const OWN_BEFORE = [0, 1, 2, 3];
const OWN_ODDS = [
	[0.85, 0.85, 0.63, 0.31, 0, -0.2, -0.68, -1.19],
	[0.5, 0.42, 0.33, 0.14, 0, -0.19, -0.7, -1.29],
	[0.6, 0.55, 0.36, 0.2, 0, -0.03, -0.24, -0.78],
	[0.42, 0.34, 0.2, 0.08, 0, -0.05, -0.4, -0.7],
];

// (Of a place he is to be in so long before the shot: none of it from
// OWN_FROM s before it on.)
export const OWN_FROM = 3.5;

export const ownBoardRow = (before: number): number[] => {
	const [i, w] = between(OWN_BEFORE, before);
	const a = OWN_ODDS[i]!;
	const b = OWN_ODDS[Math.min(i + 1, OWN_ODDS.length - 1)]!;
	return a.map((v, k) => v + (b[k]! - v) * w);
};

export const ownBoardOf = (row: number[], r: number): number => {
	const [i, w] = between(OWN_AT, r);
	const a = row[i]!;
	return a + (row[Math.min(i + 1, row.length - 1)]! - a) * w;
};
