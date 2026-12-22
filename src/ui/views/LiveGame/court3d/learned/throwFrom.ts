// WHERE THE MAN THROWING IT IS BY THE CATCH. Of the five he is laid first
// (engine.ts lay), and the longer he was to have it the nearer the rim: a pass
// 3 to 4.5 s off, 20 in 100 were laid inside 12 ft, NBA men there 10; one
// farther off, 30 and 11. His place is what he goes to, so he walked in
// through all of his hold - got out top and thrown 3-5 s on, let go of a
// median 22 ft out, NBA 27 - and a screen for him came to a man already in at
// the elbow. NBA men with it that long are out there still, waiting on one.
//
// THROW_FROM[t][d]: added to his odds (logits) of each place, by how far it is
// from the rim (THROW_FT, ft) and how long till the catch (THROW_AT, s). NBA
// men's share of each over ours, as many starting as far out: 6,742 passes of
// 21 SportVU games of 2015-16, 3,742 of ours laid without it.
import { between } from "./screenUse.ts";

const THROW_AT = [0.5, 1.5, 2.5, 3.7, 6];
const THROW_FT = [2, 6, 10, 14, 18, 22, 26, 30, 34];
// prettier-ignore
const THROW_FROM: number[][] = [
	[0, 0, 0, 0, 0, 0, 0, 0, 0],
	[-0.1, -0.1, -0.1, -0.05, -0.05, -0.05, 0, 0.1, 0.1],
	[-0.6, -0.55, -0.35, -0.1, 0.05, 0.1, 0.1, 0.2, 0.1],
	[-1.2, -0.7, -0.45, -0.1, 0, 0.1, 0.25, 0.2, 0.2],
	[-1.2, -1, -0.7, 0, 0.05, 0.3, 0.35, 0.3, 0],
];
// (As long till the catch as dt, s.)
export const throwFromRow = (dt: number): number[] => {
	const [i, a] = between(THROW_AT, dt);
	const row = THROW_FROM[i]!;
	return a > 0 ? row.map((v, k) => v + (THROW_FROM[i + 1]![k]! - v) * a) : row;
};
export const throwFromOf = (row: number[], ft: number): number => {
	const [j, e] = between(THROW_FT, ft);
	return e > 0 ? row[j]! + (row[j + 1]! - row[j]!) * e : row[j]!;
};
