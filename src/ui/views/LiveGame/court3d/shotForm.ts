// HOW A MAN SHOOTS, as real men do: what is the same in some forty NBA men's jump shots
// off film, and how each of them differs from it (tools/court3d-film, shotform.py) - and
// in the tracked free throws of fourteen. A man here is a few numbers, so much of each
// way they differ, as one real man has them: how low he goes, how soon the ball is up,
// where he sets it, how far round he stands, how his legs hang.
//
// What makes them all one shot, and what ours put together by hand never had: the
// ball is up at his forehead while his knees are still bent, and his legs and his arm
// go off together.
//
// Which way his arms point, not their angles (see armWay in poses.ts): those can be
// added up. Plain arithmetic, the same to the bit on every device.

import { SHOT_FORM } from "./shotForm.data.ts";

const HAS = SHOT_FORM.has;
const WIDE = HAS.length;
// (His hips' and his ribs' angles in twentieths of a degree, how wide his feet are in
// two hundredths of a foot, which way an arm points in thousandths - and so much of
// each way he differs in thirtieths.)
const ONE = HAS.map((k) =>
	/^(up|fo)[FN]/.test(k) ? 0.001 : k.startsWith("wide") ? 0.005 : 0.05,
);
const MAN = 30;

const bytes = (s: string): Int8Array => {
	const b = atob(s);
	const out = new Int8Array(b.length);
	for (let i = 0; i < b.length; i++) {
		out[i] = b.charCodeAt(i);
	}
	return out;
};
const pairs = (s: string): Float64Array => {
	const b = bytes(s);
	const out = new Float64Array(b.length / 2);
	for (let i = 0; i < out.length; i++) {
		out[i] = ((b[2 * i]! & 255) + 256 * b[2 * i + 1]!) * ONE[i % WIDE]!;
	}
	return out;
};
type Read = {
	at: readonly number[];
	mean: Float64Array;
	ways: Int8Array;
	step: readonly number[];
	// The bottom of his dip: the middle one's, and what each way they differ is of it.
	dip: readonly number[];
	men: Int8Array;
};
// (Jump shots, and free throws by themselves: nobody shoots them as he does a jumper.)
const read: { shot?: Read; line?: Read } = {};
const form = (line: boolean): Read =>
	line
		? (read.line ??= {
				at: SHOT_FORM.lineAt,
				mean: pairs(SHOT_FORM.line),
				ways: bytes(SHOT_FORM.lineWays),
				step: SHOT_FORM.lineStep,
				dip: SHOT_FORM.lineDip,
				men: bytes(SHOT_FORM.lineMen),
			})
		: (read.shot ??= {
				at: SHOT_FORM.at,
				mean: pairs(SHOT_FORM.mean),
				ways: bytes(SHOT_FORM.ways),
				step: SHOT_FORM.step,
				dip: SHOT_FORM.dip,
				men: bytes(SHOT_FORM.men),
			});
// (How much of each way he differs, off the middle one.)
const ownOf = ({ dip, men }: Read, man: number): number[] => {
	const ways = dip.length - 1;
	const his = (man * ways) % men.length;
	return Array.from({ length: ways }, (_, k) => men[his + k]! / MAN);
};
const dipIn = ({ dip }: Read, own: readonly number[]): number =>
	own.reduce((sum, z, k) => sum + z * dip[k + 1]!, dip[0]!);

// (How many there are, and how many of them, the first, are clean.)
export const MEN_CLEAN = SHOT_FORM.clean;
export const MEN = SHOT_FORM.many;

// Him so long (seconds) after the ball leaves his fingers, all of HAS.
export type FormAt = { t: number; v: Float64Array };
export const formOf = (man: number, line = false): FormAt[] => {
	const his = form(line);
	const { at, mean, ways, step } = his;
	const own = ownOf(his, man);
	// (Up to the bottom of his dip as every one of them, and from there up as long as
	// it takes him.)
	const from = his.dip[0]!;
	const to = dipIn(his, own);
	return at.map((x, i) => {
		const v = new Float64Array(WIDE);
		for (let d = 0; d < WIDE; d++) {
			let y = mean[i * WIDE + d]!;
			for (const [k, z] of own.entries()) {
				y += z * ways[(k * at.length + i) * WIDE + d]! * step[d]!;
			}
			v[d] = y;
		}
		return { t: x >= 0 ? x : x >= from ? (x * to) / from : x - from + to, v };
	});
};
// (The bottom of his dip, seconds from letting it go.)
export const dipOf = (man: number, line = false): number => {
	const his = form(line);
	return dipIn(his, ownOf(his, man));
};
export const formHas = (k: string): number => HAS.indexOf(k);
