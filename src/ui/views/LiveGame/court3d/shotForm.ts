// HOW A MAN SHOOTS, learned: not one man's shot played back, but what is the same in
// forty NBA men's off film, and how each of them differs from it (tools/court3d-film,
// shotform.py). A man here is a few numbers - so much of each way they differ - and
// out of those comes a whole shot nobody on film ever took: how low he goes, how soon
// the ball is up, where he sets it, how far round he stands, how his legs hang.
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
const AT = SHOT_FORM.at;
const LINE_AT = SHOT_FORM.lineAt;
const WAYS = SHOT_FORM.dip.length - 1;
// (His hips' and his ribs' angles in twentieths of a degree, how wide his feet are in
// two hundredths of a foot, which way an arm points in thousandths - and so much of
// each way he differs in thirtieths.)
const ONE = HAS.map((k) =>
	/^(up|fo)[NF]/.test(k) ? 0.001 : k.startsWith("wide") ? 0.005 : 0.05,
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
	mean: Float64Array;
	line: Float64Array;
	ways: Int8Array;
	men: Int8Array;
};
let read: Read | undefined;
const form = (): Read =>
	(read ??= {
		mean: pairs(SHOT_FORM.mean),
		line: pairs(SHOT_FORM.line),
		ways: bytes(SHOT_FORM.ways),
		men: bytes(SHOT_FORM.men),
	});

// (How many there are, and how many of them, the first, are clean.)
export const MEN_CLEAN = SHOT_FORM.clean;
export const MEN = SHOT_FORM.many;

// Him so long (seconds) after the ball leaves his fingers, all of HAS.
export type FormAt = { t: number; v: Float64Array };
// (Standing at the line his legs do little, and it is not where men differ.)
const LINE_LEGS = 0.4;
const LEGS = HAS.map((k) => /^(hip[NF]|knee|wide|spin)/.test(k));
const between = (
	at: readonly number[],
	t: number,
): readonly [i: number, w: number] => {
	let i = 1;
	while (i < at.length - 1 && t > at[i]!) {
		i++;
	}
	const w = (t - at[i - 1]!) / (at[i]! - at[i - 1]!);
	return [i - 1, Math.max(0, Math.min(1, w))];
};
export const formOf = (man: number, line = false): FormAt[] => {
	const { mean, line: lineMean, ways, men } = form();
	const own = Array.from(
		{ length: WAYS },
		(_, k) => men[man * WAYS + k]! / MAN,
	);
	const [middle, ...differ] = SHOT_FORM.dip as [number, ...number[]];
	const dip = own.reduce((sum, z, k) => sum + z * differ[k]!, middle);
	// (Up to the bottom of his dip as every one of them, and from there up as long as
	// it takes him.)
	const from = line ? SHOT_FORM.lineDip : middle;
	const to = line ? (SHOT_FORM.lineDip * dip) / middle : dip;
	return (line ? LINE_AT : AT).map((x, i) => {
		const v = new Float64Array(WIDE);
		const base = line ? lineMean : mean;
		const [j, w] = line
			? between(AT, x < 0 ? (x * middle) / from : x)
			: ([i, 0] as const);
		for (let d = 0; d < WIDE; d++) {
			let y = base[i * WIDE + d]!;
			for (let k = 0; k < WAYS; k++) {
				const o = (k * AT.length + j) * WIDE + d;
				const a = ways[o]!;
				const b = w > 0 ? ways[o + WIDE]! : a;
				y +=
					own[k]! *
					(a + (b - a) * w) *
					SHOT_FORM.step[d]! *
					(line && LEGS[d] ? LINE_LEGS : 1);
			}
			v[d] = y;
		}
		return { t: x >= 0 ? x : x >= from ? (x * to) / from : x - from + to, v };
	});
};
// (The bottom of his dip, seconds from letting it go.)
export const dipOf = (man: number, line = false): number => {
	const own = form().men;
	const [middle, ...differ] = SHOT_FORM.dip as [number, ...number[]];
	let dip = middle;
	for (let k = 0; k < WAYS; k++) {
		dip += (own[man * WAYS + k]! / MAN) * differ[k]!;
	}
	return line ? (SHOT_FORM.lineDip * dip) / middle : dip;
};
export const formHas = (k: string): number => HAS.indexOf(k);
