// UP FOR A THREE, HIS FEET ARE BEHIND THE LINE. A shooter out there knows where it is,
// and sets his feet behind it: toes and all, they may not be on it as he leaves the floor.
// The network has him where he is told and knows of no line, his feet where men's are
// under them - out in front of him by a foot and more, one time in ten. So the steps he
// goes up off are put down that much farther back, and come down there from where he last
// stood: only a foot on its way to the floor goes anywhere else, and one that is down
// already is never moved.

import type { CourtMarks } from "../../../../../common/courtMarks.ts";
import { N3, SIDES } from "./body.ts";

// A shot of his from behind a line: when he leaves the floor for it (ms), and how far a
// point of the floor is from being behind it, `clear` feet off it - which way it would
// have to go, and nothing where it is.
export type FromBehind = {
	up: number;
	short: (x: number, y: number, clear: number) => readonly [number, number];
};

// (The corners' lines run straight along the sidelines, this far up from the rim; round
// from there, the arc.)
const NONE = [0, 0] as const;
export const shortOfLine = (
	marks: Pick<CourtMarks, "arc" | "corner">,
	// (From under the rim, feet.)
	x: number,
	y: number,
	// The way the floor goes from it (1, or -1).
	out: 1 | -1,
	clear = 0,
): readonly [number, number] => {
	const arc = marks.arc + clear;
	const corner = marks.corner + clear;
	const side = Math.abs(y);
	if (x * out < Math.sqrt(marks.arc ** 2 - marks.corner ** 2)) {
		return side >= corner ? NONE : [0, (corner - side) * (y < 0 ? -1 : 1)];
	}
	const far = Math.sqrt(x * x + y * y);
	return far >= arc ? NONE : [(x / far) * (arc - far), (y / far) * (arc - far)];
};

// His shoe goes on past the joint of his toes by so much of how far that is from his ankle -
// and he leaves himself some inches more, as shooters do: he may yet turn on that foot, and
// roll up onto its toes (feet).
const SHOE = 0.3;
const CLEAR = 0.3;
// The feet he goes up off: the last each was down on before he does, gone from it no longer
// before than this (frames) - one he planted on his way out to there may be inside it.
const LAST_ON = 5;
// (Not known yet when he will be off one he is down on as what is made of him ends, it is
// one of them if he goes up no later than so long after that.)
export const STILL_ON = 7;
// (Farther on its way than it was going, no more than so much a frame: a foot, no dart.)
const MORE = 0.55;
// (And back to its own way after, over so many frames in the air.)
const BACK = 7;

const smooth = (u: number) => u * u * (3 - 2 * u);

export const behindLine = (
	X: Float64Array,
	down: Uint8Array,
	n: number,
	past: number,
	last: number,
	// (Which frame he leaves the floor at, in frames of these.)
	up: number,
	short: FromBehind["short"],
): void => {
	for (const [s, [, , ank, toe, heel]] of SIDES.entries()) {
		for (let i = past; i < last; i++) {
			if (!down[i * 2 + s] || down[(i - 1) * 2 + s]) {
				continue;
			}
			// (Down from i on, to e.)
			let e = i;
			while (e + 1 < n && down[(e + 1) * 2 + s]) {
				e++;
			}
			const lifts = e < n - 1;
			if (i > up || (lifts ? e < up - LAST_ON : n - 1 < up - STILL_ON)) {
				i = e;
				continue;
			}
			// How far back all of it has to be, the whole time he stands on it.
			let dx = 0;
			let dy = 0;
			for (let t = i; t <= e && t <= up + 1; t++) {
				const a = t * N3 + ank * 3;
				const b = t * N3 + toe * 3;
				const c = t * N3 + heel * 3;
				for (const [x, y] of [
					[
						X[b]! + (X[b]! - X[a]!) * SHOE,
						X[b + 1]! + (X[b + 1]! - X[a + 1]!) * SHOE,
					],
					[X[c]!, X[c + 1]!],
				] as const) {
					const [mx, my] = short(x + dx, y + dy, CLEAR);
					dx += mx;
					dy += my;
				}
			}
			const much = Math.sqrt(dx * dx + dy * dy);
			if (much < 1e-3) {
				i = e;
				continue;
			}
			// (Off the floor from b on.)
			let b = i - 1;
			while (b >= past && !down[b * 2 + s]) {
				b--;
			}
			const k = Math.min(1, (MORE * (i - b)) / much);
			let till = e + 1;
			while (till < last && till - e < BACK && !down[till * 2 + s]) {
				till++;
			}
			for (let t = b + 1; t < Math.min(till, last); t++) {
				const w =
					k *
					(t < i
						? smooth((t - b) / (i - b))
						: t <= e
							? 1
							: smooth((till - t) / (till - e)));
				for (const p of [ank, toe, heel]) {
					X[t * N3 + p * 3] = X[t * N3 + p * 3]! + dx * w;
					X[t * N3 + p * 3 + 1] = X[t * N3 + p * 3 + 1]! + dy * w;
				}
			}
			i = e;
		}
	}
};
