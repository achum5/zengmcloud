import { type ArmsHead, type Book, readBook } from "./arms.ts";
import { MOVER_WASM } from "./mover.wasm.ts";

// THE LITTLE NETWORK A MAN'S BODY COMES OUT OF (see mover.ts), taught on real
// men off film (tools/court3d-mover/): its numbers, and its sums in WebAssembly
// (mover.c). Two looks a window: from nothing to a rough idea of him, and from
// that to him. Each look is a few small steps, a third of a millisecond each
// (see Job), so that nobody waits for him: they are done a few a picture, ahead
// of when he is seen.

// So many moments a window, fifteen a second - two to a token - and so many
// numbers he is made of and told by at each: see mover.ts.
export const FRAMES = 48;
export const NX = 70;
export const NC = 102;
// (And so many more, taught to be up against another man: see mover.ts Contact.)
export const NC_MEETS = 17;
// (And whose arms he has, his hands free: see arms.ts.)
export const NC_ARMS = 15;
// (And how low he is, how wide he stands, how far he leans, which foot is ahead, how
// far he leans to a side.)
export const NC_LOW = 6;
const TOKENS = FRAMES / 2;

type Head = {
	v: number;
	D: number;
	N: number;
	FF: number;
	H: number;
	// How much of the noise is left between the two looks.
	TM: number;
	mu: number[];
	sd: number[];
	// How many numbers each part of it is, and what one of each is: a byte a
	// number, there too (mover.c) - or 0, as they are.
	parts: [n: number, one: number][];
	// Whether it was taught to guard the man with the ball.
	guards?: true;
	// Whether it was taught to get a hand up somewhere by a moment.
	reaches?: true;
	// Whether it was taught to dribble, and to hold the ball.
	handles?: true;
	// Whether it was taught to catch a pass, hold it his own way and throw one.
	passes?: true;
	// Whether it was taught by men as they are (markers on them, their weight over their
	// feet), not as a reader of film has them (see carriage.ts).
	asMen?: true;
	// (Told when he leaves the floor and how high: his leaps are his own.)
	leaps?: true;
	// (Taught to go to the rim: his layups and dunks are his own.)
	finishes?: true;
	// (Told whom he is up against: he sets his own screens, gets by one, boxes out.)
	meets?: true;
	// (Told at his second look which foot he has made his mind up is next: see
	// footfalls.ts.)
	feet?: true;
	// (Told whose arms he has with nothing in his hands: those men's, after the parts.)
	arms?: ArmsHead;
};
type Sums = {
	memory: WebAssembly.Memory;
	room: (bytes: number) => number;
	size: (d: number, h: number, ff: number, nin: number, nout: number) => void;
	cosAt: () => number;
	sinAt: () => number;
	outAt: () => number;
	// (Of every matrix, what one of it is: see `parts`.)
	begin: (
		at: number,
		tokens: number,
		w: number,
		one: number,
		b: number,
	) => void;
	block: (
		p: number,
		look: number,
		tokens: number,
		...ones: [number, number, number, number]
	) => void;
	end: (p: number, tokens: number, one: number) => void;
};
export type Net = {
	guards: boolean;
	reaches: boolean;
	handles: boolean;
	passes: boolean;
	asMen: boolean;
	leaps: boolean;
	finishes: boolean;
	meets: boolean;
	feet: boolean;
	arms?: Book;
	// How many numbers a moment he is told.
	told: number;
	mu: Float32Array;
	sd: Float32Array;
	TM: number;
	// What goes in (tokens of two moments, each what he is and is told), what comes
	// out (tokens of NOUT).
	into: Float32Array;
	out: Float32Array;
	outWide: number;
	steps: number;
	// The `k`th step of look `look` (0, 1), of `tokens` tokens.
	step: (look: 0 | 1, k: number, tokens: number) => void;
	bytes: number;
};

const bytesOf = (b64: string): Uint8Array<ArrayBuffer> => {
	const s = atob(b64);
	const out = new Uint8Array(s.length);
	for (let i = 0; i < s.length; i++) {
		out[i] = s.charCodeAt(i);
	}
	return out;
};

// (Its file: how long the head is, the head, then every number in a byte.)
const sums = () => new WebAssembly.Module(bytesOf(MOVER_WASM));
// (Made ready off to the side, where a page won't have it done while it waits.)
export const sumsSoon = (): Promise<WebAssembly.Module> =>
	WebAssembly.compile(bytesOf(MOVER_WASM));
export const readNet = (file: Uint8Array, code = sums()): Net => {
	const view = new DataView(file.buffer, file.byteOffset, file.byteLength);
	const long = view.getUint32(0, true);
	const head = JSON.parse(
		new TextDecoder().decode(file.subarray(4, 4 + long)),
	) as Head;
	const { D, N, FF, H } = head;
	// (Taught to be told what men are told now, no more and no less: read any
	// other way he would be moved all wrong, and nothing would say so.)
	const told =
		NC +
		(head.meets === true ? NC_MEETS : 0) +
		(head.arms === undefined ? 0 : NC_ARMS + (head.arms.lows ? NC_LOW : 0));
	const NIN = 2 * (NX + told);
	if (head.parts[0]![0] !== D * NIN) {
		throw new Error(`mover: told ${head.parts[0]![0] / D}, not ${NIN}`);
	}
	const e = new WebAssembly.Instance(code).exports as unknown as Sums;
	const NOUT = Math.ceil((2 * NX) / 16) * 16;
	e.size(D, H, FF, NIN, NOUT);
	// (One after another: a block's all in a row.)
	const at = head.parts.map(([n, one]) => e.room(one === 0 ? n * 4 : n));
	const into = e.room(TOKENS * NIN * 4);
	const f32 = (p: number, n: number) => new Float32Array(e.memory.buffer, p, n);
	const there = new Uint8Array(e.memory.buffer);
	let k = 4 + long;
	for (const [i, [n, one]] of head.parts.entries()) {
		const wide = one === 0 ? n * 4 : n;
		there.set(file.subarray(k, k + wide), at[i]);
		k += wide;
	}
	const arms = head.arms && readBook(head.arms, file.slice(k));
	const ones = head.parts.map(([, one]) => one);
	const wide = D / H;
	const cos = f32(e.cosAt(), TOKENS * wide);
	const sin = f32(e.sinAt(), TOKENS * wide);
	for (let t = 0; t < TOKENS; t++) {
		for (let i = 0; i < wide; i += 2) {
			const a = t * Math.exp((-i / wide) * Math.log(200));
			cos[t * wide + i] = cos[t * wide + i + 1] = Math.cos(a);
			sin[t * wide + i] = -Math.sin(a);
			sin[t * wide + i + 1] = Math.sin(a);
		}
	}
	// (W in, what the first look adds and the second, each block, the end.)
	const steps = N + 2;
	return {
		mu: Float32Array.from(head.mu),
		sd: Float32Array.from(head.sd),
		TM: head.TM,
		guards: head.guards === true,
		reaches: head.reaches === true,
		handles: head.handles === true,
		passes: head.passes === true,
		asMen: head.asMen === true,
		leaps: head.leaps === true,
		finishes: head.finishes === true,
		feet: head.feet === true,
		meets: head.meets === true,
		...(arms ? { arms } : {}),
		told,
		into: f32(into, TOKENS * NIN),
		out: f32(e.outAt(), TOKENS * NOUT),
		outWide: NOUT,
		steps,
		step: (look, s, tokens) => {
			if (s === 0) {
				e.begin(into, tokens, at[0]!, ones[0]!, at[1 + look]!);
			} else if (s <= N) {
				const p = 3 + 5 * (s - 1);
				e.block(
					at[p]!,
					look,
					tokens,
					ones[p + 1]!,
					ones[p + 2]!,
					ones[p + 3]!,
					ones[p + 4]!,
				);
			} else {
				e.end(at[3 + 5 * N]!, tokens, ones[4 + 5 * N]!);
			}
		},
		bytes: e.memory.buffer.byteLength + (arms?.is.byteLength ?? 0),
	};
};
