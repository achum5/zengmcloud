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
export const NC = 95;
const TOKENS = FRAMES / 2;
const NIN = 2 * (NX + NC);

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
	// How many numbers each part of it is, and what one of each is.
	parts: [n: number, one: number][];
};
type Sums = {
	memory: WebAssembly.Memory;
	room: (bytes: number) => number;
	size: (d: number, h: number, ff: number, nin: number, nout: number) => void;
	cosAt: () => number;
	sinAt: () => number;
	outAt: () => number;
	begin: (at: number, tokens: number, w: number, b: number) => void;
	block: (p: number, look: number, tokens: number) => void;
	end: (p: number, tokens: number) => void;
};
export type Net = {
	mu: Float32Array;
	sd: Float32Array;
	TM: number;
	// What goes in (tokens of NIN), what comes out (tokens of NOUT).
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
	const e = new WebAssembly.Instance(code).exports as unknown as Sums;
	const NOUT = Math.ceil((2 * NX) / 16) * 16;
	e.size(D, H, FF, NIN, NOUT);
	// (One after another: a block's all in a row.)
	const at: number[] = head.parts.map(([n]) => e.room(n * 4));
	const into = e.room(TOKENS * NIN * 4);
	const f32 = (p: number, n: number) => new Float32Array(e.memory.buffer, p, n);
	const small = new Int8Array(file.buffer, file.byteOffset + 4 + long);
	let k = 0;
	for (const [i, [n, one]] of head.parts.entries()) {
		const to = f32(at[i]!, n);
		if (one === 0) {
			// (Few of them: as they are.)
			const raw = new DataView(small.buffer, small.byteOffset + k, n * 4);
			for (let q = 0; q < n; q++) {
				to[q] = raw.getFloat32(q * 4, true);
			}
			k += n * 4;
		} else {
			for (let q = 0; q < n; q++) {
				to[q] = small[k + q]! * one;
			}
			k += n;
		}
	}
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
		into: f32(into, TOKENS * NIN),
		out: f32(e.outAt(), TOKENS * NOUT),
		outWide: NOUT,
		steps,
		step: (look, s, tokens) => {
			if (s === 0) {
				e.begin(into, tokens, at[0]!, at[1 + look]!);
			} else if (s <= N) {
				e.block(at[3 + 5 * (s - 1)]!, look, tokens);
			} else {
				e.end(at[3 + 5 * N]!, tokens);
			}
		},
		bytes: e.memory.buffer.byteLength,
	};
};
