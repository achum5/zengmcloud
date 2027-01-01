import type { PicCanvas } from "../canvases.ts";
import { allReadBack, pen2d, workCanvas } from "../canvases.ts";
import { gl2Of } from "../glOf.ts";
import { freeCard } from "../gpu/cardFree.ts";
import { unusedFor } from "../letGo.ts";
import { logFailed } from "../runLog.ts";
import {
	BIG_BYTES,
	CALL_NAMES,
	CALLS,
	type CardHere,
	type CardSays,
	type CardTold,
	CLEARS,
	CLEARS_FROM,
	FOLLOWED,
	kindOf,
	KINDS,
	LISTS,
	LISTS_FROM,
	MAKES,
	MAKES_FROM,
	MATRICES,
	MATRICES_FROM,
	type Numbers,
	OWN,
} from "./cardWire.ts";
import { doneWith } from "./doneWith.ts";
import { isFar } from "./farOf.ts";
import { mostWords, viewsOf } from "./follow.ts";
import { followedBy } from "./quickFollow.ts";
import { attribsIn, type Block, blocksIn, wordsIn } from "./shaderWords.ts";

// THE CARD, FROM A THREAD OF THE COURT'S OWN: a canvas and its card as far as
// anything drawn on it here can tell (see gpu/scene.ts), and none of it real -
// each thing asked of it is written down, a frame's worth at a time (`take`),
// and asked of the card itself by the page when that frame is due (see
// nearCard.ts). So the frame is all worked out before its turn on the screen,
// a few of them ahead: whatever holds this thread up a moment - a cut's worth
// of men to work out, a full clear-up of its memory - is over before the
// screen gets there, and the page has only the asking to do.
//
// Nothing asked can be answered by the card in time. What it is asked is what
// the court's own drawing asks: what was told it is kept here (what is bound,
// what is on), what never changes was asked by the page before any of this
// (CardHere), what a program has in it is read off its own words, each put in
// a place of this end's choosing (see shaderWords.ts), and whether it is made
// and what was read off the card come back a few frames on (CardSays).

type Fn = (...a: any[]) => any;
class Made {
	readonly id: number;
	gone = false;
	constructor(id: number) {
		this.id = id;
	}
}
class Shader extends Made {
	words = "";
	readonly type: number;
	constructor(id: number, type: number) {
		super(id);
		this.type = type;
	}
}
class Program extends Made {
	shaders: Shader[] = [];
	// (Its inputs' places, asked for or given.)
	at = new Map<string, number>();
	linked = false;
	blocks: Block[] = [];
	has = new Set<string>();
}
class Place {
	readonly id: number;
	constructor(id: number) {
		this.id = id;
	}
}

const VERTEX_SHADER = 0x8b31;
const COMPLETION = 0x91b1;
const LINK_STATUS = 0x8b82;
const NOWHERE = 0xffffffff;
const FLIP = 0x9240;
const PREMULTIPLY = 0x9241;
const ALIGNMENT = 0x0cf5;
const upToWhole = (x: number, whole: number) => Math.ceil(x / whole) * whole;
const RGB = 0x1907;
const RGBA = 0x1908;
const UNSIGNED_BYTE = 0x1401;
const PIXEL_PACK = 0x88eb;
const SIGNALED = 0x9119;
const UNSIGNALED = 0x9118;
const WHAT_IS_BOUND: Record<number, number> = {
	0x8069: 0x0de1,
	0x8514: 0x8513,
	0x806a: 0x806f,
	0x8c1d: 0x8c1a,
};

// (How long the list a frame is written in begins, and how long it may be and
// still be written in again: numbers.)
const ROOM = 1 << 16;
const ROOM_MOST = 1 << 18;
// WHAT A FRAME'S WORDS GO OUT IN: in Safari kept, a few of them (`BOXES`), each
// so many long (`BOX`), and written over by the next frame that fits - sent as they are, for whoever
// hears them to have a copy of. New memory for each frame, 100 to 300 KB of it,
// goes into what Safari counts till it next stops this thread to clear up, handed
// over or not - and it was that had most of the long stops, through all of the
// thread's memory (tried alone in its engine on a computer: 12 of those in 1800
// frames, 2 so; 2026-12-31). Chrome counts none of it, and has a list handed over
// in less time than a copy takes: new ones there, each its hearer's own
// (`WORDS_GIVEN`).
export const WORDS_GIVEN = /Chrome\//.test(
	globalThis.navigator?.userAgent ?? "",
);
const BOX = 1 << 14;
const BOXES = 4;
// (What goes over with a frame as it is sent, not as a copy: what is long in it
// - and its words only where they are its hearer's own. Kept ones handed over
// would be gone from here, and the next frame with nothing to go out in.)
export const handedOf = (f: CardTold): ArrayBuffer[] => {
	const over = WORDS_GIVEN ? [f.words] : [];
	for (const x of f.big) {
		if (ArrayBuffer.isView(x)) {
			over.push(x.buffer as ArrayBuffer);
		}
	}
	return over;
};

export type FarCard = {
	// What was asked since the last of these.
	take: () => CardTold;
	// (Whether anything was.)
	any: () => boolean;
	hear: (m: CardSays) => void;
	// The frame being drawn timed on the card: how long it took told back.
	time: (then: (ms: number) => void) => void;
	drawIds: boolean;
};

export const makeFarCard = (
	here: CardHere,
	// (Whether there is time to see how far a list has moved on: see follow.ts.)
	follows?: () => boolean,
): { canvas: PicCanvas; card: FarCard } => {
	allReadBack();
	// ---- what is written -------------------------------------------------
	let I = new Int32Array(ROOM);
	let F = new Float32Array(I.buffer);
	let B = new Uint8Array(I.buffer);
	let W = viewsOf(I.buffer);
	const writeIn = (i: Int32Array<ArrayBuffer>) => {
		I = i;
		F = new Float32Array(I.buffer);
		B = new Uint8Array(I.buffer);
		W = viewsOf(I.buffer);
	};
	const { followed, keep, put } = followedBy(follows);
	let n = 0;
	let big: unknown[] = [];
	const room = (words: number): number => {
		if (n + words > I.length) {
			const more = new Int32Array(Math.max(I.length * 2, n + words + 1024));
			more.set(I.subarray(0, n));
			writeIn(more);
		}
		const at = n;
		n += words;
		return at;
	};
	const aside = (what: unknown): number => {
		big.push(what);
		return big.length - 1;
	};
	// Numbers: which kind, how many, and themselves (or where they are aside).
	const numbers = (v: ArrayBufferView, from = 0, count?: number) => {
		const kind = kindOf(v);
		if (kind < 0) {
			throw new Error("numbers of no kind the card is sent");
		}
		const list = v as Numbers;
		const each = list.BYTES_PER_ELEMENT;
		const k = Math.max(0, count || list.length - from);
		const bytes = k * each;
		// (One sent every frame: only as far as it has moved on - see
		// follow.ts.)
		const known = kind === 0 && from === 0 ? followed.placeOf(v, k) : undefined;
		if (known) {
			const { place, kept, begins } = known;
			const at = room(3 + (begins ? k : mostWords(k)));
			I[at] = kind;
			I[at + 1] = k;
			I[at + 2] = FOLLOWED - place * 2 - (begins ? 0 : 1);
			if (begins) {
				F.set(k === list.length ? list : list.subarray(0, k), at + 3);
				keep(kept, W, at + 3, k);
			} else {
				n = put(kept, v as Float32Array, k, W, at + 3);
			}
			return;
		}
		if (bytes > BIG_BYTES) {
			const at = room(3);
			I[at] = kind;
			I[at + 1] = k;
			I[at + 2] = aside(list.slice(from, from + k));
			return;
		}
		const words = (bytes + 3) >> 2;
		const at = room(3 + words);
		I[at] = kind;
		I[at + 1] = k;
		I[at + 2] = -1;
		if (each === 4 && kind === 0) {
			const to = at + 3;
			if (k <= 64) {
				for (let i = 0; i < k; i++) {
					F[to + i] = list[from + i]!;
				}
			} else {
				F.set(
					from === 0 && k === list.length
						? list
						: list.subarray(from, from + k),
					to,
				);
			}
		} else {
			B.set(
				new Uint8Array(list.buffer, list.byteOffset + from * each, bytes),
				(at + 3) * 4,
			);
		}
	};

	// ---- what is made -----------------------------------------------------
	let ids = 0;
	let placeIds = 0;
	const idOf = (o: unknown): number => (o as Made | null | undefined)?.id ?? 0;

	// ---- what is known ----------------------------------------------------
	let lost = false;
	let unit = 0x84c0;
	const bound = new Map<number, unknown>();
	const boundAt = (target: number) => (unit - 0x84c0) * 0x10000 + target;
	const buffers = new Map<number, unknown>();
	let drawInto: unknown = null;
	let readFrom: unknown = null;
	let program: unknown = null;
	let points: unknown = null;
	const view = new Int32Array(4);
	const mask = [true, true, true, true];
	let depthMask = true;
	const on = new Set<number>([0x0bd0]);
	const store = new Map<number, number>();
	const made = new Set<number>();
	const broken = new Set<number>();
	const waits = new Map<Made, { buf: unknown; bytes: number }[]>();
	// (What was read off the card: held only till it is taken, or as long as
	// whoever asked for it holds what it was read into.)
	const back = new WeakSet<Made>();
	const read = new WeakMap<object, Uint8Array<ArrayBuffer>>();
	let reads: { buf: unknown; bytes: number }[] = [];
	const syncs = new Map<number, Made>();
	const timing: ((ms: number) => void)[] = [];

	// (Its functions and its numbers under it, as the card's own are: what
	// is laid over them - see gpu/toldOnce.ts, gpu/glCount.ts - on itself.)
	const gl: Record<string, unknown> = { ...here.is };
	const context: object = Object.create(gl);

	// ---- the plain calls --------------------------------------------------
	for (const [op, name] of CALL_NAMES.entries()) {
		const sig: string = CALLS[name];
		const k = sig.length;
		const kinds = Uint8Array.from(sig, (c) =>
			c === "i" ? 0 : c === "f" ? 1 : 2,
		);
		/* eslint-disable prefer-rest-params */
		// (No list made of its arguments a call: hundreds of them a frame.)
		gl[name] = function () {
			const at = room(k + 1);
			I[at] = op;
			for (let j = 0; j < k; j++) {
				const kind = kinds[j];
				if (kind === 0) {
					I[at + 1 + j] = arguments[j] as number;
				} else if (kind === 1) {
					F[at + 1 + j] = arguments[j] as number;
				} else {
					I[at + 1 + j] = idOf(arguments[j]);
				}
			}
		};
		/* eslint-enable prefer-rest-params */
	}
	for (const [k, name] of LISTS.entries()) {
		gl[name] = (loc: Place, v: ArrayBufferView, from = 0, count = 0) => {
			const at = room(2);
			I[at] = LISTS_FROM + k;
			I[at + 1] = loc.id;
			numbers(listOf(v, name), from, count);
		};
	}
	for (const [k, name] of MATRICES.entries()) {
		gl[name] = (
			loc: Place,
			turned: boolean,
			v: ArrayBufferView,
			from = 0,
			count = 0,
		) => {
			const at = room(3);
			I[at] = MATRICES_FROM + k;
			I[at + 1] = loc.id;
			I[at + 2] = turned ? 1 : 0;
			numbers(listOf(v, name), from, count);
		};
	}
	for (const [k, name] of CLEARS.entries()) {
		gl[name] = (what: number, which: number, v: ArrayBufferView, from = 0) => {
			const at = room(3);
			I[at] = CLEARS_FROM + k;
			I[at + 1] = what;
			I[at + 2] = which;
			numbers(listOf(v, name), from);
		};
	}
	for (const [k, name] of MAKES.entries()) {
		gl[name] = () => {
			ids += 1;
			const at = room(2);
			I[at] = MAKES_FROM + k;
			I[at + 1] = ids;
			return name === "createProgram" ? new Program(ids) : new Made(ids);
		};
	}

	// ---- those told, and what is known by them ------------------------------
	const knowing = (name: string, know: Fn) => {
		const tell = gl[name] as Fn;
		gl[name] = (a: unknown, b: unknown, c: unknown, d: unknown, e: unknown) => {
			know(a, b, c, d);
			tell(a, b, c, d, e);
		};
	};
	knowing("activeTexture", (u: number) => {
		unit = u;
	});
	knowing("bindTexture", (target: number, t: unknown) => {
		bound.set(boundAt(target), t ?? null);
	});
	knowing("bindBuffer", (target: number, b: unknown) => {
		buffers.set(target, b ?? null);
	});
	knowing("bindFramebuffer", (target: number, f: unknown) => {
		if (target !== 0x8ca8) {
			drawInto = f ?? null;
		}
		if (target !== 0x8ca9) {
			readFrom = f ?? null;
		}
	});
	knowing("useProgram", (p: unknown) => {
		program = p ?? null;
	});
	knowing("bindVertexArray", (v: unknown) => {
		points = v ?? null;
	});
	knowing("viewport", (x: number, y: number, w: number, h: number) => {
		view[0] = x;
		view[1] = y;
		view[2] = w;
		view[3] = h;
	});
	knowing("colorMask", (r: boolean, g: boolean, b: boolean, a: boolean) => {
		mask[0] = r;
		mask[1] = g;
		mask[2] = b;
		mask[3] = a;
	});
	knowing("depthMask", (is: boolean) => {
		depthMask = is;
	});
	knowing("enable", (cap: number) => {
		on.add(cap);
	});
	knowing("disable", (cap: number) => {
		on.delete(cap);
	});
	knowing("pixelStorei", (what: number, v: number) => {
		store.set(what, Number(v));
	});
	for (const name of CALL_NAMES) {
		if (name.startsWith("delete")) {
			knowing(name, (o: Made | null) => {
				if (o) {
					o.gone = true;
				}
			});
		}
	}

	// ---- programs -----------------------------------------------------------
	gl.createShader = (type: number) => {
		ids += 1;
		const at = room(3);
		I[at] = OWN.createShader;
		I[at + 1] = type;
		I[at + 2] = ids;
		return new Shader(ids, type);
	};
	gl.shaderSource = (s: Shader, words: string) => {
		s.words = words;
		const at = room(3);
		I[at] = OWN.shaderSource;
		I[at + 1] = s.id;
		I[at + 2] = aside(words);
	};
	knowing("attachShader", (p: Program, s: Shader) => {
		p.shaders.push(s);
	});
	const place = (p: Program, k: number, name: string) => {
		p.at.set(name, k);
		const at = room(4);
		I[at] = OWN.bindAttribLocation;
		I[at + 1] = p.id;
		I[at + 2] = k;
		I[at + 3] = aside(name);
	};
	gl.bindAttribLocation = place;
	gl.linkProgram = (p: Program) => {
		// (Each of its inputs in a place told it before it is made, those not
		// asked for in one put in the first free: so where each is is known
		// here.)
		const ins = attribsIn(
			p.shaders.find((s) => s.type === VERTEX_SHADER)?.words ?? "",
		);
		const taken = new Set<number>();
		for (const { name, at, size } of ins) {
			const k = at ?? p.at.get(name);
			if (k !== undefined) {
				p.at.set(name, k);
				for (let j = 0; j < size; j++) {
					taken.add(k + j);
				}
			}
		}
		for (const { name, size } of ins) {
			if (p.at.has(name)) {
				continue;
			}
			let k = 0;
			while (
				Array.from({ length: size }, (_, j) => k + j).some((x) => taken.has(x))
			) {
				k += 1;
			}
			for (let j = 0; j < size; j++) {
				taken.add(k + j);
			}
			place(p, k, name);
		}
		const src = p.shaders.map((s) => s.words);
		p.blocks = blocksIn(src);
		p.has = new Set(src.flatMap((s) => [...wordsIn(s)]));
		p.linked = true;
		const at = room(2);
		I[at] = OWN.linkProgram;
		I[at + 1] = p.id;
	};
	gl.getShaderParameter = () => true;
	gl.getShaderInfoLog = () => "";
	gl.getProgramInfoLog = () => "";
	gl.getAttachedShaders = (p: Program) => p.shaders;
	gl.getProgramParameter = (p: Program, what: number) =>
		what === COMPLETION
			? made.has(p.id) || broken.has(p.id)
			: what === LINK_STATUS
				? !broken.has(p.id)
				: null;
	gl.getAttribLocation = (p: Program, name: string) => p.at.get(name) ?? -1;
	gl.getUniformLocation = (p: Program, name: string): Place | null => {
		// (Of a name that is nowhere in its words: nowhere.)
		if (!p.has.has(/^\w+/.exec(name)?.[0] ?? "")) {
			return null;
		}
		placeIds += 1;
		const at = room(4);
		I[at] = OWN.getUniformLocation;
		I[at + 1] = p.id;
		I[at + 2] = aside(name);
		I[at + 3] = placeIds;
		return new Place(placeIds);
	};
	gl.getUniformBlockIndex = (p: Program, name: string) => {
		const k = p.blocks.findIndex((b) => b.name === name);
		return k < 0 ? NOWHERE : k;
	};
	gl.uniformBlockBinding = (p: Program, k: number, to: number) => {
		const b = p.blocks[k];
		if (b) {
			const at = room(4);
			I[at] = OWN.uniformBlockBinding;
			I[at + 1] = p.id;
			I[at + 2] = aside(b.name);
			I[at + 3] = to;
		}
	};
	gl.getActiveUniformBlockParameter = (p: Program, k: number, what: number) =>
		what === 0x8a40 ? (p.blocks[k]?.size ?? 0) : null;
	const inBlocks = (p: Program) => p.blocks.flatMap((b) => b.has);
	gl.getUniformIndices = (p: Program, names: string[]) => {
		const all = inBlocks(p);
		return names.map((name) => {
			const k = all.findIndex((x) => x.name === name.replace(/\[0]$/, ""));
			return k < 0 ? NOWHERE : k;
		});
	};
	gl.getActiveUniforms = (p: Program, list: number[], what: number) => {
		const all = inBlocks(p);
		return list.map((k) => {
			const x = all[k]!;
			switch (what) {
				case 0x8a37:
					return x.type;
				case 0x8a38:
					return x.n;
				case 0x8a3b:
					return x.at;
				case 0x8a3c:
					return x.step;
				case 0x8a3d:
					return x.column;
				default:
					return 0;
			}
		});
	};

	// ---- lists of points ------------------------------------------------------
	gl.bufferData = (
		target: number,
		what: number | ArrayBufferView | ArrayBuffer | null,
		use: number,
		from = 0,
		count = 0,
	) => {
		if (what === null || typeof what === "number") {
			const at = room(4);
			I[at] = OWN.bufferSize;
			I[at + 1] = target;
			I[at + 2] = what ?? 0;
			I[at + 3] = use;
			return;
		}
		const at = room(3);
		I[at] = OWN.bufferData;
		I[at + 1] = target;
		I[at + 2] = use;
		numbers(
			ArrayBuffer.isView(what) ? what : new Uint8Array(what),
			from,
			count,
		);
	};
	gl.bufferSubData = (
		target: number,
		to: number,
		what: ArrayBufferView | ArrayBuffer,
		from = 0,
		count = 0,
	) => {
		const at = room(3);
		I[at] = OWN.bufferSubData;
		I[at + 1] = target;
		I[at + 2] = to;
		numbers(
			ArrayBuffer.isView(what) ? what : new Uint8Array(what),
			from,
			count,
		);
	};

	// ---- pictures ---------------------------------------------------------------
	// (Its pixels as the card is to have them, their rows turned over and
	// their colors by how solid they are done here, not on the page: a big
	// one is a few ms of its thread.)
	const pixelsOf = (src: object): ImageData => {
		if ("data" in src) {
			return src as ImageData;
		}
		if ("getContext" in src) {
			const c = src as PicCanvas;
			return pen2d(c)!.getImageData(0, 0, c.width, c.height);
		}
		const { width: w, height: h } = src as ImageBitmap;
		const c = workCanvas(w, h);
		const pen = pen2d(c)!;
		pen.drawImage(src as ImageBitmap, 0, 0);
		const got = pen.getImageData(0, 0, w, h);
		c.width = 1;
		c.height = 1;
		// (Its colors kept whatever its fourth number - numbers of their own, on
		// some: a canvas has them only as far as they show.)
		return !store.get(PREMULTIPLY) && !solid(got.data)
			? (exactly(src as ImageBitmap) ?? got)
			: got;
	};
	// A picture sent: its pixels as numbers, w x h - of the kind asked for, as
	// what the card keeps them in was made to take no other.
	const picture = (
		src: object,
		fmt: number,
		type: number,
		to: (w: number, h: number) => void,
	) => {
		if (type !== UNSIGNED_BYTE || (fmt !== RGBA && fmt !== RGB)) {
			logFailed("a picture sent the card", `of a kind not known: ${fmt}`);
			return;
		}
		const { data: px, width: w, height: h } = pixelsOf(src);
		const flip = !!store.get(FLIP);
		if (fmt === RGB) {
			// (Three of each, a row as long as the card is told to take them:
			// whole fours, unless told otherwise.)
			const row = upToWhole(w * 3, store.get(ALIGNMENT) ?? 4);
			const out = new Uint8Array(row * h);
			for (let y = 0; y < h; y++) {
				let from = (flip ? h - 1 - y : y) * w * 4;
				let at = y * row;
				for (let x = 0; x < w; x++) {
					out[at] = px[from]!;
					out[at + 1] = px[from + 1]!;
					out[at + 2] = px[from + 2]!;
					from += 4;
					at += 3;
				}
			}
			to(w, h);
			numbers(out);
			return;
		}
		const out = new Uint8Array(w * h * 4);
		const by = !!store.get(PREMULTIPLY) && !solid(px);
		for (let y = 0; y < h; y++) {
			const from = (flip ? h - 1 - y : y) * w * 4;
			const at = y * w * 4;
			if (by) {
				for (let i = 0; i < w * 4; i += 4) {
					const a = px[from + i + 3]!;
					out[at + i + 3] = a;
					if (a === 255) {
						out[at + i] = px[from + i]!;
						out[at + i + 1] = px[from + i + 1]!;
						out[at + i + 2] = px[from + i + 2]!;
					} else if (a > 0) {
						out[at + i] = (px[from + i]! * a + 127) / 255;
						out[at + i + 1] = (px[from + i + 1]! * a + 127) / 255;
						out[at + i + 2] = (px[from + i + 2]! * a + 127) / 255;
					}
				}
			} else {
				out.set(px.subarray(from, from + w * 4), at);
			}
		}
		to(w, h);
		numbers(out);
	};
	// (Told with it: 1, its numbers as they are - nothing done to them as they
	// are sent; 0, as the card was last told to take them.)
	const texel = (op: number, a: readonly number[], asIs: boolean) => {
		const at = room(a.length + 4);
		I[at] = op;
		I[at + 1] = asIs ? 1 : 0;
		I[at + 2] = store.get(FLIP) ?? 0;
		I[at + 3] = store.get(PREMULTIPLY) ?? 0;
		for (const [j, v] of a.entries()) {
			I[at + 4 + j] = v;
		}
	};
	const NONE = [0, 0, -2] as const;
	const none = () => {
		const at = room(3);
		I[at] = NONE[0];
		I[at + 1] = NONE[1];
		I[at + 2] = NONE[2];
	};
	// (Only as many of them as the picture takes: a list as long as the most
	// there can be, a few rows of it used, is sent every frame.)
	const FOURS = new Set([RGBA, 0x8d99]);
	const PACKED = new Set([0x8033, 0x8034, 0x8368, 0x8c3b, 0x8c3e]);
	const texels = (
		list: ArrayBufferView,
		from: number,
		many: number,
		fmt: number,
		type: number,
	) => {
		const need = many * 4;
		numbers(
			list,
			from,
			FOURS.has(fmt) &&
				!PACKED.has(type) &&
				need <= (list as Numbers).length - from
				? need
				: undefined,
		);
	};
	const isView = (x: unknown): x is ArrayBufferView | null =>
		x === null || x === undefined || ArrayBuffer.isView(x);
	gl.texImage2D = (...a: any[]) => {
		if (a.length < 9) {
			const [target, level, inside, fmt, type, src] = a as [
				number,
				number,
				number,
				number,
				number,
				object,
			];
			picture(src, fmt, type, (w, h) => {
				texel(
					OWN.texImage2D,
					[target, level, inside, w, h, 0, fmt, type],
					true,
				);
			});
			return;
		}
		const src = a[8] as unknown;
		if (isView(src)) {
			texel(OWN.texImage2D, a.slice(0, 8) as number[], false);
			if (src) {
				texels(src, a[9] ?? 0, a[3] * a[4], a[6], a[7]);
			} else {
				none();
			}
			return;
		}
		const [target, level, inside, , , border, fmt, type] = a as number[];
		picture(src as object, fmt!, type!, (w, h) => {
			texel(
				OWN.texImage2D,
				[target!, level!, inside!, w, h, border!, fmt!, type!],
				true,
			);
		});
	};
	gl.texSubImage2D = (...a: any[]) => {
		const short = a.length < 9;
		const src = (short ? a[6] : a[8]) as unknown;
		if (!short && isView(src)) {
			texel(OWN.texSubImage2D, a.slice(0, 8) as number[], false);
			if (src) {
				texels(src, a[9] ?? 0, a[4] * a[5], a[6], a[7]);
			} else {
				none();
			}
			return;
		}
		const [target, level, x, y] = a as number[];
		const fmt = a[short ? 4 : 6] as number;
		const type = a[short ? 5 : 7] as number;
		picture(src as object, fmt, type, (w, h) => {
			texel(
				OWN.texSubImage2D,
				[target!, level!, x!, y!, w, h, fmt, type],
				true,
			);
		});
	};
	gl.texImage3D = (...a: any[]) => {
		texel(OWN.texImage3D, a.slice(0, 9) as number[], false);
		if (a[9]) {
			texels(a[9], a[10] ?? 0, a[3] * a[4] * a[5], a[7], a[8]);
		} else {
			none();
		}
	};
	gl.texSubImage3D = (...a: any[]) => {
		const src = a[10] as unknown;
		if (isView(src)) {
			texel(OWN.texSubImage3D, a.slice(0, 10) as number[], false);
			if (src) {
				texels(src, a[11] ?? 0, a[5] * a[6] * a[7], a[8], a[9]);
			} else {
				none();
			}
			return;
		}
		const flat = a as number[];
		picture(src as object, flat[8]!, flat[9]!, (w, h) => {
			texel(
				OWN.texSubImage3D,
				[
					flat[0]!,
					flat[1]!,
					flat[2]!,
					flat[3]!,
					flat[4]!,
					w,
					h,
					1,
					flat[8]!,
					flat[9]!,
				],
				true,
			);
		});
	};

	// ---- drawn, read ----------------------------------------------------------
	const several = (
		op: number,
		what: number | undefined,
		list: readonly number[],
	) => {
		const at = room(3 + list.length);
		I[at] = op;
		I[at + 1] = what ?? 0;
		I[at + 2] = list.length;
		for (const [j, v] of list.entries()) {
			I[at + 3 + j] = v;
		}
	};
	gl.drawBuffers = (list: number[]) => {
		several(OWN.drawBuffers, undefined, list);
	};
	gl.invalidateFramebuffer = (target: number, list: number[]) => {
		several(OWN.invalidateFramebuffer, target, list);
	};
	const multi = {
		multiDrawElementsInstancedWEBGL: (
			mode: number,
			counts: Int32Array,
			countsAt: number,
			type: number,
			offsets: Int32Array,
			offsetsAt: number,
			many: Int32Array,
			manyAt: number,
			draws: number,
		) => {
			const at = room(4 + draws * 3);
			I[at] = OWN.multiDraw;
			I[at + 1] = mode;
			I[at + 2] = type;
			I[at + 3] = draws;
			for (let j = 0; j < draws; j++) {
				I[at + 4 + j] = counts[countsAt + j]!;
				I[at + 4 + draws + j] = offsets[offsetsAt + j]!;
				I[at + 4 + draws * 2 + j] = many[manyAt + j]!;
			}
		},
	};
	// What is read off it: into a list of the card's own - asked for by the
	// sync after it, here a few frames on.
	gl.readPixels = (
		x: number,
		y: number,
		w: number,
		h: number,
		fmt: number,
		type: number,
		to: unknown,
	) => {
		if (typeof to !== "number") {
			logFailed("the card read from its court's thread", `${w} x ${h}`);
			return;
		}
		const at = room(8);
		I[at] = OWN.readBack;
		I[at + 1] = 0;
		for (const [j, v] of [x, y, w, h, fmt, type].entries()) {
			I[at + 2 + j] = v;
		}
		reads.push({ buf: buffers.get(PIXEL_PACK), bytes: w * h * 4 });
	};
	gl.fenceSync = () => {
		ids += 1;
		const s = new Made(ids);
		const [r] = reads.slice(-1);
		reads = [];
		syncs.set(ids, s);
		if (r) {
			waits.set(s, [r]);
		}
		const at = room(8);
		I[at] = OWN.readBack;
		I[at + 1] = 1;
		I[at + 2] = ids;
		I[at + 3] = idOf(r?.buf);
		I[at + 4] = r?.bytes ?? 0;
		I[at + 5] = 0;
		I[at + 6] = 0;
		I[at + 7] = 0;
		return s;
	};
	gl.getSyncParameter = (s: Made) => (back.has(s) ? SIGNALED : UNSIGNALED);
	gl.getBufferSubData = (target: number, from: number, to: Uint8Array) => {
		const buf = buffers.get(target) as object | undefined;
		const data = buf && read.get(buf);
		if (data) {
			to.set(data.subarray(from, from + to.length));
			read.delete(buf);
		}
	};

	// ---- asked ------------------------------------------------------------------
	gl.getParameter = (what: number): unknown => {
		switch (what) {
			case 0x84e0:
				return unit;
			case 0x8ca6:
				return drawInto;
			case 0x8caa:
				return readFrom;
			case 0x0ba2:
				return view.slice();
			case 0x8b8d:
				return program;
			case 0x85b5:
				return points;
			case 0x0c23:
				return [...mask];
			case 0x0b72:
				return depthMask;
			case FLIP:
			case PREMULTIPLY:
				return !!store.get(what);
		}
		const target = WHAT_IS_BOUND[what];
		if (target !== undefined) {
			return bound.get(boundAt(target)) ?? null;
		}
		const is = here.knows[what];
		if (is === undefined) {
			logFailed("asked of the card off its thread", `0x${what.toString(16)}`);
		}
		return is ?? null;
	};
	gl.isEnabled = (cap: number) => on.has(cap);
	gl.isTexture = (o: Made | null) => !!o && !o.gone;
	gl.isBuffer = (o: Made | null) => !!o && !o.gone;
	gl.isContextLost = () => lost;
	gl.getError = () => 0;
	gl.checkFramebufferStatus = () => 0x8cd5;
	gl.getContextAttributes = () => ({ antialias: true, stencil: true });
	gl.getSupportedExtensions = () => here.can;
	const extras: Record<string, object> = {
		WEBGL_multi_draw: multi,
		KHR_parallel_shader_compile: { COMPLETION_STATUS_KHR: COMPLETION },
		EXT_texture_filter_anisotropic: {
			TEXTURE_MAX_ANISOTROPY_EXT: 0x84fe,
			MAX_TEXTURE_MAX_ANISOTROPY_EXT: 0x84ff,
		},
		EXT_color_buffer_float: {},
		EXT_color_buffer_half_float: {},
		OES_texture_float_linear: {},
	};
	gl.getExtension = (name: string) =>
		here.can.includes(name) ? (extras[name] ?? null) : null;

	// ---- the canvas -------------------------------------------------------------
	const listeners = new Map<string, Set<Fn>>();
	let width = 300;
	let height = 150;
	const sized = () => {
		const at = room(3);
		I[at] = OWN.size;
		I[at + 1] = width;
		I[at + 2] = height;
	};
	const canvas = {
		get width() {
			return width;
		},
		set width(w: number) {
			width = w;
			sized();
		},
		get height() {
			return height;
		},
		set height(h: number) {
			height = h;
			sized();
		},
		getContext: (kind: string) => (kind === "webgl2" ? context : null),
		addEventListener: (kind: string, f: Fn) => {
			let of = listeners.get(kind);
			if (!of) {
				of = new Set();
				listeners.set(kind, of);
			}
			of.add(f);
		},
		removeEventListener: (kind: string, f: Fn) => {
			listeners.get(kind)?.delete(f);
		},
	} as unknown as PicCanvas;
	gl.canvas = canvas;
	Object.defineProperty(gl, "drawingBufferWidth", { get: () => width });
	Object.defineProperty(gl, "drawingBufferHeight", { get: () => height });

	// (The ones kept, the last used at the end: no more than `BOXES` of them, the
	// one longest without a frame let go of. One for every length there had been
	// was 9 MB of them a couple of minutes into a game, the most of it lengths no
	// frame had been for a minute: 2027-01-01.)
	const boxes: Int32Array<ArrayBuffer>[] = [];
	const boxed = (): ArrayBuffer => {
		const size = Math.ceil(n / BOX) * BOX;
		// (The shortest it goes in, if not by much more than it needs: all of it
		// is copied, whatever is in it.)
		let at = -1;
		for (const [i, { length }] of boxes.entries()) {
			if (
				length >= size &&
				length <= size + BOX &&
				(at < 0 || length < boxes[at]!.length)
			) {
				at = i;
			}
		}
		const box = boxes[at] ?? new Int32Array(size);
		if (at >= 0) {
			boxes.splice(at, 1);
		}
		if (box.length <= ROOM_MOST) {
			boxes.push(box);
			if (boxes.length > BOXES) {
				doneWith(boxes.shift());
			}
		}
		box.set(I.subarray(0, n));
		return box.buffer;
	};

	const card: FarCard = {
		drawIds: here.drawIds,
		any: () => n > 0,
		take: () => {
			const frame: CardTold = {
				words: WORDS_GIVEN
					? (I.buffer.slice(0, n * 4) as ArrayBuffer)
					: boxed(),
				n,
				big,
			};
			n = 0;
			big = [];
			// (One frame's pictures, a game's start: no list that long kept for
			// it after.)
			if (I.length > ROOM_MOST) {
				writeIn(new Int32Array(ROOM));
			}
			return frame;
		},
		time: (then) => {
			timing.push(then);
			const at = room(1);
			I[at] = OWN.timed;
		},
		hear: (m) => {
			for (const id of m.made ?? []) {
				made.add(id);
			}
			if (m.failed) {
				broken.add(m.failed.id);
				logFailed("a program made on the card", m.failed.why);
			}
			if (m.read) {
				const s = syncs.get(m.read.id);
				syncs.delete(m.read.id);
				if (s && !s.gone) {
					back.add(s);
					const w = waits.get(s)?.[0];
					if (w?.buf) {
						read.set(w.buf, m.read.data);
					}
					waits.delete(s);
				}
			}
			if (m.timed !== undefined) {
				timing.shift()?.(m.timed);
			}
			if (m.lost) {
				lost = true;
				for (const f of listeners.get("webglcontextlost") ?? []) {
					f({ preventDefault: () => {} });
				}
			}
		},
	};
	isFar(context, card);
	return { canvas, card };
};

// Whether nothing of a picture is see-through.
const solid = (px: Uint8ClampedArray): boolean => {
	for (let i = 3; i < px.length; i += 4) {
		if (px[i] !== 255) {
			return false;
		}
	}
	return true;
};
// A bitmap's own numbers, all four of each pixel as they are: read off a card
// of this thread's own (none, if there is none to be had here).
//
// ONE CARD FOR ALL OF THEM, AND NOTHING LEFT ON IT. Each was read off one of
// its own, lost right after - which frees nothing by itself (see
// gpu/cardFree.ts): an arena comes with twenty such pictures. So one is kept
// while they come in, each picture off it again as soon as it is read, and that
// one let go of after.
const READER_MS = 5000;
let reader: { gl: WebGL2RenderingContext; into: WebGLFramebuffer } | undefined;
const readerUsed = unusedFor(READER_MS, () => {
	if (reader) {
		reader.gl.deleteFramebuffer(reader.into);
		freeCard(reader.gl);
		reader = undefined;
	}
});
const readerNow = () => {
	if (!reader || reader.gl.isContextLost()) {
		const gl = gl2Of(workCanvas(1, 1), { antialias: false, depth: false });
		if (!gl) {
			return undefined;
		}
		gl.pixelStorei(gl.UNPACK_COLORSPACE_CONVERSION_WEBGL, gl.NONE);
		const into = gl.createFramebuffer();
		gl.bindFramebuffer(gl.FRAMEBUFFER, into);
		reader = { gl, into };
	}
	readerUsed();
	return reader.gl;
};
const exactly = (b: ImageBitmap): ImageData | undefined => {
	const { width: w, height: h } = b;
	const gl = readerNow();
	if (!gl) {
		return undefined;
	}
	const tex = gl.createTexture();
	gl.bindTexture(gl.TEXTURE_2D, tex);
	gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGBA8, gl.RGBA, gl.UNSIGNED_BYTE, b);
	gl.framebufferTexture2D(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.TEXTURE_2D,
		tex,
		0,
	);
	const got = new ImageData(w, h);
	gl.readPixels(
		0,
		0,
		w,
		h,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		new Uint8Array(got.data.buffer),
	);
	gl.deleteTexture(tex);
	return got;
};

// (A list said as plain numbers: of the kind the call takes.)
const listOf = (
	v: ArrayBufferView | readonly number[],
	name: string,
): ArrayBufferView =>
	ArrayBuffer.isView(v)
		? v
		: name.endsWith("uiv")
			? new Uint32Array(v)
			: name.endsWith("iv")
				? new Int32Array(v)
				: new Float32Array(v);

export { KINDS };
