import { gl2Of } from "../canvases.ts";
import { drawIds } from "../gpu/manyDraws.ts";
import { keepTrackOf, freeCard } from "../gpu/cardFree.ts";
import {
	CALL_NAMES,
	CALLS,
	type CardHere,
	cardHow,
	type CardSays,
	type CardTold,
	CLEARS,
	CLEARS_FROM,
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

// THE CARD ITSELF, on the page, told what the court wrote down for it on a
// thread of its own (see farCard.ts): a frame's worth when that frame is due,
// one call after another, nothing worked out and nothing made for the
// browser to clear up after.

type Fn = (...a: any[]) => any;

// What the court asks once and never changes (WebGL's numbers for them:
// MAX_TEXTURE_SIZE, UNIFORM_BUFFER_OFFSET_ALIGNMENT, SAMPLES, MAX_SAMPLES,
// MAX_TEXTURE_IMAGE_UNITS, MAX_VERTEX_ATTRIBS, MAX_RENDERBUFFER_SIZE,
// MAX_UNIFORM_BLOCK_SIZE, MAX_ARRAY_TEXTURE_LAYERS, MAX_DRAW_BUFFERS).
const KNOWS = [
	0x0d33, 0x8a34, 0x80a9, 0x8d57, 0x8872, 0x8869, 0x84e8, 0x8a30, 0x88ff,
	0x8824,
];
const MOST_SLANT = 0x84ff;

export const cardHere = (gl: WebGL2RenderingContext): CardHere => {
	const is: Record<string, number> = {};
	for (const k in gl) {
		if (/^[\dA-Z_]+$/.test(k)) {
			const v = (gl as unknown as Record<string, unknown>)[k];
			if (typeof v === "number") {
				is[k] = v;
			}
		}
	}
	const can = gl.getSupportedExtensions() ?? [];
	// (Each turned on here, where it is to be used.)
	for (const name of can) {
		if (
			/^(EXT_color|EXT_texture_filter|OES_texture_float|KHR_par)/.test(name)
		) {
			gl.getExtension(name);
		}
	}
	const knows: Record<number, number> = {};
	for (const k of KNOWS) {
		knows[k] = Number(gl.getParameter(k));
	}
	if (can.includes("EXT_texture_filter_anisotropic")) {
		knows[MOST_SLANT] = Number(gl.getParameter(MOST_SLANT));
	}
	return { is, can, knows, drawIds: drawIds(gl) };
};

// A FRAME'S NUMBERS, kept on the page till it is due: in a list of its own
// used over and over (see onScreen.ts) - read as each kind of them there is.
export type Words = {
	i: Int32Array<ArrayBuffer>;
	f: Float32Array<ArrayBuffer>;
	kinds: (Numbers | undefined)[];
};
export const wordsOn = (buffer: ArrayBuffer): Words => {
	const i = new Int32Array(buffer);
	const f = new Float32Array(buffer);
	return { i, f, kinds: [f, i] };
};
export type Told = Omit<CardTold, "words"> & { words: Words };

export type NearCard = {
	here: CardHere;
	// A frame's worth told it. (`unseen`: a frame whose turn has gone by, the
	// next told right after it - what it was sent and what it drew to keep,
	// but nothing drawn on the canvas.)
	tell: (frame: Told, unseen: boolean) => void;
	// What it has to say back since (see CardSays) - asked after each frame.
	ask: () => void;
	drop: () => void;
};

const COMPLETION = 0x91b1;
const FLIP = 0x9240;
const PREMULTIPLY = 0x9241;
const READ_FRAMEBUFFER = 0x8ca8;
const PIXEL_PACK = 0x88eb;

export const makeNearCard = (
	canvas: HTMLCanvasElement,
	forced: boolean,
	says: (m: CardSays) => void,
): NearCard | undefined => {
	const gl = gl2Of(canvas, cardHow(forced));
	if (!gl) {
		return undefined;
	}
	keepTrackOf(gl);
	const here = cardHere(gl);
	const own = gl as unknown as Record<string, Fn>;
	const multi = gl.getExtension("WEBGL_multi_draw") as Record<
		string,
		Fn
	> | null;
	const parallel = !!gl.getExtension("KHR_parallel_shader_compile");
	// What is made on it, and the places in its programs, by the court's
	// numbers for them.
	const things: any[] = [null];
	const places: (WebGLUniformLocation | null)[] = [null];
	const making = new Set<number>();
	const reads: { id: number; sync: WebGLSync; buf: any; bytes: number }[] = [];
	let intoCanvas = true;
	let timed = false;

	const onLost = () => {
		says({ lost: true });
	};
	canvas.addEventListener("webglcontextlost", onLost);

	// (Each plain call: how many it takes, each one's kind, and a list for them
	// used over and over.)
	const plain = CALL_NAMES.map((name) => {
		const sig: string = CALLS[name];
		return {
			f: own[name]!,
			k: sig.length,
			kinds: Uint8Array.from(sig, (c) =>
				c === "i" ? 0 : c === "f" ? 1 : c === "o" ? 2 : 3,
			),
			a: Array.from({ length: sig.length }, () => 0) as any[],
			draws: /^(draw|clear)/.test(name),
			into: name === "bindFramebuffer",
			blit: name === "blitFramebuffer",
			gone: name.startsWith("delete"),
		};
	});
	const lists = LISTS.map((name) => own[name]!);
	const matrices = MATRICES.map((name) => own[name]!);
	const clears = CLEARS.map((name) => own[name]!);
	const makes = MAKES.map((name) => own[name]!);

	// ---- the numbers of a frame, as each kind of them -----------------------
	let I = new Int32Array(0);
	let F = new Float32Array(0);
	let kinds: Words["kinds"] = [];
	let big: unknown[] = [];
	// A list of them read at `i`: itself, where it starts, how many, and
	// where the next thing is.
	let list: any = null;
	let first = 0;
	let many = 0;
	const numbers = (i: number): number => {
		const kind = I[i]!;
		many = I[i + 1]!;
		const at = I[i + 2]!;
		if (at === -2) {
			list = null;
			first = 0;
			return i + 3;
		}
		if (at >= 0) {
			list = big[at];
			first = 0;
			return i + 3;
		}
		const each = KINDS[kind]!.BYTES_PER_ELEMENT;
		list = kinds[kind] ??= new KINDS[kind]!(I.buffer);
		first = ((i + 3) * 4) / each;
		return i + 3 + ((many * each + 3) >> 2);
	};

	// (A picture whose pixels are to go as they are: not turned over, nor its
	// colors touched, as they are sent.)
	const asIs = (i: number, on: boolean) => {
		if (I[i + 1] === 1) {
			if (I[i + 2]) {
				gl.pixelStorei(FLIP, on ? 0 : 1);
			}
			if (I[i + 3]) {
				gl.pixelStorei(PREMULTIPLY, on ? 0 : 1);
			}
		}
	};

	const tell = (frame: Told, unseen: boolean) => {
		if (gl.isContextLost()) {
			return;
		}
		({ i: I, f: F, kinds } = frame.words);
		({ big } = frame);
		const { n } = frame;
		let i = 0;
		while (i < n) {
			const op = I[i]!;
			if (op < LISTS_FROM) {
				const c = plain[op]!;
				const { k, kinds: of, a } = c;
				for (let j = 0; j < k; j++) {
					const kind = of[j];
					const at = i + 1 + j;
					a[j] =
						kind === 0
							? I[at]!
							: kind === 1
								? F[at]!
								: kind === 2
									? (things[I[at]!] ?? null)
									: places[I[at]!];
				}
				i += k + 1;
				if (c.into && a[0] !== READ_FRAMEBUFFER) {
					intoCanvas = a[1] === null;
				}
				if (unseen && intoCanvas && (c.draws || c.blit)) {
					continue;
				}
				c.f.apply(gl, a);
				if (c.gone) {
					things[I[i - k]!] = undefined;
				}
				continue;
			}
			if (op < MATRICES_FROM) {
				const loc = places[I[i + 1]!];
				i = numbers(i + 2);
				if (loc) {
					lists[op - LISTS_FROM]!.call(gl, loc, list, first, many);
				}
				continue;
			}
			if (op < CLEARS_FROM) {
				const loc = places[I[i + 1]!];
				const turned = I[i + 2] === 1;
				i = numbers(i + 3);
				if (loc) {
					matrices[op - MATRICES_FROM]!.call(
						gl,
						loc,
						turned,
						list,
						first,
						many,
					);
				}
				continue;
			}
			if (op < MAKES_FROM) {
				const what = I[i + 1]!;
				const which = I[i + 2]!;
				i = numbers(i + 3);
				if (!(unseen && intoCanvas)) {
					clears[op - CLEARS_FROM]!.call(gl, what, which, list, first);
				}
				continue;
			}
			if (op < OWN.createShader) {
				things[I[i + 1]!] = makes[op - MAKES_FROM]!.call(gl);
				i += 2;
				continue;
			}
			i = ownCall(op, i, unseen);
		}
		big = [];
		list = null;
		if (timed) {
			timed = false;
			const from = performance.now();
			gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, ONE);
			says({ timed: performance.now() - from });
		}
	};

	// The rest, each with arguments of its own (see farCard.ts): where the next
	// thing is.
	const ownCall = (op: number, i: number, unseen: boolean): number => {
		const a = (k: number): any => I[i + k]!;
		switch (op) {
			case OWN.createShader:
				things[a(2)] = gl.createShader(a(1));
				return i + 3;
			case OWN.shaderSource:
				gl.shaderSource(things[a(1)], big[a(2)] as string);
				return i + 3;
			case OWN.bindAttribLocation:
				gl.bindAttribLocation(things[a(1)], a(2), big[a(3)] as string);
				return i + 4;
			case OWN.linkProgram:
				gl.linkProgram(things[a(1)]);
				making.add(a(1));
				return i + 2;
			case OWN.getUniformLocation:
				places[a(3)] = gl.getUniformLocation(things[a(1)], big[a(2)] as string);
				return i + 4;
			case OWN.uniformBlockBinding: {
				const p = things[a(1)] as WebGLProgram;
				const k = gl.getUniformBlockIndex(p, big[a(2)] as string);
				if (k !== gl.INVALID_INDEX) {
					gl.uniformBlockBinding(p, k, a(3));
				}
				return i + 4;
			}
			case OWN.bufferSize:
				gl.bufferData(a(1), a(2), a(3));
				return i + 4;
			case OWN.bufferData: {
				const next = numbers(i + 3);
				gl.bufferData(a(1), list, a(2), first, many);
				return next;
			}
			case OWN.bufferSubData: {
				const next = numbers(i + 3);
				if (many > 0) {
					gl.bufferSubData(a(1), a(2), list, first, many);
				}
				return next;
			}
			case OWN.texImage2D: {
				const next = numbers(i + 12);
				asIs(i, true);
				if (list) {
					gl.texImage2D(
						a(4),
						a(5),
						a(6),
						a(7),
						a(8),
						a(9),
						a(10),
						a(11),
						list,
						first,
					);
				} else {
					gl.texImage2D(a(4), a(5), a(6), a(7), a(8), a(9), a(10), a(11), null);
				}
				asIs(i, false);
				return next;
			}
			case OWN.texSubImage2D: {
				const next = numbers(i + 12);
				asIs(i, true);
				gl.texSubImage2D(
					a(4),
					a(5),
					a(6),
					a(7),
					a(8),
					a(9),
					a(10),
					a(11),
					list,
					first,
				);
				asIs(i, false);
				return next;
			}
			case OWN.texImage3D: {
				const next = numbers(i + 13);
				if (list) {
					gl.texImage3D(
						a(4),
						a(5),
						a(6),
						a(7),
						a(8),
						a(9),
						a(10),
						a(11),
						a(12),
						list,
						first,
					);
				} else {
					gl.texImage3D(
						a(4),
						a(5),
						a(6),
						a(7),
						a(8),
						a(9),
						a(10),
						a(11),
						a(12),
						null,
					);
				}
				return next;
			}
			case OWN.texSubImage3D: {
				const next = numbers(i + 14);
				asIs(i, true);
				gl.texSubImage3D(
					a(4),
					a(5),
					a(6),
					a(7),
					a(8),
					a(9),
					a(10),
					a(11),
					a(12),
					a(13),
					list,
					first,
				);
				asIs(i, false);
				return next;
			}
			case OWN.drawBuffers:
			case OWN.invalidateFramebuffer: {
				const k = a(2) as number;
				const those = Array.from(I.subarray(i + 3, i + 3 + k), (x) => x >>> 0);
				if (op === OWN.drawBuffers) {
					gl.drawBuffers(those);
				} else {
					gl.invalidateFramebuffer(a(1), those);
				}
				return i + 3 + k;
			}
			case OWN.multiDraw: {
				const k = a(3) as number;
				if (!(unseen && intoCanvas)) {
					multi!.multiDrawElementsInstancedWEBGL!(
						a(1),
						I,
						i + 4,
						a(2),
						I,
						i + 4 + k,
						I,
						i + 4 + k * 2,
						k,
					);
				}
				return i + 4 + k * 3;
			}
			case OWN.readBack: {
				if (a(1) === 0) {
					gl.readPixels(a(2), a(3), a(4), a(5), a(6), a(7), 0);
				} else {
					const sync = gl.fenceSync(gl.SYNC_GPU_COMMANDS_COMPLETE, 0);
					if (sync) {
						reads.push({ id: a(2), sync, buf: things[a(3)], bytes: a(4) });
					}
				}
				return i + 8;
			}
			case OWN.size:
				canvas.width = a(1);
				canvas.height = a(2);
				return i + 3;
			case OWN.timed:
				timed = true;
				return i + 1;
			default:
				throw new Error(`the card told what it doesn't know: ${op}`);
		}
	};

	const ask = () => {
		if (making.size > 0) {
			const made: number[] = [];
			for (const id of making) {
				const p = things[id] as WebGLProgram | undefined;
				if (p && parallel && !gl.getProgramParameter(p, COMPLETION)) {
					continue;
				}
				making.delete(id);
				if (p && !gl.getProgramParameter(p, gl.LINK_STATUS)) {
					says({
						failed: {
							id,
							why: [
								gl.getProgramInfoLog(p),
								...(gl.getAttachedShaders(p) ?? []).map((s) =>
									gl.getShaderInfoLog(s),
								),
							].join(" "),
						},
					});
				} else {
					made.push(id);
				}
			}
			if (made.length > 0) {
				says({ made });
			}
		}
		const [r] = reads;
		if (r && gl.getSyncParameter(r.sync, gl.SYNC_STATUS) === gl.SIGNALED) {
			reads.shift();
			gl.deleteSync(r.sync);
			const data = new Uint8Array(r.bytes);
			if (r.buf && gl.isBuffer(r.buf)) {
				gl.bindBuffer(PIXEL_PACK, r.buf);
				gl.getBufferSubData(PIXEL_PACK, 0, data);
				gl.bindBuffer(PIXEL_PACK, null);
			}
			says({ read: { id: r.id, data } });
		}
	};
	return {
		here,
		tell,
		ask,
		drop: () => {
			canvas.removeEventListener("webglcontextlost", onLost);
			freeCard(gl);
			things.length = 0;
			places.length = 0;
		},
	};
};
const ONE = new Uint8Array(4);
