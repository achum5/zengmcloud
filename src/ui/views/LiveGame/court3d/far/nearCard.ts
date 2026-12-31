import type { PicCanvas } from "../canvases.ts";
import { gl2Of } from "../glOf.ts";
import { drawIds } from "../gpu/manyDraws.ts";
import { keepTrackOf, freeCard } from "../gpu/cardFree.ts";
import { logFailed } from "../runLog.ts";
import {
	CALL_NAMES,
	CALLS,
	type CardHere,
	cardHow,
	type CardSays,
	type CardTold,
	CLEARS,
	CLEARS_FROM,
	FOLLOWED,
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
import {
	type Kept,
	keepWhole,
	makeKept,
	readMoved,
	type Views,
	viewsOf,
} from "./follow.ts";

// THE CARD ITSELF, on the thread that shows its frames (one with nothing else
// to do - see screenThread.ts -, or the page), told what the court wrote down
// for it on its own (see farCard.ts): a frame's worth when that frame is due,
// one call after another, nothing worked out and nothing made for the browser
// to clear up after.
//
// DRAWN BEFORE ITS TURN, THE CARD'S PART TOO. A frame told the card as its
// turn came had what was left of that turn to be drawn in: 8 ms of drawing on
// an iPhone's, the browser's own share, and a few to spare - so whatever took
// a little longer, a new man's shirt to take in, a clock painted, came up a
// turn late, though a dozen frames after it were worked out and waiting. So
// what the court draws on its canvas goes on a picture of this end's own
// (the same as a canvas has behind it: so many looks at each pixel, how far off
// each is), while the frame before is up - and its turn come, that is copied
// on the canvas (`show`): next to nothing for the card to do in time.
//
// WIPED BEFORE THE COPY, NOT AFTER IT. A browser that has taken a canvas's
// picture owes the canvas a wipe, and does it with the next thing drawn - on a
// picture of our own as well as on the canvas - or else as it comes to take it
// again. A copy onto the canvas neither does it nor calls it off. So with a
// frame drawn before the one ahead of it was taken, or the next drawn while its
// copy waits to be, the wipe came down on the copy, and an empty canvas went to
// the screen: black for a frame or for several, a few dozen times in the second
// after each cut on Alex's iPhone (12-25: there Safari does all that a late
// thread has due in one go, and takes the canvas after). Wiped here first, there
// is nothing owed by the time the copy is on it. See nearCard.test.browser.ts.
//
// HANDED OVER WHOLE, in Safari, by a thread (`swaps`). What a thread has drawn
// on a canvas of the page's goes to the screen there by way of a copy, made as
// the canvas is taken, and the thread and the copy wait for the card each time:
// on Alex's iPhone one picture in five left 5 to 14 ms after its turn (12-25),
// and on a Mac the same (one in a hundred, the page showing them). A picture
// that much later than the one before is up too long and the next too short -
// the small stutters still seen with not a turn begun late. So the thread draws
// on a canvas of its own, takes the picture off it as soon as it is drawn, and
// has only that to put on the canvas seen as its turn comes: nothing left to
// draw, or to wait for the card with.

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
	views: Views;
};
export const wordsOn = (buffer: ArrayBuffer): Words => {
	const i = new Int32Array(buffer);
	const f = new Float32Array(buffer);
	return { i, f, kinds: [f, i], views: viewsOf(buffer) };
};
export type Told = Omit<CardTold, "words"> & { words: Words };

export type NearCard = {
	here: CardHere;
	// A frame's worth told it. (`unseen`: a frame whose turn has gone by, the
	// next told right after it - what it was sent and what it drew to keep,
	// but nothing drawn on the canvas.)
	tell: (frame: Told, unseen: boolean, looked?: boolean) => void;
	// The last of them told, on the canvas.
	show: () => void;
	// The canvas it is seen on, come after the card (see screenThread.ts): false,
	// no showing on it.
	onto: (canvas: OffscreenCanvas) => boolean;
	// Whether the card is done drawing it - of one told to be looked at so
	// (`looked`, see tell), else undefined: that stops for the card's answer.
	drawn: () => boolean | undefined;
	// The pictures it was sent with the last of them (bytes), and how many had
	// their smaller copies made.
	sent: { bytes: number; mips: number };
	// What it has to say back since (see CardSays) - asked after each frame.
	// Whether there is more to come, asked again.
	ask: () => boolean;
	drop: () => void;
};

const isOff = (canvas: PicCanvas): canvas is OffscreenCanvas =>
	typeof OffscreenCanvas !== "undefined" && canvas instanceof OffscreenCanvas;

const COMPLETION = 0x91b1;
const FLIP = 0x9240;
const PREMULTIPLY = 0x9241;
const READ_FRAMEBUFFER = 0x8ca8;
const DRAW_FRAMEBUFFER = 0x8ca9;
const PIXEL_PACK = 0x88eb;
const SCISSOR_TEST = 0x0c11;
// (So many looks at a pixel: a canvas's own.)
const LOOKS = 4;

export const makeNearCard = (
	// (None yet: only of a thread's that swaps - see `onto`.)
	canvas: PicCanvas | undefined,
	forced: boolean,
	says: (m: CardSays) => void,
	swaps = false,
): NearCard | undefined => {
	// (A canvas of its own to draw on, a thread's, and the pictures off it put on
	// the one seen: see HANDED OVER WHOLE, above.)
	const off =
		swaps && (!canvas || isOff(canvas))
			? new OffscreenCanvas(canvas?.width ?? 1, canvas?.height ?? 1)
			: undefined;
	let screen: ImageBitmapRenderingContext | null | undefined;
	const onto = (seen: OffscreenCanvas) => {
		screen = off && seen.getContext("bitmaprenderer");
		return !!screen;
	};
	if (off && canvas && !onto(canvas as OffscreenCanvas)) {
		return undefined;
	}
	const on = off ?? canvas;
	if (!on) {
		return undefined;
	}
	let ready: ImageBitmap | undefined;
	// (Either only ever copied onto. NOTHING ON IT IS SEEN THROUGH, so its colors
	// are as good as worked in with that already - but it has to be said: a
	// thread's picture whose aren't, Safari reads back from the card dot by dot,
	// the card's work waited for, to work it in itself.)
	const gl = gl2Of(on, {
		...cardHow(forced),
		premultipliedAlpha: true,
		antialias: false,
		depth: false,
		stencil: false,
	});
	if (!gl) {
		return undefined;
	}
	keepTrackOf(gl);
	// What the court takes for its canvas, and it as it came out.
	const drawn = {
		fb: gl.createFramebuffer(),
		color: gl.createRenderbuffer(),
		depth: gl.createRenderbuffer(),
	};
	const asSeen = {
		fb: gl.createFramebuffer(),
		color: gl.createRenderbuffer(),
	};
	let width = on.width;
	let height = on.height;
	let resized = false;
	// (Bound now, as the court left it - put back after anything done here in
	// between.)
	let into: WebGLFramebuffer | null = drawn.fb;
	let from: WebGLFramebuffer | null = drawn.fb;
	let points: WebGLRenderbuffer | null = null;
	let cut = false;
	const looks = Math.min(LOOKS, Number(gl.getParameter(gl.MAX_SAMPLES)));
	const sized = () => {
		resized = false;
		gl.bindRenderbuffer(gl.RENDERBUFFER, drawn.color);
		gl.renderbufferStorageMultisample(
			gl.RENDERBUFFER,
			looks,
			gl.RGBA8,
			width,
			height,
		);
		gl.bindRenderbuffer(gl.RENDERBUFFER, drawn.depth);
		gl.renderbufferStorageMultisample(
			gl.RENDERBUFFER,
			looks,
			gl.DEPTH24_STENCIL8,
			width,
			height,
		);
		gl.bindRenderbuffer(gl.RENDERBUFFER, asSeen.color);
		gl.renderbufferStorage(gl.RENDERBUFFER, gl.RGBA8, width, height);
		gl.bindRenderbuffer(gl.RENDERBUFFER, points);
	};
	sized();
	gl.bindFramebuffer(gl.FRAMEBUFFER, asSeen.fb);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.RENDERBUFFER,
		asSeen.color,
	);
	gl.bindFramebuffer(gl.FRAMEBUFFER, drawn.fb);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.COLOR_ATTACHMENT0,
		gl.RENDERBUFFER,
		drawn.color,
	);
	gl.framebufferRenderbuffer(
		gl.FRAMEBUFFER,
		gl.DEPTH_STENCIL_ATTACHMENT,
		gl.RENDERBUFFER,
		drawn.depth,
	);
	if (
		gl.checkFramebufferStatus(gl.FRAMEBUFFER) !== gl.FRAMEBUFFER_COMPLETE &&
		!gl.isContextLost()
	) {
		logFailed("the court's picture before its turn", "not to be drawn on");
		return undefined;
	}
	// One of them onto another, whole.
	const copy = (
		a: WebGLFramebuffer | null,
		b: WebGLFramebuffer | null,
		done?: () => void,
	) => {
		if (cut) {
			gl.disable(gl.SCISSOR_TEST);
		}
		gl.bindFramebuffer(gl.READ_FRAMEBUFFER, a);
		gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, b);
		if (b === null) {
			// (See WIPED BEFORE THE COPY, above.)
			gl.clear(gl.COLOR_BUFFER_BIT);
		}
		gl.blitFramebuffer(
			0,
			0,
			width,
			height,
			0,
			0,
			width,
			height,
			gl.COLOR_BUFFER_BIT,
			gl.NEAREST,
		);
		done?.();
		gl.bindFramebuffer(gl.READ_FRAMEBUFFER, from);
		gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, into);
		if (cut) {
			gl.enable(gl.SCISSOR_TEST);
		}
	};
	const GONE = [gl.COLOR_ATTACHMENT0, gl.DEPTH_STENCIL_ATTACHMENT];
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
	const sent = { bytes: 0, mips: 0 };
	let intoCanvas = true;
	let timed = false;

	const onLost = () => {
		says({ lost: true });
	};
	on.addEventListener("webglcontextlost", onLost);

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
			points: name === "bindRenderbuffer",
			mips: name === "generateMipmap",
			cuts: name === "enable" ? 1 : name === "disable" ? 2 : 0,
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
	let views: Views = viewsOf(I.buffer);
	const kept: Kept[] = [];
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
		if (at <= FOLLOWED) {
			const place = (FOLLOWED - at) >> 1;
			const k = (kept[place] ??= makeKept());
			let next = i + 3 + many;
			if ((FOLLOWED - at) % 2 === 0) {
				keepWhole(k, views, i + 3, many);
			} else {
				next = readMoved(k, views, i + 3, many);
			}
			list = k.f;
			first = 0;
			return next;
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

	let whole: WebGLSync | null = null;
	const tell = (frame: Told, unseen: boolean, looked = false) => {
		if (gl.isContextLost()) {
			return;
		}
		sent.bytes = 0;
		sent.mips = 0;
		({ i: I, f: F, kinds, views } = frame.words);
		({ big } = frame);
		const { n } = frame;
		let i = 0;
		while (i < n) {
			const op = I[i]!;
			if (resized && op !== OWN.size) {
				sized();
			}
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
				if (c.into) {
					if (a[0] !== READ_FRAMEBUFFER) {
						intoCanvas = a[1] === null;
						into = a[1] ?? drawn.fb;
					}
					if (a[0] !== DRAW_FRAMEBUFFER) {
						from = a[1] ?? drawn.fb;
					}
					a[1] ??= drawn.fb;
				} else if (c.mips) {
					sent.mips += 1;
				} else if (c.points) {
					points = a[1];
				} else if (c.cuts && a[0] === SCISSOR_TEST) {
					cut = c.cuts === 1;
				}
				if (unseen && intoCanvas && (c.draws || c.blit)) {
					continue;
				}
				c.f.apply(gl, a);
				if (c.gone) {
					const id = I[i - k]!;
					const gone = things[id];
					things[id] = undefined;
					// (Bound as it went: nothing is now - the canvas, to the court.)
					if (gone && (gone === into || gone === from)) {
						intoCanvas ||= gone === into;
						into = gone === into ? drawn.fb : into;
						from = gone === from ? drawn.fb : from;
						gl.bindFramebuffer(gl.READ_FRAMEBUFFER, from);
						gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, into);
					} else if (gone && gone === points) {
						points = null;
					}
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
			const next = ownCall(op, i, unseen);
			if (
				op >= OWN.texImage2D &&
				op <= OWN.texSubImage3D &&
				list?.BYTES_PER_ELEMENT === 1
			) {
				sent.bytes += many;
			}
			i = next;
		}
		big = [];
		list = null;
		if (unseen) {
			gl.flush();
			return;
		}
		// (As it came out, kept for its turn - and the rest let go of: each
		// frame is drawn from nothing.)
		copy(drawn.fb, asSeen.fb, () => {
			gl.invalidateFramebuffer(gl.READ_FRAMEBUFFER, GONE);
			if (timed) {
				timed = false;
				const began = performance.now();
				gl.bindFramebuffer(gl.READ_FRAMEBUFFER, asSeen.fb);
				gl.readPixels(0, 0, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, ONE);
				says({ timed: performance.now() - began });
			}
		});
		if (whole) {
			gl.deleteSync(whole);
		}
		whole = looked ? gl.fenceSync(gl.SYNC_GPU_COMMANDS_COMPLETE, 0) : null;
		// (On its way to the card now, not with the next one's turn.)
		if (off) {
			fits();
			copy(asSeen.fb, null);
			ready?.close();
			ready = off.transferToImageBitmap();
		} else {
			gl.flush();
		}
	};
	const drawnYet = () => {
		if (!whole) {
			return undefined;
		}
		const done = gl.getSyncParameter(whole, gl.SYNC_STATUS) === gl.SIGNALED;
		gl.deleteSync(whole);
		whole = null;
		return done;
	};
	const show = () => {
		if (gl.isContextLost()) {
			return;
		}
		if (screen) {
			if (ready) {
				screen.transferFromImageBitmap(ready);
				ready = undefined;
			}
			return;
		}
		fits();
		copy(asSeen.fb, null);
	};
	const fits = () => {
		if (on.width !== width || on.height !== height) {
			on.width = width;
			on.height = height;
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
				width = Math.max(1, a(1));
				height = Math.max(1, a(2));
				resized = true;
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
		return making.size > 0 || reads.length > 0;
	};
	return {
		here,
		tell,
		onto,
		show,
		drawn: drawnYet,
		sent,
		ask,
		drop: () => {
			on.removeEventListener("webglcontextlost", onLost);
			ready?.close();
			freeCard(gl);
			things.length = 0;
			places.length = 0;
		},
	};
};
const ONE = new Uint8Array(4);
