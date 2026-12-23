// THE CARD TOLD EACH THING ONCE. Everything the page asks of the card is a
// message, on a phone out of the page to the browser's own process for the
// card: over a thousand of them a frame, some 2.6 ms of the page's time on
// Alex's iPhone (2026-12-23) - and four in ten of them told it what it knew:
// each part of the picture (the floor, the men, the chairs, the clocks) sets
// the card up from nothing for itself, not knowing what the part before left
// it at, and puts it back after for the part that sets it up again.
//
// So the context itself keeps what the card was last told, for every part
// alike, and passes on only what is another:
// - how it draws (what is on and off, how it blends, its depth), the program,
//   the list of points and the texture unit are not sent as they are asked
//   for but when something is about to go by them (a draw, a clear, a picture
//   sent), and then only what the card doesn't have already: set, put back
//   and set again, it hears nothing;
// - what a program is told (uniforms), the pictures and the buffers bound are
//   sent there and then, unless they are what is there;
// - a question whose answer never changes (where a program has a block of
//   numbers) is asked once. A message goes out and the page goes on; for an
//   answer Safari's page stands still till the card's process is through all
//   it was sent before it - in the middle of a frame, most of that frame.
// Nothing it draws is any different. What isn't known here to be apart from
// all that has all of it sent first, then goes on as it was asked.

type Fn = (...a: any[]) => any;
type Under = Record<string, Fn>;

type Kept = {
	// The card's own functions, those gone through here: what is really asked
	// of it (the meter counts there - see glCount.ts).
	under: Under;
	// All that waits sent now (see readyToDraw).
	send: () => void;
};
const kept = new WeakMap<object, Kept>();
export const underOf = (gl: object): Under | undefined => kept.get(gl)?.under;

// Before a draw asked of the card some other way than by the context itself
// (an extension's: see manyDraws.ts): what waits to be told, told it.
export const readyToDraw = (gl: object) => {
	kept.get(gl)?.send();
};

// (WebGL's own numbers: the same on every card, and in the tests.)
const UNIT_0 = 0x84c0;
const ELEMENTS = 0x8893;
const UNIFORMS = 0x8a11;
const ACTIVE_TEXTURE = 0x84e0;
const DEPTH_WRITEMASK = 0x0b72;
const NOWHERE = 0xffffffff;
// Each kind of picture, and what asks what is bound of it.
const PICTURES = [0x0de1, 0x8513, 0x806f, 0x8c1a];
const ASKS_PICTURE = [0x8069, 0x8514, 0x806a, 0x8c1d];

// How it draws: each of these, so many numbers.
const SETTINGS = [
	"blendFuncSeparate",
	"blendEquationSeparate",
	"depthFunc",
	"depthMask",
	"cullFace",
	"frontFace",
	"polygonOffset",
	"colorMask",
] as const;
type Setting = {
	// What it is asked to be, what the card has (undefined: not known).
	want: readonly [unknown, unknown, unknown, unknown] | undefined;
	is: Setting["want"];
	waits: boolean;
	send: (w: NonNullable<Setting["want"]>) => void;
};
const same = (a: Setting["want"], b: Setting["want"]) =>
	a !== undefined &&
	b !== undefined &&
	a[0] === b[0] &&
	a[1] === b[1] &&
	a[2] === b[2] &&
	a[3] === b[3];

// What a program was last told in one place - and of the places that are
// parts of one list (uFrom, uFrom[3]), only the last one told is known.
type Place = { list: { last: Place | undefined }; was: number[] };
// (A list longer than this, sent as it is: as long to look through.)
const LONGEST = 128;

// What goes by the points bound, what by the texture unit: that sent first.
const BY_POINTS = [
	"vertexAttribPointer",
	"vertexAttribIPointer",
	"enableVertexAttribArray",
	"disableVertexAttribArray",
	"vertexAttribDivisor",
	"getVertexAttrib",
	"getVertexAttribOffset",
];
const BY_UNIT = [
	"texImage2D",
	"texImage3D",
	"texSubImage2D",
	"texSubImage3D",
	"texStorage2D",
	"texStorage3D",
	"texParameteri",
	"texParameterf",
	"getTexParameter",
	"copyTexImage2D",
	"copyTexSubImage2D",
	"copyTexSubImage3D",
	"compressedTexImage2D",
	"compressedTexImage3D",
	"compressedTexSubImage2D",
	"compressedTexSubImage3D",
	"generateMipmap",
];
const DRAWS = [
	"drawElements",
	"drawElementsInstanced",
	"drawArrays",
	"drawArraysInstanced",
	"drawRangeElements",
];
const BY_SETTINGS = [
	"clear",
	"clearBufferfv",
	"clearBufferiv",
	"clearBufferuiv",
	"clearBufferfi",
	"blitFramebuffer",
	"isEnabled",
];
// Apart from all of it: goes on as it is asked.
const APART = new Set([
	"activeTexture",
	"attachShader",
	"bindAttribLocation",
	"bindFramebuffer",
	"bindRenderbuffer",
	"bindSampler",
	"checkFramebufferStatus",
	"clearColor",
	"clearDepth",
	"clearStencil",
	"clientWaitSync",
	"compileShader",
	"createBuffer",
	"createFramebuffer",
	"createProgram",
	"createQuery",
	"createRenderbuffer",
	"createSampler",
	"createShader",
	"createTexture",
	"createVertexArray",
	"deleteFramebuffer",
	"deleteRenderbuffer",
	"deleteSampler",
	"deleteShader",
	"deleteSync",
	"drawBuffers",
	"fenceSync",
	"flush",
	"framebufferRenderbuffer",
	"framebufferTexture2D",
	"framebufferTextureLayer",
	"getAttribLocation",
	"getContextAttributes",
	"getError",
	"getExtension",
	"getProgramInfoLog",
	"getProgramParameter",
	"getShaderInfoLog",
	"getShaderParameter",
	"getShaderPrecisionFormat",
	"getSupportedExtensions",
	"getSyncParameter",
	"invalidateFramebuffer",
	"isContextLost",
	"pixelStorei",
	"readBuffer",
	"renderbufferStorage",
	"renderbufferStorageMultisample",
	"samplerParameterf",
	"samplerParameteri",
	"scissor",
	"shaderSource",
	"viewport",
]);

// From now on: called once, as the context is made - before anything is asked
// of it, and before whatever else goes over its functions (see cardFree.ts).
export const toldOnce = (gl: WebGL2RenderingContext) => {
	if (kept.has(gl)) {
		return;
	}
	const own = gl as unknown as Record<string, Fn>;
	const under: Under = {};
	const over = (name: string, make: (name: string) => Fn) => {
		const f = own[name];
		if (typeof f === "function") {
			under[name] = f;
			own[name] = make(name);
		}
	};

	// ---- how it draws: sent before a draw or a clear ----------------------
	const waiting: Setting[] = [];
	const settings: Setting[] = [];
	const setting = (send: Setting["send"]): Setting => {
		const s: Setting = {
			want: undefined,
			is: undefined,
			waits: false,
			send,
		};
		settings.push(s);
		return s;
	};
	const wait = (
		s: Setting,
		a: unknown,
		b?: unknown,
		c?: unknown,
		d?: unknown,
	) => {
		const w = s.want;
		if (w && w[0] === a && w[1] === b && w[2] === c && w[3] === d) {
			return;
		}
		s.want = [a, b, c, d];
		if (!s.waits) {
			s.waits = true;
			waiting.push(s);
		}
	};
	const sendSettings = () => {
		if (waiting.length === 0) {
			return;
		}
		for (const s of waiting) {
			s.waits = false;
			if (!same(s.want, s.is)) {
				s.is = s.want;
				s.send(s.want!);
			}
		}
		waiting.length = 0;
	};
	const switches = new Map<number, Setting>();
	const switchOf = (cap: number) => {
		let s = switches.get(cap);
		if (!s) {
			s = setting(([on]) => {
				under[on ? "enable" : "disable"]!.call(gl, cap);
			});
			switches.set(cap, s);
		}
		return s;
	};

	// ---- the program, the points, the unit: sent before what goes by them -
	// (undefined: not known.)
	let prog: unknown;
	let progIs: unknown;
	let points: unknown;
	let pointsIs: unknown;
	let unit = UNIT_0;
	let unitIs = UNIT_0;
	const sendProg = () => {
		if (progIs !== prog) {
			progIs = prog;
			under.useProgram!.call(gl, prog);
		}
	};
	const sendPoints = () => {
		if (pointsIs !== points) {
			pointsIs = points;
			under.bindVertexArray!.call(gl, points);
		}
	};
	const sendUnit = () => {
		if (unitIs !== unit) {
			unitIs = unit;
			under.activeTexture!.call(gl, unit);
		}
	};
	const sendAll = () => {
		sendSettings();
		sendProg();
		sendPoints();
		sendUnit();
	};
	const sendForDraw = () => {
		if (waiting.length > 0) {
			sendSettings();
		}
		sendProg();
		sendPoints();
	};

	// ---- what is bound: a picture on each unit, a buffer to each use -------
	const pictures = new Map<number, unknown>();
	const pictureAt = (of: number, target: number) => of * 65536 + target;
	const buffers = new Map<number, unknown>();
	// (Of the numbers a program reads in blocks: each place's.)
	const blocks = new Map<number, { b: unknown; from: number; n: number }>();

	// ---- what each program was told ---------------------------------------
	const places = new Map<object, Place>();
	// (Its blocks: each where it is in the program, and which of what is bound
	// it goes by.)
	type Blocks = { at: Map<string, number>; by: Map<number, number> };
	let blocksOf = new WeakMap<object, Blocks>();
	const blocksIn = (p: object) => {
		let b = blocksOf.get(p);
		if (!b) {
			b = { at: new Map(), by: new Map() };
			blocksOf.set(p, b);
		}
		return b;
	};
	const lists = new WeakMap<object, Map<string, Place["list"]>>();

	const afresh = () => {
		for (const s of settings) {
			s.want = undefined;
			s.is = undefined;
			s.waits = false;
		}
		waiting.length = 0;
		prog = null;
		progIs = null;
		points = null;
		pointsIs = null;
		unit = UNIT_0;
		unitIs = UNIT_0;
		pictures.clear();
		buffers.clear();
		blocks.clear();
		places.clear();
		blocksOf = new WeakMap();
	};
	afresh();
	gl.canvas?.addEventListener?.("webglcontextrestored", afresh);

	// ---- the functions -----------------------------------------------------
	/* eslint-disable prefer-rest-params */
	// (Its own arguments handed on as they are: no list made of them a call.)
	const after = (first: () => void) => (name: string) =>
		function () {
			first();
			return under[name]!.apply(gl, arguments as unknown as unknown[]);
		};
	/* eslint-enable prefer-rest-params */
	const done = new Set<string>();
	const make = (names: readonly string[], how: (name: string) => Fn) => {
		for (const name of names) {
			done.add(name);
			over(name, how);
		}
	};
	make(DRAWS, after(sendForDraw));
	make(BY_SETTINGS, after(sendSettings));
	make(BY_POINTS, after(sendPoints));
	make(BY_UNIT, after(sendUnit));

	make(["enable"], () => (cap: number) => {
		wait(switchOf(cap), true);
	});
	make(["disable"], () => (cap: number) => {
		wait(switchOf(cap), false);
	});
	const byName: Record<string, Setting> = {};
	make(SETTINGS, (name) => {
		const s = setting(([a, b, c, d]) => {
			under[name]!.call(gl, a, b, c, d);
		});
		byName[name] = s;
		return (a: unknown, b?: unknown, c?: unknown, d?: unknown) => {
			wait(s, a, b, c, d);
		};
	});
	make(["blendFunc"], () => (from: number, to: number) => {
		wait(byName.blendFuncSeparate!, from, to, from, to);
	});
	make(["blendEquation"], () => (how: number) => {
		wait(byName.blendEquationSeparate!, how, how);
	});

	make(["useProgram"], () => (p: unknown) => {
		prog = p;
	});
	make(["bindVertexArray"], () => (v: unknown) => {
		points = v;
	});
	make(["activeTexture"], () => (u: number) => {
		unit = u;
	});
	make(["bindTexture"], () => (target: number, t: unknown) => {
		const at = pictureAt(unit, target);
		const to = t ?? null;
		if (pictures.get(at) === to) {
			return;
		}
		sendUnit();
		pictures.set(at, to);
		under.bindTexture!.call(gl, target, t);
	});
	make(["bindBuffer"], () => (target: number, b: unknown) => {
		if (target === ELEMENTS) {
			// (The points' own: each list of them has its.)
			sendPoints();
		} else {
			const to = b ?? null;
			if (buffers.get(target) === to) {
				return;
			}
			buffers.set(target, to);
		}
		under.bindBuffer!.call(gl, target, b);
	});
	// (True: it is there already.)
	const bindBlock = (
		target: number,
		at: number,
		b: unknown,
		from: number,
		n: number,
	) => {
		if (target !== UNIFORMS) {
			buffers.delete(target);
			return false;
		}
		const had = blocks.get(at);
		if (
			had &&
			had.b === b &&
			had.from === from &&
			had.n === n &&
			buffers.get(target) === b
		) {
			return true;
		}
		buffers.set(target, b);
		if (had) {
			had.b = b;
			had.from = from;
			had.n = n;
		} else {
			blocks.set(at, { b, from, n });
		}
		return false;
	};
	make(["bindBufferBase"], () => (target: number, at: number, b: unknown) => {
		if (!bindBlock(target, at, b ?? null, 0, -1)) {
			under.bindBufferBase!.call(gl, target, at, b);
		}
	});
	make(
		["bindBufferRange"],
		() => (target: number, at: number, b: unknown, from: number, n: number) => {
			if (!bindBlock(target, at, b ?? null, from, n)) {
				under.bindBufferRange!.call(gl, target, at, b, from, n);
			}
		},
	);
	/* eslint-disable prefer-rest-params */
	make(
		["bufferData", "bufferSubData", "getBufferSubData", "getBufferParameter"],
		(name) =>
			function (target: number) {
				if (target === ELEMENTS) {
					sendPoints();
				}
				return under[name]!.apply(gl, arguments as unknown as unknown[]);
			},
	);
	/* eslint-enable prefer-rest-params */

	// What is let go of is bound nowhere after.
	make(["deleteTexture"], () => (t: unknown) => {
		if (t) {
			for (const [at, on] of pictures) {
				if (on === t) {
					pictures.set(at, null);
				}
			}
		}
		under.deleteTexture!.call(gl, t);
	});
	make(["deleteBuffer"], () => (b: unknown) => {
		sendPoints();
		if (b) {
			for (const [target, on] of buffers) {
				if (on === b) {
					buffers.set(target, null);
				}
			}
			for (const [at, on] of blocks) {
				if (on.b === b) {
					blocks.delete(at);
				}
			}
		}
		under.deleteBuffer!.call(gl, b);
	});
	make(["deleteVertexArray"], () => (v: unknown) => {
		if (v && points === v) {
			points = null;
		}
		if (v && pointsIs === v) {
			pointsIs = null;
		}
		under.deleteVertexArray!.call(gl, v);
	});

	make(["linkProgram"], () => (p: object) => {
		blocksOf.delete(p);
		under.linkProgram!.call(gl, p);
	});
	make(["getUniformBlockIndex"], () => (p: object, name: string) => {
		const { at } = blocksIn(p);
		let k = at.get(name);
		if (k === undefined) {
			k = under.getUniformBlockIndex!.call(gl, p, name) as number;
			// (Not in it, or not made yet: asked again.)
			if (k !== NOWHERE) {
				at.set(name, k);
			}
		}
		return k;
	});
	make(["uniformBlockBinding"], () => (p: object, k: number, to: number) => {
		const { by } = blocksIn(p);
		if (by.get(k) !== to) {
			by.set(k, to);
			under.uniformBlockBinding!.call(gl, p, k, to);
		}
	});

	// What a program is told, one number after another or a list of them.
	make(["getUniformLocation"], () => (p: object, name: string) => {
		const loc = under.getUniformLocation!.call(gl, p, name) as object | null;
		if (loc) {
			let of = lists.get(p);
			if (!of) {
				of = new Map();
				lists.set(p, of);
			}
			const list = name.replace(/\[\d+]$/, "");
			let l = of.get(list);
			if (!l) {
				l = { last: undefined };
				of.set(list, l);
			}
			places.set(loc, { list: l, was: [] });
		}
		return loc;
	});
	for (const type of ["f", "i", "ui"]) {
		for (const n of [1, 2, 3, 4]) {
			make(
				[`uniform${n}${type}`],
				(name) =>
					(loc: object | null, a: number, b: number, c: number, d: number) => {
						// (Nowhere in the program: nothing to tell it.)
						if (!loc) {
							return;
						}
						const at = places.get(loc);
						if (at) {
							const { was } = at;
							if (
								at.list.last === at &&
								was.length === n &&
								was[0] === a &&
								(n < 2 || was[1] === b) &&
								(n < 3 || was[2] === c) &&
								(n < 4 || was[3] === d)
							) {
								return;
							}
							at.list.last = at;
							was.length = n;
							was[0] = a;
							if (n > 1) {
								was[1] = b;
							}
							if (n > 2) {
								was[2] = c;
							}
							if (n > 3) {
								was[3] = d;
							}
						}
						sendProg();
						if (n === 1) {
							under[name]!.call(gl, loc, a);
						} else if (n === 2) {
							under[name]!.call(gl, loc, a, b);
						} else if (n === 3) {
							under[name]!.call(gl, loc, a, b, c);
						} else {
							under[name]!.call(gl, loc, a, b, c, d);
						}
					},
			);
			/* eslint-disable prefer-rest-params */
			make(
				[`uniform${n}${type}v`],
				(name) =>
					function (loc: object | null, v: ArrayLike<number>) {
						if (!loc || told(loc, v, arguments.length === 2)) {
							return;
						}
						sendProg();
						under[name]!.apply(gl, arguments as unknown as unknown[]);
					},
			);
		}
	}
	for (const n of ["2", "3", "4", "2x3", "3x2", "2x4", "4x2", "3x4", "4x3"]) {
		make(
			[`uniformMatrix${n}fv`],
			(name) =>
				function (loc: object | null, turned: boolean, v: ArrayLike<number>) {
					if (!loc || told(loc, v, arguments.length === 3 && !turned)) {
						return;
					}
					sendProg();
					under[name]!.apply(gl, arguments as unknown as unknown[]);
				},
		);
		/* eslint-enable prefer-rest-params */
	}
	// (`plain`: all of the list, as it is. False: not known of it.)
	const told = (loc: object, v: ArrayLike<number>, plain: boolean) => {
		const at = places.get(loc);
		if (!at) {
			return false;
		}
		const { was, list } = at;
		const n = v.length;
		if (!plain || n > LONGEST) {
			list.last = undefined;
			return false;
		}
		let i = 0;
		if (list.last === at && was.length === n) {
			while (i < n && was[i] === v[i]) {
				i += 1;
			}
			if (i === n) {
				return true;
			}
		}
		list.last = at;
		was.length = n;
		for (; i < n; i++) {
			was[i] = v[i]!;
		}
		return false;
	};

	make(["getParameter"], () => (what: number) => {
		if (what === ACTIVE_TEXTURE) {
			return unit;
		}
		const mask = byName.depthMask?.want;
		if (what === DEPTH_WRITEMASK && mask) {
			return mask[0];
		}
		const k = ASKS_PICTURE.indexOf(what);
		if (k >= 0) {
			const on = pictures.get(pictureAt(unit, PICTURES[k]!));
			if (on !== undefined) {
				return on;
			}
		}
		sendAll();
		return under.getParameter!.call(gl, what);
	});

	// All else there is: all that waits sent first.
	for (
		let p = Object.getPrototypeOf(gl) as object | null;
		p && p !== Object.prototype;
		p = Object.getPrototypeOf(p) as object | null
	) {
		for (const name of Object.getOwnPropertyNames(p)) {
			const d = Object.getOwnPropertyDescriptor(p, name);
			if (
				name !== "constructor" &&
				typeof d?.value === "function" &&
				!done.has(name) &&
				!APART.has(name)
			) {
				make([name], after(sendAll));
			}
		}
	}
	kept.set(gl, { under, send: sendAll });
};
