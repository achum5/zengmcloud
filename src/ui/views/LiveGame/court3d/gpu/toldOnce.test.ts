import { describe, expect, test } from "vitest";
import { glCounted } from "./glCount.ts";
import { readyToDraw, toldOnce, underOf } from "./toldOnce.ts";

// A card that goes by what it was told: at each draw, clear or picture sent,
// all of what it was set to noted down - and how many times it was asked.
type Thing = { n: number };
const ELEMENTS = 0x8893;
const UNIFORMS = 0x8a11;
class Card {
	asked = 0;
	seen: string[] = [];
	private n = 0;
	private on = new Map<string, unknown>();
	private prog: Thing | null = null;
	private vao: Thing | null = null;
	private unit = 0x84c0;
	private pics = new Map<string, Thing | null>();
	private bufs = new Map<string, Thing | null>();
	private lists = new Map<Thing | null, Map<string, unknown>>();
	private told = new Map<string, unknown>();
	// (Its own, not the card's functions: on itself, where they aren't looked
	// for.)
	private note = (what: string, ...more: unknown[]) => {
		const list = (m: Map<string, unknown>) =>
			[...m]
				.filter(([, v]) => v !== null && v !== false)
				.map(([k, v]) => `${k}=${JSON.stringify(v)}`)
				.sort();
		const mine = [...this.told].filter(([k]) =>
			k.startsWith(`${this.prog?.n}:`),
		);
		this.seen.push(
			JSON.stringify([
				what,
				more,
				this.prog?.n,
				this.vao?.n,
				list(this.on),
				list(this.pics),
				list(this.bufs),
				list(this.lists.get(this.vao) ?? new Map()),
				list(new Map(mine)),
			]),
		);
	};
	private set = (k: string, v: unknown) => {
		this.asked += 1;
		this.on.set(k, v);
	};
	private make = () => {
		return { n: ++this.n };
	};
	createTexture() {
		return this.make();
	}
	createBuffer() {
		return this.make();
	}
	createProgram() {
		return this.make();
	}
	createVertexArray() {
		return this.make();
	}
	enable(c: number) {
		this.set(`cap${c}`, true);
	}
	disable(c: number) {
		this.set(`cap${c}`, false);
	}
	blendFunc(a: number, b: number) {
		this.set("blend", [a, b, a, b]);
	}
	blendFuncSeparate(a: number, b: number, c: number, d: number) {
		this.set("blend", [a, b, c, d]);
	}
	depthFunc(f: number) {
		this.set("depthFunc", f);
	}
	depthMask(m: boolean) {
		this.set("depthMask", [m]);
	}
	useProgram(p: Thing | null) {
		this.asked += 1;
		this.prog = p;
	}
	bindVertexArray(v: Thing | null) {
		this.asked += 1;
		this.vao = v;
	}
	activeTexture(u: number) {
		this.asked += 1;
		this.unit = u;
	}
	bindTexture(t: number, p: Thing | null) {
		this.asked += 1;
		this.pics.set(`${this.unit}/${t}`, p);
	}
	private mine = () => {
		let l = this.lists.get(this.vao);
		if (!l) {
			l = new Map();
			this.lists.set(this.vao, l);
		}
		return l;
	};
	bindBuffer(t: number, b: Thing | null) {
		this.asked += 1;
		if (t === ELEMENTS) {
			this.mine().set("elements", b);
		} else {
			this.bufs.set(`${t}`, b);
		}
	}
	bindBufferRange(t: number, i: number, b: Thing, at: number, n: number) {
		this.asked += 1;
		this.bufs.set(`${t}`, b);
		this.bufs.set(`${t}[${i}]`, { ...b, at, size: n } as Thing);
	}
	vertexAttribPointer(i: number, ...a: unknown[]) {
		this.asked += 1;
		this.mine().set(`at${i}`, [...a, this.bufs.get(`${0x8892}`)]);
	}
	getUniformLocation(p: Thing, name: string) {
		return { p, name };
	}
	private tell = (at: { p: Thing; name: string } | null, v: number[]) => {
		this.asked += 1;
		if (!at) {
			return;
		}
		if (at.p !== this.prog) {
			throw new Error("another program's");
		}
		const [, base, from = "0"] = /^(\w+)(?:\[(\d+)])?$/.exec(at.name)!;
		for (const [i, x] of v.entries()) {
			this.told.set(`${at.p.n}:${base}/${Number(from) * 4 + i}`, x);
		}
	};
	uniform1i(at: { p: Thing; name: string } | null, a: number) {
		this.tell(at, [a]);
	}
	uniform2f(at: { p: Thing; name: string } | null, a: number, b: number) {
		this.tell(at, [a, b]);
	}
	uniform4fv(at: { p: Thing; name: string } | null, v: ArrayLike<number>) {
		this.tell(at, Array.from(v));
	}
	deleteTexture(t: Thing | null) {
		for (const [k, v] of this.pics) {
			if (t && v === t) {
				this.pics.set(k, null);
			}
		}
	}
	deleteBuffer(b: Thing | null) {
		for (const [k, v] of this.bufs) {
			if (b && v?.n === b.n) {
				this.bufs.set(k, null);
			}
		}
		if (b && this.mine().get("elements") === b) {
			this.mine().set("elements", null);
		}
	}
	deleteVertexArray(v: Thing | null) {
		if (v && this.vao === v) {
			this.vao = null;
		}
	}
	bufferSubData(t: number) {
		this.asked += 1;
		this.seen.push(
			`into ${t === ELEMENTS ? (this.mine().get("elements") as Thing | null)?.n : this.bufs.get(`${t}`)?.n}`,
		);
	}
	texImage2D(t: number) {
		this.asked += 1;
		this.seen.push(`pic ${this.pics.get(`${this.unit}/${t}`)?.n}`);
	}
	drawElements(...a: number[]) {
		this.asked += 1;
		this.note("draw", ...a);
	}
	clear(bits: number) {
		this.asked += 1;
		const { prog, vao } = this;
		// (Goes by neither.)
		this.prog = null;
		this.vao = null;
		this.note("clear", bits);
		this.prog = prog;
		this.vao = vao;
	}
	// Something not known of in toldOnce.ts.
	somethingNew() {
		this.asked += 1;
		this.note("new", this.unit);
	}
	getParameter(what: number) {
		if (what === 0x84e0) {
			return this.unit;
		}
		return what === 0x8069
			? (this.pics.get(`${this.unit}/${0x0de1}`) ?? null)
			: what === 0x8b8d
				? this.prog
				: undefined;
	}
}
const asGl = (c: Card) => c as unknown as WebGL2RenderingContext;

// (The same numbers every run.)
const dice = (seed: number) => {
	let s = seed;
	return (n: number) => {
		s = (s * 1103515245 + 12345) % 2147483648;
		return Math.floor((s / 2147483648) * n);
	};
};

describe("the card told each thing once", () => {
	test("draws all the same, whatever it is asked in whatever order - for fewer messages", () => {
		for (let seed = 1; seed <= 60; seed++) {
			const cards = [new Card(), new Card()];
			const gls = cards.map(asGl);
			toldOnce(gls[1]!);
			const both = (f: (gl: any, k: number) => unknown) =>
				gls.map((gl, k) => f(gl, k));
			const make = (what: string, n: number) =>
				Array.from({ length: n }, () => both((gl) => gl[what]()));
			const roll = dice(seed);
			const pics = make("createTexture", 4);
			const bufs = make("createBuffer", 4);
			const vaos = make("createVertexArray", 3);
			const progs = make("createProgram", 3);
			const at = progs.map((p) =>
				["uA", "uB", "uL", "uL[0]", "uL[1]"].map((name) =>
					both((gl, k) => gl.getUniformLocation(p[k], name)),
				),
			);
			let on = 0;
			both((gl, k) => gl.useProgram(progs[on]![k]));
			const pick = <T>(xs: T[]) => xs[roll(xs.length)]!;
			const none = [null, null];
			for (let i = 0; i < 400; i++) {
				const x = roll(3);
				const y = roll(2);
				const p = roll(6) === 0 ? none : pick(pics);
				const b = roll(6) === 0 ? none : pick(bufs);
				const v = roll(5) === 0 ? none : pick(vaos);
				switch (roll(20)) {
					case 0:
						both((gl) => gl.enable(x));
						break;
					case 1:
						both((gl) => gl.disable(x));
						break;
					case 2:
						both((gl) => gl.blendFunc(x, y));
						break;
					case 3:
						both((gl) => gl.blendFuncSeparate(x, y, x, 1));
						break;
					case 4:
						both((gl) => gl.depthMask(y === 1));
						break;
					case 5:
						on = roll(3);
						both((gl, k) => gl.useProgram(progs[on]![k]));
						break;
					case 6:
						both((gl, k) => gl.bindVertexArray(v[k]));
						break;
					case 7:
						both((gl) => gl.activeTexture(0x84c0 + x));
						break;
					case 8:
					case 9:
						both((gl, k) => gl.bindTexture(y ? 0x0de1 : 0x806f, p[k]));
						break;
					case 10:
						both((gl, k) =>
							gl.bindBuffer([0x8892, ELEMENTS, UNIFORMS][x], b[k]),
						);
						break;
					case 11:
						both((gl, k) =>
							gl.bindBufferRange(UNIFORMS, y, pick([bufs[x]!])[k], y * 256, 64),
						);
						break;
					case 12:
						both((gl) => gl.vertexAttribPointer(x, 3, 5126, false, 0, y));
						break;
					case 13:
						both((gl, k) => gl.uniform1i(at[on]![0]![k], x));
						both((gl, k) => gl.uniform2f(at[on]![1]![k], x, y));
						both((gl) => gl.uniform1i(null, 1));
						break;
					case 14:
						both((gl, k) =>
							gl.uniform4fv(
								at[on]![2 + x]![k],
								x < 2 && y ? [1, 2, 3, 4, 5, 6, 7, roll(1)] : [1, 2, x, 4],
							),
						);
						break;
					case 15:
						both((gl) => gl.bufferSubData([0x8892, ELEMENTS, UNIFORMS][x]));
						both((gl) => gl.texImage2D(0x0de1));
						break;
					case 16:
						both((gl) => gl.clear(x));
						break;
					case 17:
						if (roll(8) === 0) {
							both((gl) => gl.somethingNew());
						}
						break;
					case 18:
						if (roll(6) === 0) {
							const k0 = roll(4);
							both((gl, k) => gl.deleteTexture(pics[k0]![k]));
							pics[k0] = both((gl) => gl.createTexture());
							both((gl, k) => gl.deleteBuffer(bufs[k0]![k]));
							bufs[k0] = both((gl) => gl.createBuffer());
							both((gl, k) => gl.deleteVertexArray(vaos[x]![k]));
							vaos[x] = both((gl) => gl.createVertexArray());
						}
						break;
					default: {
						both((gl) => gl.drawElements(4, x, 5123, 0));
						const [a, c] = both((gl) =>
							[0x84e0, 0x8069, 0x8b8d].map(
								(q) => gl.getParameter(q)?.n ?? gl.getParameter(q),
							),
						);
						if (roll(4) === 0) {
							expect(c).toEqual(a);
						}
					}
				}
			}
			both((gl) => gl.drawElements(4, 3, 5123, 0));
			expect(cards[1]!.seen).toEqual(cards[0]!.seen);
			expect(cards[1]!.asked).toBeLessThan(cards[0]!.asked);
		}
	});

	test("set, put back and set again between two draws: nothing asked of it", () => {
		const card = new Card();
		const gl = asGl(card);
		toldOnce(gl);
		const p = gl.createProgram();
		const v = gl.createVertexArray();
		const part = () => {
			gl.useProgram(p);
			gl.enable(3042);
			gl.blendFunc(1, 771);
			gl.depthMask(false);
			gl.bindVertexArray(v);
			gl.activeTexture(0x84c3);
			gl.bindTexture(0x0de1, null);
			gl.drawElements(4, 3, 5123, 0);
			gl.bindVertexArray(null);
			gl.activeTexture(0x84c0);
			gl.depthMask(true);
			gl.disable(3042);
		};
		part();
		const { asked } = card;
		part();
		expect(card.asked - asked).toBe(1);
	});

	test("what waits is told before a draw asked for past the context", () => {
		const card = new Card();
		const gl = asGl(card);
		toldOnce(gl);
		gl.enable(2929);
		expect(card.asked).toBe(0);
		readyToDraw(gl);
		expect(card.asked).toBe(1);
	});

	test("where a program has its blocks is asked once, till it is made again", () => {
		const asks: string[] = [];
		class Blocks extends Card {
			linkProgram() {
				asks.push("link");
			}
			getUniformBlockIndex(p: Thing, name: string) {
				asks.push(`where ${p.n} ${name}`);
				return name === "None" ? 0xffffffff : 3;
			}
			uniformBlockBinding(p: Thing, k: number, to: number) {
				asks.push(`by ${p.n} ${k} ${to}`);
			}
		}
		const gl = new Blocks();
		toldOnce(gl as unknown as WebGL2RenderingContext);
		const p = gl.createProgram();
		const q = gl.createProgram();
		const frame = (of: Thing) => {
			const k = gl.getUniformBlockIndex(of, "Own");
			expect(k).toBe(3);
			gl.uniformBlockBinding(of, k, 5);
		};
		for (let i = 0; i < 3; i++) {
			frame(p);
			frame(q);
		}
		const once = (of: Thing) => [`where ${of.n} Own`, `by ${of.n} 3 5`];
		expect(asks).toEqual([...once(p), ...once(q)]);
		asks.length = 0;
		gl.uniformBlockBinding(p, 3, 4);
		expect(asks).toEqual([`by ${p.n} 3 4`]);
		asks.length = 0;
		(gl.linkProgram as (p: Thing) => void)(p);
		frame(p);
		frame(q);
		expect(asks).toEqual(["link", ...once(p)]);
		asks.length = 0;
		gl.getUniformBlockIndex(p, "None");
		expect(gl.getUniformBlockIndex(p, "None")).toBe(0xffffffff);
		expect(asks).toHaveLength(2);
	});

	test("the meter counts what is really asked of the card", () => {
		const card = new Card();
		const gl = asGl(card);
		toldOnce(gl);
		const n = glCounted(gl);
		for (let i = 0; i < 5; i++) {
			gl.enable(2929);
			gl.drawElements(4, 3, 5123, 0);
		}
		expect(n.draws).toBe(5);
		expect(n.calls).toBe(6);
		expect(underOf(gl)).toBeDefined();
	});
});
