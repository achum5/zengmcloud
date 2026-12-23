import { svgs } from "facesjs";
import { describe, expect, test } from "vitest";
import {
	JAWS,
	laidOn,
	MAN_MM,
	manOn,
	type ManOn,
	parseMan,
} from "./manHead.ts";

const readMan = async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const f: Uint8Array = fs.readFileSync("public/img/heads/man.bin");
	return parseMan(
		f.buffer.slice(f.byteOffset, f.byteOffset + f.byteLength) as ArrayBuffer,
	);
};

// A face as faces.js might draw it, and others of it.
const face = (own: Partial<ManOn> = {}): ManOn => ({
	crown: 105,
	chin: 505,
	nose: 385,
	mouth: { x: 0, y: 440, half: 45, tilt: 0, bow: 0 },
	eyes: [-1, 1].map((s) => ({
		inner: [s * 32, 300] as const,
		outer: [s * 82, 298] as const,
		up: 11,
		low: 8,
	})),
	half: () => 150,
	...own,
});

describe("a real man's face under each player's own", () => {
	test("the sculpt reads back whole", async () => {
		const man = await readMan();
		expect(man.z.length).toBe(man.rows * man.n);
		for (const f of [
			man.z,
			man.shade,
			man.lip,
			man.edge,
			man.side,
			man.back.z,
		]) {
			expect(f.every((v) => Number.isFinite(v))).toBe(true);
		}
		expect(Math.max(...man.shade)).toBeLessThanOrEqual(1);
	});

	test("his eyes in under his brow, his lips and his chin out - wherever they are drawn", async () => {
		const man = await readMan();
		for (const own of [
			{},
			{ mouth: { x: 0, y: 420, half: 60, tilt: 0, bow: 0 }, nose: 370 },
			{ chin: 480, mouth: { x: 0, y: 430, half: 35, tilt: 0, bow: 0 } },
		]) {
			const on = face(own);
			const at = manOn(man, on).at;
			// (His brow over the inside of his eye; the corner of it itself.)
			expect(at(40, 262).z - at(34, 300).z).toBeGreaterThan(4 * MAN_MM);
			// (Lips where his mouth is, none on his cheek or his chin.)
			const { y } = on.mouth;
			expect(Math.max(at(0, y - 8).lip, at(0, y + 10).lip)).toBeGreaterThan(
				0.8,
			);
			expect(at(on.mouth.half + 25, y).lip).toBeLessThan(0.05);
			expect(at(0, on.chin - 12).lip).toBeLessThan(0.05);
			// (In the shade of his nose just under it, more than his chin is.)
			expect(at(6, on.nose + 6).shade).toBeGreaterThan(
				at(6, on.chin - 25).shade + 0.1,
			);
			// (The fold under his lips in from them, his chin out again.)
			const under = y + (on.chin - y) * 0.42;
			expect(at(0, y + 10).z).toBeGreaterThan(at(0, under).z);
		}
	});

	test("the same either side of him, no steps in it", async () => {
		const at = manOn(await readMan(), face()).at;
		for (let y = 130; y < 500; y += 7) {
			for (let x = 2; x < 120; x += 6) {
				expect(at(x, y).z).toBeCloseTo(at(-x, y).z, 3);
				expect(Math.abs(at(x + 1, y).z - at(x, y).z)).toBeLessThan(6);
				expect(Math.abs(at(x, y + 1).z - at(x, y).z)).toBeLessThan(6);
			}
		}
	});
});

// A faces.js head's outline (its first path): how far out it is at a height,
// its crown and its chin.
const outlineOf = (svg: string) => {
	const d = /\sd="([^"]+)"/.exec(svg)![1]!;
	const at: [number, number][] = [];
	let x = 0;
	let y = 0;
	let c2: [number, number] | undefined;
	for (const [, op, rest] of d.matchAll(/([A-Za-z])([^A-Za-z]*)/g)) {
		const v = [...rest!.matchAll(/-?(?:\d*\.\d+|\d+)/g)].map((m) =>
			Number(m[0]),
		);
		const rel = op === op!.toLowerCase();
		const O = op!.toUpperCase();
		if (O === "Z") {
			continue;
		}
		const takes = { M: 2, L: 2, H: 1, V: 1, C: 6, S: 4 }[O]!;
		for (let i = 0; i < v.length; i += takes) {
			const n = v.slice(i, i + takes);
			const p = (k: number): [number, number] => [
				n[k]! + (rel ? x : 0),
				n[k + 1]! + (rel ? y : 0),
			];
			const from: [number, number] = [x, y];
			let a: [number, number] = from;
			let b: [number, number];
			let to: [number, number];
			if (O === "H" || O === "V") {
				to =
					O === "H" ? [n[0]! + (rel ? x : 0), y] : [x, n[0]! + (rel ? y : 0)];
				b = to;
				c2 = undefined;
			} else if (O === "C") {
				a = p(0);
				b = p(2);
				to = p(4);
				c2 = b;
			} else if (O === "S") {
				a = c2 ? [2 * x - c2[0], 2 * y - c2[1]] : from;
				b = p(0);
				to = p(2);
				c2 = b;
			} else {
				to = p(0);
				b = to;
				c2 = undefined;
			}
			if (O === "M" && i === 0) {
				at.push(to);
			} else {
				for (let k = 1; k <= 40; k++) {
					const t = k / 40;
					const w = [
						(1 - t) ** 3,
						3 * t * (1 - t) ** 2,
						3 * t * t * (1 - t),
						t ** 3,
					];
					at.push([
						w[0]! * from[0] + w[1]! * a[0] + w[2]! * b[0] + w[3]! * to[0],
						w[0]! * from[1] + w[1]! * a[1] + w[2]! * b[1] + w[3]! * to[1],
					]);
				}
			}
			[x, y] = to;
		}
	}
	at.push(at[0]!);
	return {
		crown: Math.min(...at.map((q) => q[1])),
		chin: Math.max(...at.map((q) => q[1])),
		half: (v: number) => {
			let far = 1;
			for (let i = 1; i < at.length; i++) {
				const [x0, y0] = at[i - 1]!;
				const [x1, y1] = at[i]!;
				if (y0 !== y1 && (y0 - v) * (y1 - v) <= 0) {
					far = Math.max(
						far,
						Math.abs(x0 + ((x1 - x0) * (v - y0)) / (y1 - y0) - 200),
					);
				}
			}
			return far;
		},
	};
};

// EVERY faces.js HEAD A MAN'S (Alex, 12-22: "too monkey/baboon like"; "use
// genuine human biology"): his face laid out and shaped within what men
// measure - Farkas's anthropometry of the face, ANSUR II's of the head,
// Legan and Burstone's of lips and chin - whatever faces.js draws.
describe("every faces.js head measured as a man's is", () => {
	const measured = async (svg: string, fat: number) => {
		const man = await readMan();
		const o = outlineOf(svg);
		const half = (y: number) => Math.max(1, o.half(y) * (0.8 + 0.2 * fat));
		const nose = 385;
		const drawn = 440;
		const laid = laidOn(man, {
			crown: o.crown,
			chin: o.chin,
			nose,
			mouth: drawn,
			half,
		});
		const where = (is: (v: number) => boolean, from: number, to: number) => {
			let a = from;
			let b = to;
			for (let i = 0; i < 40; i++) {
				const mid = (a + b) / 2;
				if (is(mid)) {
					b = mid;
				} else {
					a = mid;
				}
			}
			return b;
		};
		const mouth = where((v) => laid.y(v) >= drawn, nose, o.chin);
		const out = (v: number) =>
			where((x) => laid.x(x, v) >= half(laid.y(v)), 0, 300);
		const on = manOn(
			man,
			face({
				crown: o.crown,
				chin: o.chin,
				nose,
				mouth: { x: 0, y: mouth, half: 45, tilt: 0, bow: 0 },
				half: out,
			}),
		);
		const mm = (v: number) => (v * 230) / (o.chin - o.crown);
		const at = (part: number) => o.crown + (o.chin - o.crown) * part;
		return { man, o, on, nose, mouth, out, mm, at };
	};
	const heads = Object.entries(svgs.head).flatMap(([id, svg]) =>
		[0, 1].map((fat) => [id, fat, svg] as const),
	);

	test.each(heads)("%s, fat %d", async (_, fat, svg) => {
		const { o, on, nose, mouth, out, mm, at } = await measured(svg, fat);
		// (His mouth a third of the way from his nose to his chin - not a long
		// ape's lip over a short chin.)
		const lip = (mouth - nose) / (o.chin - nose);
		expect(lip).toBeGreaterThan(0.27);
		expect(lip).toBeLessThan(0.38);
		// (His skull wider than his face at his mouth, and as wide as a
		// man's.)
		expect(out(at(0.3)) / out(mouth)).toBeGreaterThan(1.05);
		expect(mm(out(at(0.3)) * 2)).toBeGreaterThan(130);
		expect(mm(out(at(0.3)) * 2)).toBeLessThan(175);
		// (His lips no more than 6 mm out past the line from the foot of his
		// nose to his chin.)
		let chin = -Infinity;
		let chinAt = 0;
		for (let y = mouth + (o.chin - mouth) * 0.45; y < o.chin - 8; y++) {
			if (on.at(0, y).z > chin) {
				chin = on.at(0, y).z;
				chinAt = y;
			}
		}
		const foot = on.at(0, nose + 5).z;
		let lips = -Infinity;
		for (let y = nose + 15; y < mouth + 25; y++) {
			const line =
				foot + ((chin - foot) * (y - nose - 5)) / (chinAt - nose - 5);
			lips = Math.max(lips, on.at(0, y).z - line);
		}
		expect(lips / MAN_MM).toBeGreaterThan(0);
		expect(lips / MAN_MM).toBeLessThan(6);
		// (His chin under his brow, not falling back from it.)
		let brow = -Infinity;
		for (let y = 230; y < 290; y++) {
			brow = Math.max(brow, on.at(0, y).z);
		}
		expect(Math.abs(chin - brow) / MAN_MM).toBeLessThan(8);
		// (His head as long as a man's, 180 to 220 mm; the nape of his neck
		// well behind his ears, down at his mouth.)
		let back = Infinity;
		for (let y = o.crown + 40; y < nose; y++) {
			back = Math.min(back, on.behind(0, y));
		}
		expect((brow - back) / MAN_MM).toBeGreaterThan(180);
		expect((brow - back) / MAN_MM).toBeLessThan(220);
		const nape = -on.behind(0, at(0.78)) / MAN_MM;
		expect(nape).toBeGreaterThan(45);
		expect(nape).toBeLessThan(90);
	});

	// (Alex, 12-23: "the chin caves in far too much rather than a human face".)
	const jawOf = async (svg: string) => {
		const { out, at } = await measured(svg, 0.5);
		const cheeks = out(at(JAWS.cheek / 230));
		return JAWS.mm.map((mm) => out(at(mm / 230)) / cheeks);
	};
	test.each(Object.entries(svgs.head))(
		"%s's jaw and chin as wide as a man's",
		async (_, svg) => {
			const jaw = await jawOf(svg);
			for (const [i, mm] of JAWS.mm.entries()) {
				if (mm >= 170 && mm <= 225) {
					// (No narrower than that; drawn square, squarer.)
					const off = (jaw[i]! - JAWS.men[i]!) / JAWS.by[i]!;
					expect(off).toBeGreaterThan(-JAWS.most[0]);
					expect(off).toBeLessThan(JAWS.most[1]);
				}
			}
		},
	);

	test("jaws of their own: one man's wider than another's, as drawn", async () => {
		const i = JAWS.mm.indexOf(205);
		const wide = (await jawOf(svgs.head.head17))[i]!;
		const usual = (await jawOf(svgs.head.head9))[i]!;
		const narrow = (await jawOf(svgs.head.head2))[i]!;
		expect(wide).toBeGreaterThan(usual + 0.03);
		expect(usual).toBeGreaterThan(narrow + 0.02);
	});

	test("the usual drawn head is what JAWS has it", () => {
		const men = Object.entries(svgs.head)
			.filter(([id]) => !id.startsWith("female"))
			.map(([, svg]) => outlineOf(svg));
		for (const [i, mm] of JAWS.mm.entries()) {
			if (mm > 225) {
				continue;
			}
			let sum = 0;
			for (const o of men) {
				let far = 0;
				for (let v = o.crown; v < o.chin; v += 2) {
					far = Math.max(far, o.half(v));
				}
				sum += o.half(o.crown + (mm / 230) * (o.chin - o.crown)) / far;
			}
			expect(sum / men.length).toBeCloseTo(JAWS.drawn[i]!, 1.7);
		}
	});

	test.each(Object.entries(svgs.head))(
		"%s laid out with no folds in him: further out, further out on his drawing too",
		async (_, svg) => {
			const { man, o } = await measured(svg, 1);
			const laid = laidOn(man, {
				crown: o.crown,
				chin: o.chin,
				nose: 385,
				mouth: 440,
				half: o.half,
			});
			for (let v = o.crown + 5; v < o.chin; v += 7) {
				expect(laid.y(v + 1)).toBeGreaterThan(laid.y(v));
				for (let x = 0; x < 180; x += 3) {
					expect(laid.x(x + 3, v)).toBeGreaterThan(laid.x(x, v));
					expect(laid.x(-x, v)).toBeCloseTo(-laid.x(x, v), 6);
				}
				// (The middle of his face - his eyes, his nose - as drawn.)
				if (v > 170 && v < 420) {
					expect(laid.x(30, v)).toBe(30);
				}
			}
		},
	);
});
