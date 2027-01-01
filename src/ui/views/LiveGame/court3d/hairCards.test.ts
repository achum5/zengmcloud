import { describe, expect, test } from "vitest";
import {
	CARD_FILES,
	type CardsKit,
	cardPointAt,
	cardPoints,
	cardsAtlas,
	cardsBuild,
	cardsCombed,
	parseCards,
	scalpAt,
	scalpUnder,
} from "./hairCards.ts";
import { FACES, type Scalp } from "./hairMass.ts";

const kitOf = async (id: string): Promise<CardsKit> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/hair/cards/${id}.bin`);
	const kit = parseCards(new Uint8Array(buf).buffer);
	if (!kit) {
		throw new Error(`no cards for ${id}`);
	}
	return kit;
};

// A round skull, so far out every way from its middle; hair where `grows`
// says (as scalpOf's grid has it).
const N = 16;
const C = [0, -50, 0] as const;
const R = 150;
const scalpOf = (
	grows: (x: number, y: number, z: number) => number,
	// (His hair as drawn, so far off his skull.)
	drawn = 30,
) => {
	const dirs: number[] = [];
	const key = new Map<string, number>();
	const grid = FACES.map(([o, u, v]) => {
		const G = new Int32Array((N + 1) * (N + 1));
		for (let j = 0; j <= N; j++) {
			for (let i = 0; i <= N; i++) {
				const a = Math.tan(((i / N) * 2 - 1) * (Math.PI / 4));
				const b = Math.tan(((j / N) * 2 - 1) * (Math.PI / 4));
				let x = o[0] + u[0] * a + v[0] * b;
				let y = o[1] + u[1] * a + v[1] * b;
				let z = o[2] + u[2] * a + v[2] * b;
				const l = Math.hypot(x, y, z);
				x /= l;
				y /= l;
				z /= l;
				const k = `${Math.round(x * 1e5)},${Math.round(y * 1e5)},${Math.round(z * 1e5)}`;
				let id = key.get(k);
				if (id === undefined) {
					id = dirs.length / 3;
					key.set(k, id);
					dirs.push(x, y, z);
				}
				G[j * (N + 1) + i] = id;
			}
		}
		return G;
	});
	const nv = dirs.length / 3;
	const rs = new Float32Array(nv).fill(R);
	const dens = new Float32Array(nv);
	for (let p = 0; p < nv; p++) {
		dens[p] = grows(dirs[p * 3]!, dirs[p * 3 + 1]!, dirs[p * 3 + 2]!);
	}
	return {
		C,
		N,
		grid,
		rs,
		dens,
		ear: { top: 0, front: 90, back: 100, over: 0 },
		headAt: (x: number, y: number) => R - Math.hypot(x - C[0], y - C[1]),
		silAt: (x: number, y: number) => R + drawn - Math.hypot(x - C[0], y - C[1]),
	} as unknown as Scalp;
};

describe("hair cards", () => {
	test("a set for a head a few pixels across, past the groomed: half the coarsest's cards, evenly over his scalp, each twice as wide, its rows root to tip every other where no span goes far round his skull", async () => {
		const short = await kitOf("short");
		const hang = await kitOf("female1");
		for (const kit of [short, hang]) {
			const far = kit.lods.at(-1)!;
			const last = kit.lods.at(-2)!;
			// (About half: kept as evenly as they lie, a crossed lock's two
			// cards together.)
			expect(far.cards).toBeGreaterThanOrEqual(Math.floor(last.cards / 2));
			expect(far.cards).toBeLessThanOrEqual(Math.ceil(last.cards * 0.55));
			expect(far.across).toBe(last.across);
			// (Twice as far apart across it as the coarsest's, at its root -
			// round his skull - on average.)
			const apart = (L: typeof far) => {
				let sum = 0;
				for (let c = 0; c < L.cards; c++) {
					const o = c * L.rows * L.across * 7;
					const q = o + (L.across - 1) * 7;
					sum += Math.hypot(
						L.pts[o]! - L.pts[q]!,
						L.pts[o + 1]! - L.pts[q + 1]!,
						L.pts[o + 2]! - L.pts[q + 2]!,
					);
				}
				return sum / L.cards;
			};
			const wider = apart(far) / apart(last);
			expect(wider).toBeGreaterThan(1.7);
			expect(wider).toBeLessThan(2.2);
		}
		expect(short.lods.at(-1)!.rows).toBe(2);
		expect(hang.lods.at(-1)!.rows).toBeLessThan(hang.lods.at(-2)!.rows);
	});
	test("halved evenly over his scalp: no part of it left bare that the coarsest covered", async () => {
		const kit = await kitOf("short");
		const far = kit.lods.at(-1)!;
		const last = kit.lods.at(-2)!;
		// (Each of the coarsest's roots has a kept card's root near it - no
		// further than twice how far apart the coarsest's lie.)
		const roots = (L: typeof far) =>
			Array.from({ length: L.cards }, (_, c) => {
				const o = (c * L.rows * L.across + Math.floor(L.across / 2)) * 7;
				return [L.pts[o]!, L.pts[o + 1]!, L.pts[o + 2]!] as const;
			});
		const near = (p: readonly number[], set: (readonly number[])[]) =>
			Math.min(
				...set.map((q) =>
					Math.acos(
						Math.max(
							-1,
							Math.min(1, p[0]! * q[0]! + p[1]! * q[1]! + p[2]! * q[2]!),
						),
					),
				),
			);
		const all = roots(last);
		const kept = roots(far);
		const gaps = all
			.map((p, i) => near(p, [...all.slice(0, i), ...all.slice(i + 1)]))
			.sort((a, b) => a - b);
		const gap = gaps[gaps.length >> 1]!;
		const worst = Math.max(...all.map((p) => near(p, kept)));
		expect(worst).toBeLessThan(gap * 4);
	});
	test("cards side by side, one deep (cornrows), keep every card far off: halved, they leave stripes of his skin", async () => {
		const kit = await kitOf("cornrows");
		// (No set past the groomed: his coarsest, as far off as any.)
		expect(kit.lods.length).toBe(3);
	});
	test("no span of a card sinks under his skull: each as far off it in the middle as at its ends", async () => {
		const kit = await kitOf("cornrows");
		const s = scalpOf(() => 1);
		const cards = cardsBuild(s, kit, "cornrows", false);
		const L = kit.lods.at(-1)!;
		const P = cards.lods.at(-1)!.points;
		const n = cardPoints(P);
		const per = L.rows * L.across;
		let worst = Infinity;
		for (let k = 0; k + 1 < n; k++) {
			// (Root to tip, down the middle of each card.)
			if ((k % per) + L.across >= per) {
				continue;
			}
			const a = cardPointAt(P, k);
			const b = cardPointAt(P, k + L.across);
			const out = (x: number, y: number, z: number) =>
				Math.hypot(x - C[0], y - C[1], z - C[2]);
			const ends = Math.min(out(a.x, a.y, a.z), out(b.x, b.y, b.z)) - R;
			const middle = out((a.x + b.x) / 2, (a.y + b.y) / 2, (a.z + b.z) / 2) - R;
			worst = Math.min(worst, middle);
			// (Its middle at least half as far off him as its ends: before,
			// a long span's sank through him.)
			expect(middle).toBeGreaterThan(ends * 0.5);
		}
		expect(worst).toBeGreaterThan(0);
	});
	test("every groomed cut's file reads back whole", async () => {
		for (const id of Object.keys(CARD_FILES)) {
			const kit = await kitOf(id);
			expect(kit.lods.length).toBeGreaterThanOrEqual(2);
			// (Finest first, fewer faces each further off.)
			const faces = (L: CardsKit["lods"][number]) =>
				L.cards * (L.rows - 1) * (L.across - 1);
			for (let l = 1; l < kit.lods.length; l++) {
				expect(faces(kit.lods[l]!)).toBeLessThan(faces(kit.lods[l - 1]!));
			}
			for (const L of kit.lods) {
				const n = L.cards * L.rows * L.across;
				expect(L.pts.length).toBe(n * 7);
				// (Counted: millions of points in all, too many to expect each of.)
				const off = { way: 0, inHim: 0, tall: 0, share: 0 };
				for (let i = 0; i < n; i++) {
					const o = i * 7;
					const d = Math.hypot(L.pts[o]!, L.pts[o + 1]!, L.pts[o + 2]!);
					if (!(Math.abs(d - 1) < 0.005)) {
						off.way += 1;
					}
					// (Off his skull, never in it; the cut no taller than a
					// high top - but long hair hanging down to his back.)
					const up = L.pts[o + 3]!;
					if (!(up >= 0)) {
						off.inHim += 1;
					}
					if (!(up < (L.pts[o + 6]! > 1.15 ? 1000 : 120))) {
						off.tall += 1;
					}
					for (const u of [L.pts[o + 4]!, L.pts[o + 5]!]) {
						if (!(u >= 0 && u <= 1)) {
							off.share += 1;
						}
					}
				}
				expect(off, id).toEqual({ way: 0, inHim: 0, tall: 0, share: 0 });
			}
		}
	}, 60000);

	test("long cuts hang down past his chin, their ends at different lengths", async () => {
		const low: Record<string, number> = {};
		for (const [id, f] of Object.entries(CARD_FILES)) {
			if (!f.hang) {
				continue;
			}
			const L = (await kitOf(id)).lods[0]!;
			let hanging = 0;
			let most = -1;
			for (let o = 0; o < L.pts.length; o += 7) {
				if (L.pts[o + 6]! > 1.15) {
					hanging += 1;
					most = Math.max(most, L.pts[o + 1]!);
				}
			}
			expect(hanging, id).toBeGreaterThan(100);
			// (Pointing down from the middle of his skull: below his head.)
			expect(most, id).toBeGreaterThan(0.6);
			low[id] = most;
		}
		// A bob to the jaw is not hair down the back.
		expect(low.female6!).toBeLessThan(low.female7!);
	});

	test("short cuts share one picture of short hair, straight and coiled", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		for (const id of ["short", "short3", "crop-fade", "short-bald"]) {
			expect(cardsAtlas(id)).toEqual({ name: "short", both: true });
		}
		expect(cardsAtlas("curly")).toEqual({ name: "curly", both: false });
		for (let k = 0; k < 6; k++) {
			expect(fs.existsSync(`public/img/hair/cards/short.${k}.png`)).toBe(true);
		}
		// (Its cards on the straight half of it: the coiled half is the
		// game's to take.)
		const kit = await kitOf("short");
		expect(kit.tiles).toBe(8);
		for (const L of kit.lods) {
			for (let i = 0; i < L.cards * L.rows * L.across; i++) {
				expect(L.pts[i * 7 + 4]!).toBeLessThanOrEqual(0.5 + 1e-3);
			}
		}
	});

	test("combed cuts lie past their hairline, fading out there", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		for (const id of ["parted", "middle-part", "hair", "shaggy2"]) {
			expect(cardsCombed(id)).toBe(true);
			expect(cardsAtlas(id)).toEqual({ name: "lock", both: false });
		}
		expect(cardsCombed("crop")).toBe(false);
		for (let k = 0; k < 6; k++) {
			expect(fs.existsSync(`public/img/hair/cards/lock.${k}.png`)).toBe(true);
		}
		// (Hair over the top of his head only: its cards rooted there, some
		// going on down past it - not cut off where it stops growing, each
		// point as much as grows under it, for the picture to fade.)
		const kit = await kitOf("parted");
		const s = scalpOf((_x, y) => (y < -0.45 ? 1 : 0));
		const P = cardsBuild(s, kit, "parted", false).lods[0]!.points;
		let past = 0;
		for (let i = 0; i < cardPoints(P); i++) {
			const p = cardPointAt(P, i);
			if (
				(p.y - C[1]) / Math.hypot(p.x - C[0], p.y - C[1], p.z - C[2]) >
				-0.3
			) {
				past++;
				expect(p.dens).toBeLessThan(0.5);
			}
		}
		expect(past).toBeGreaterThan(0);
	});

	test("combed hair lies on hair, close to: a sheet of it under its locks", async () => {
		const kit = await kitOf("parted");
		const s = scalpOf(() => 1);
		const { lods } = cardsBuild(s, kit, "parted", false);
		// (Its locks' own triangles, as the cut has them.)
		const own = kit.lods.map(
			(l) => l.cards * (l.rows - 1) * (l.across - 1) * 2,
		);
		const body = lods.map((l, i) => l.idx.length / 3 - own[i]!);
		expect(body[0]).toBeGreaterThan(200);
		expect(body[0]! / own[0]!).toBeLessThan(0.15);
		// (None of it far off: nothing more to draw.)
		expect(body.at(-1)).toBeLessThanOrEqual(0);
		// The sheet, off his scalp as his locks are, all over the top of him.
		const P = lods[0]!.points;
		const all = cardPoints(P);
		const sheet = lods[0]!.idx.subarray(-3 * body[0]!);
		for (const i of new Set(sheet)) {
			expect(i).toBeLessThan(all);
			const p = cardPointAt(P, i);
			const r = Math.hypot(p.x - C[0], p.y - C[1], p.z - C[2]);
			if ((p.y - C[1]) / r < -0.7) {
				expect(r).toBeGreaterThan(R + 2);
				expect(r).toBeLessThan(R + 80);
			}
		}
	});

	test("a short cut thins and shortens down a fade", async () => {
		const kit = await kitOf("crop-fade");
		// (All of it on top, less and less down the sides to none.)
		const s = scalpOf((_x, y) => Math.max(0, Math.min(1, -y * 2.5)));
		const P = cardsBuild(s, kit, "crop-fade", false).lods[0]!.points;
		let thick = 0;
		let thin = 0;
		let nThick = 0;
		let nThin = 0;
		for (let i = 0; i < cardPoints(P); i++) {
			const p = cardPointAt(P, i);
			const r = Math.hypot(p.x - C[0], p.y - C[1], p.z - C[2]);
			const d = p.dens;
			if (d > 0.95) {
				thick += r - R;
				nThick++;
			} else if (d < 0.4) {
				thin += r - R;
				nThin++;
			}
		}
		expect(nThin).toBeGreaterThan(0);
		expect(thin / nThin).toBeLessThan((thick / nThick) * 0.6);
	});

	test("his skull any way out, between its points", () => {
		const s = scalpOf((x, y) => (y < 0 ? 1 : 0));
		for (const [x, y, z] of [
			[0, -1, 0],
			[0.3, -0.5, 0.81],
			[-0.7, 0.1, 0.7],
		] as const) {
			const l = Math.hypot(x, y, z);
			const [r, d] = scalpAt(s, x / l, y / l, z / l);
			expect(r).toBeCloseTo(R, 3);
			expect(d).toBe(y < 0 ? 1 : d);
		}
	});

	test("laid on his own skull, only where his hair grows", async () => {
		const kit = await kitOf("curly");
		// (Hair over the top of him only, none below the middle of his skull.)
		const s = scalpOf((_x, y) => (y < -0.2 ? 1 : 0));
		const cards = cardsBuild(s, kit, "curly", false);
		const P = cards.lods[0]!.points;
		expect(P.length).toBeGreaterThan(0);
		for (let i = 0; i < cardPoints(P); i++) {
			const p = cardPointAt(P, i);
			const x = p.x - C[0];
			const y = p.y - C[1];
			const z = p.z - C[2];
			const r = Math.hypot(x, y, z);
			// (Off his skull - never in it - no further than it is cut.)
			expect(r).toBeGreaterThan(R - 0.5);
			expect(r).toBeLessThan(R + 60);
			// (None down over where none grows - a little past its edge at
			// most, its cards' widths.)
			expect(y / r).toBeLessThan(0);
		}
		// (None at all on a bald man.)
		const bald = cardsBuild(
			scalpOf(() => 0),
			kit,
			"curly",
			false,
		);
		expect(bald.lods[0]!.points.length).toBe(0);
	});

	test("as tall and as wide as his hair is drawn", async () => {
		const kit = await kitOf("curly");
		const far = (drawn: number) => {
			const P = cardsBuild(
				scalpOf(() => 1, drawn),
				kit,
				"curly",
				false,
			).lods[0]!.points;
			let most = 0;
			for (let i = 0; i < cardPoints(P); i++) {
				const p = cardPointAt(P, i);
				if (p.y < C[1]) {
					most = Math.max(most, Math.hypot(p.x - C[0], p.y - C[1]) - R);
				}
			}
			return most;
		};
		expect(far(30)).toBeGreaterThan(22);
		expect(far(30)).toBeLessThan(42);
		expect(far(45)).toBeGreaterThan(far(30) + 8);
		// (Never none of it.)
		expect(far(0)).toBeGreaterThan(5);
	});

	test("mirrored as his drawing is", async () => {
		const kit = await kitOf("curly");
		const s = scalpOf(() => 1);
		const a = cardsBuild(s, kit, "curly", false).lods[2]!.points;
		const b = cardsBuild(s, kit, "curly", true).lods[2]!.points;
		expect(b.length).toBe(a.length);
		for (let i = 0; i < cardPoints(a); i++) {
			const p = cardPointAt(a, i);
			const q = cardPointAt(b, i);
			expect(q.x).toBeCloseTo(-p.x, 3);
			expect(q.y).toBeCloseTo(p.y, 3);
			expect(q.z).toBeCloseTo(p.z, 3);
		}
	});

	test("packed as the card reads them: each point as built in full", async () => {
		const kit = await kitOf("short-fade");
		const s = scalpOf((_x, y) => Math.max(0, Math.min(1, -y * 2.5)));
		const P = cardsBuild(s, kit, "short-fade", false).lods[1]!.points;
		expect(P.byteLength % 32).toBe(0);
		const U = new Uint32Array(P.buffer, P.byteOffset, P.byteLength / 4);
		const way = (w: number) =>
			[0, 10, 20].map((sh) => {
				const t = (w >>> sh) & 0x3ff;
				return Math.max(-1, (t >= 512 ? t - 1024 : t) / 511);
			});
		for (let i = 0; i < cardPoints(P); i++) {
			const p = cardPointAt(P, i);
			// (Its ways each of length 1, to a tenth of a degree.)
			for (const k of [3, 4, 5]) {
				const [x, y, z] = way(U[i * 8 + k]!);
				expect(Math.hypot(x!, y!, z!)).toBeCloseTo(1, 2);
			}
			// (Out of him the way it is from the middle of his skull.)
			const [ox, oy, oz] = way(U[i * 8 + 5]!);
			const r = Math.hypot(p.x - C[0], p.y - C[1], p.z - C[2]);
			expect(
				ox! * ((p.x - C[0]) / r) +
					oy! * ((p.y - C[1]) / r) +
					oz! * ((p.z - C[2]) / r),
			).toBeCloseTo(1, 2);
			expect(p.u).toBeGreaterThanOrEqual(0);
			expect(p.dens).toBeGreaterThanOrEqual(0);
			expect(p.dens).toBeLessThanOrEqual(1 + 1e-3);
		}
	});
});

test("only hair that hangs is lit as hanging: a short cut's cards end on him", async () => {
	// (The ends of short hair, groomed a little past the end of it, were in
	// the shade long hair's inside is in: dark flakes all over - 2026-12-22.)
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	for (const id of ["short-fade", "crop", "crop-fade"]) {
		const buf: Uint8Array = fs.readFileSync(`public/img/hair/cards/${id}.bin`);
		const most = (hangs: boolean) => {
			let out = 0;
			for (const l of parseCards(new Uint8Array(buf).buffer, hangs)!.lods) {
				for (let i = 6; i < l.pts.length; i += 7) {
					out = Math.max(out, l.pts[i]!);
				}
			}
			return out;
		};
		expect(most(true), id).toBeGreaterThan(1);
		expect(most(false), id).toBeLessThanOrEqual(1);
	}
});

test("his scalp as light as his hair where his hair covers him all over; dark between curls", () => {
	for (const color of [
		[0.1, 0.08, 0.06],
		[0.8, 0.65, 0.35],
	] as const) {
		for (const id of ["short-fade", "crop", "spike2", "afro"]) {
			expect(scalpUnder(id, color), id).toBeGreaterThan(0.9);
		}
		for (const id of ["curlyFade2", "cornrows"]) {
			expect(scalpUnder(id, color), id).toBeLessThan(0.8);
		}
	}
});
