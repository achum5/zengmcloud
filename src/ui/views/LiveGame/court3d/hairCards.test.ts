import { describe, expect, test } from "vitest";
import {
	CARD_FILES,
	CARD_POINT,
	type CardsKit,
	cardsAtlas,
	cardsBuild,
	parseCards,
	scalpAt,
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
const scalpOf = (grows: (x: number, y: number, z: number) => number) => {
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
	} as unknown as Scalp;
};

describe("hair cards", () => {
	test("every groomed cut's file reads back whole", async () => {
		for (const id of Object.keys(CARD_FILES)) {
			const kit = await kitOf(id);
			expect(kit.lods.length).toBeGreaterThanOrEqual(2);
			// (Finest first, fewer cards each further off.)
			for (let l = 1; l < kit.lods.length; l++) {
				expect(kit.lods[l]!.cards).toBeLessThan(kit.lods[l - 1]!.cards);
			}
			for (const L of kit.lods) {
				const n = L.cards * L.rows * L.across;
				expect(L.pts.length).toBe(n * 7);
				for (let i = 0; i < n; i++) {
					const o = i * 7;
					const d = Math.hypot(L.pts[o]!, L.pts[o + 1]!, L.pts[o + 2]!);
					expect(d).toBeCloseTo(1, 2);
					// (Off his skull, never in it; the cut no taller than an
					// afro.)
					expect(L.pts[o + 3]!).toBeGreaterThanOrEqual(0);
					expect(L.pts[o + 3]!).toBeLessThan(80);
					expect(L.pts[o + 4]!).toBeGreaterThanOrEqual(0);
					expect(L.pts[o + 4]!).toBeLessThanOrEqual(1);
					expect(L.pts[o + 5]!).toBeGreaterThanOrEqual(0);
					expect(L.pts[o + 5]!).toBeLessThanOrEqual(1);
				}
			}
		}
	}, 60000);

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

	test("a short cut thins and shortens down a fade", async () => {
		const kit = await kitOf("crop-fade");
		// (All of it on top, less and less down the sides to none.)
		const s = scalpOf((_x, y) => Math.max(0, Math.min(1, -y * 2.5)));
		const P = cardsBuild(s, kit, "crop-fade", false).lods[0]!.points;
		let thick = 0;
		let thin = 0;
		let nThick = 0;
		let nThin = 0;
		for (let o = 0; o < P.length; o += CARD_POINT) {
			const r = Math.hypot(P[o]! - C[0], P[o + 1]! - C[1], P[o + 2]! - C[2]);
			const d = P[o + 12]!;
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
		for (let o = 0; o < P.length; o += CARD_POINT) {
			const x = P[o]! - C[0];
			const y = P[o + 1]! - C[1];
			const z = P[o + 2]! - C[2];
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

	test("mirrored as his drawing is", async () => {
		const kit = await kitOf("curly");
		const s = scalpOf(() => 1);
		const a = cardsBuild(s, kit, "curly", false).lods[2]!.points;
		const b = cardsBuild(s, kit, "curly", true).lods[2]!.points;
		expect(b.length).toBe(a.length);
		for (let o = 0; o < a.length; o += CARD_POINT) {
			expect(b[o]!).toBeCloseTo(-a[o]!, 3);
			expect(b[o + 1]!).toBeCloseTo(a[o + 1]!, 3);
			expect(b[o + 2]!).toBeCloseTo(a[o + 2]!, 3);
		}
	});
});
