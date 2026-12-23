// The nets as the game runs them give what they gave where they were fitted
// (Python, the same float16 weights, on real held-out states).
import { beforeAll, describe, expect, test } from "vitest";
import {
	formLogits,
	moverLogits,
	moverLogitsMany,
	moverRoom,
	type Nets,
	parseNets,
	plannerApply,
	plannerWhere,
} from "./nets.ts";
import fx from "./nets.fixture.json" with { type: "json" };

// (The blob as the game fetches it.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
const loadNets = async (simd?: boolean): Promise<Nets> => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	return parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
		simd === undefined ? {} : { simd },
	);
};
let N: Nets;
let plain: Nets;
beforeAll(async () => {
	N = await loadNets();
	plain = await loadNets(false);
});
const f32 = (a: number[] | number[][]) => new Float32Array(a.flat());
// (The offense's own numbers for the net - systems.ts - in the cases with a
// team; the others go without.)
const teamOf = (c: object): number[] | undefined =>
	(c as { team?: number[] }).team;
const worst = (a: ArrayLike<number>, b: number[]) => {
	let w = 0;
	for (let k = 0; k < b.length; k++) {
		w = Math.max(w, Math.abs(a[k]! - b[k]!));
	}
	return w;
};

describe("learned nets", () => {
	test("weights load", () => {
		expect(N.nVocab).toBe(1024);
		expect(N.mover.out.nout).toBe(1024);
		expect(N.settings.lags.length).toBe(10);
	});
	test("mover", () => {
		for (const c of fx.mover) {
			const lg = moverLogits(N, f32(c.me), f32(c.ent), c.same);
			expect(worst(lg, c.logits)).toBeLessThan(2e-3);
		}
	});
	test("planner", () => {
		for (const c of fx.planner) {
			const { pick, dt, m } = plannerApply(
				N,
				f32(c.ctx),
				f32(c.per),
				N.planner,
				teamOf(c),
			);
			expect(worst(pick, c.pick)).toBeLessThan(2e-3);
			expect(worst(dt[0]!, c.dt[0]!)).toBeLessThan(2e-3);
			const w = plannerWhere(N, m[c.locMate]!, c.locDt);
			expect(worst(w.lw, c.locW)).toBeLessThan(2e-3);
			expect(worst(w.mu, c.locMu.flat())).toBeLessThan(2e-3);
			expect(worst(w.ls, c.locLs.flat())).toBeLessThan(2e-3);
		}
	});
	test("screen plan", () => {
		const cases = (fx as { screens?: typeof fx.planner }).screens ?? [];
		expect(cases.length > 0).toBe(N.screens !== undefined);
		for (const c of cases) {
			const P = N.screens!;
			const { pick, dt, m } = plannerApply(N, f32(c.ctx), f32(c.per), P);
			expect(worst(pick, c.pick)).toBeLessThan(2e-3);
			expect(worst(dt[0]!, c.dt[0]!)).toBeLessThan(2e-3);
			const w = plannerWhere(N, m[c.locMate]!, c.locDt, P);
			expect(worst(w.lw, c.locW)).toBeLessThan(2e-3);
			expect(worst(w.mu, c.locMu.flat())).toBeLessThan(2e-3);
			expect(worst(w.ls, c.locLs.flat())).toBeLessThan(2e-3);
		}
	});
	// (The same bits with the SIMD kernel as without: every device stages the
	// same game - see sameMath.ts.)
	test("SIMD and plain sums agree to the bit", () => {
		expect(N.mover.out.k).toBeDefined();
		expect(plain.mover.out.k).toBeUndefined();
		for (const c of fx.mover) {
			const a = moverLogits(N, f32(c.me), f32(c.ent), c.same);
			const b = moverLogits(plain, f32(c.me), f32(c.ent), c.same);
			expect(Array.from(a)).toEqual(Array.from(b));
		}
		for (const c of fx.formation) {
			const args = [
				f32(c.ctx),
				f32(c.per),
				f32(c.pos0),
				f32(c.vel0),
				c.dt,
				f32(c.endk),
				c.placed,
				c.j,
				c.pre,
				teamOf(c),
			] as const;
			expect(Array.from(formLogits(N, ...args))).toEqual(
				Array.from(formLogits(plain, ...args)),
			);
		}
		for (const c of fx.planner) {
			const tm = teamOf(c);
			const a = plannerApply(N, f32(c.ctx), f32(c.per), N.planner, tm);
			const b = plannerApply(plain, f32(c.ctx), f32(c.per), plain.planner, tm);
			expect(Array.from(a.pick)).toEqual(Array.from(b.pick));
			expect(Array.from(plannerWhere(N, a.m[1]!, 2.3).mu)).toEqual(
				Array.from(plannerWhere(plain, b.m[1]!, 2.3).mu),
			);
		}
	});
	// (The movers of one tenth all at once give what each gives alone, to the
	// bit - and what they gave is not written over by the next net asked.)
	test("movers at once = one by one", () => {
		for (const nets of [N, plain]) {
			const { rows, row, own } = moverRoom(nets);
			for (const men of [1, 4, 10]) {
				const seen = Array.from(
					{ length: men },
					(_, q) => fx.mover[(q + men) % fx.mover.length]!,
				);
				for (const [q, c] of seen.entries()) {
					const ent = f32(c.ent);
					rows.set(f32(c.me), q * row);
					rows.set(ent, q * row + own);
					rows.set(f32(c.same), q * row + own + ent.length);
				}
				const many = moverLogitsMany(nets, men);
				for (const [q, c] of seen.entries()) {
					const alone = moverLogits(nets, f32(c.me), f32(c.ent), c.same);
					expect(Array.from(many[q]!)).toEqual(Array.from(alone));
				}
			}
		}
	});
	test("formation", () => {
		for (const c of fx.formation) {
			const lg = formLogits(
				N,
				f32(c.ctx),
				f32(c.per),
				f32(c.pos0),
				f32(c.vel0),
				c.dt,
				f32(c.endk),
				c.placed,
				c.j,
				c.pre,
				teamOf(c),
			);
			expect(worst(lg, c.logits)).toBeLessThan(2e-3);
		}
	});
});
