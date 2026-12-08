import { assert, test } from "vitest";
import type { Recruit } from "../../../common/collegeTypes.ts";
import {
	cpuTakes,
	DROP_GAP,
	RELEASE_GAP,
	softmaxOdds,
	type CpuBoardView,
} from "./cpuRecruiting.ts";

// A computer school doesn't spend a scholarship on a player when a better
// one it's likely to land still needs it.

type P = { value: number; recruit?: Recruit; name: string };

const player = (name: string, value: number, committed?: number): P => ({
	name,
	value,
	recruit: { committed } as Recruit,
});

const view = (
	open: number,
	commits: P[],
	board: P[],
	land: Record<string, number>,
): CpuBoardView<P> => ({
	worth: (p) => p.value,
	land: (p) => land[p.name] ?? 0,
	openOf: () => open,
	commitsOf: () => commits,
	boardOf: () => board,
});

test("holds its last spot for a better player it's likely to land", () => {
	const star = player("star", 60);
	const filler = player("filler", 40);
	const v = view(1, [], [star, filler], { star: 0.8, filler: 0.9 });
	assert.isFalse(cpuTakes(v, filler, 1, false).ok);
	assert.isTrue(cpuTakes(v, star, 1, false).ok);
});

test("takes him once the better player is unlikely to come", () => {
	const star = player("star", 60);
	const filler = player("filler", 40);
	const v = view(1, [], [star, filler], { star: 0.15 });
	assert.isTrue(cpuTakes(v, filler, 1, false).ok);
});

test("two spots, one likely star: the other spot is his", () => {
	const star = player("star", 60);
	const filler = player("filler", 40);
	const v = view(2, [], [star, filler], { star: 0.9 });
	assert.isTrue(cpuTakes(v, filler, 1, false).ok);
});

test("a close call isn't worth an empty scholarship", () => {
	const a = player("a", 41);
	const b = player("b", 40);
	const v = view(1, [], [a, b], { a: 0.9 });
	assert.isTrue(cpuTakes(v, b, 1, false).ok);
});

test("in the last week it takes whoever's left", () => {
	const star = player("star", 60);
	const filler = player("filler", 40);
	const v = view(1, [], [star, filler], { star: 0.9 });
	assert.isTrue(cpuTakes(v, filler, 1, true).ok);
});

test("full: drops its weakest commit only for a clearly better player", () => {
	const weak = player("weak", 30, 1);
	const ok = player("ok", 45, 1);
	const better = player("better", 30 + DROP_GAP + 1);
	const close = player("close", 30 + DROP_GAP - 1);
	const v = view(2, [weak, ok], [better, close], {});
	const take = cpuTakes(v, better, 1, false);
	assert.isTrue(take.ok);
	assert.strictEqual(take.ok && take.drop, weak);
	assert.isFalse(cpuTakes(v, close, 1, false).ok);
	// Not in the last week: the player let go would have nowhere to go.
	assert.isFalse(cpuTakes(v, better, 1, true).ok);
});

test("landing odds follow interest", () => {
	const odds = softmaxOdds([
		{ sid: 1, interest: 80 },
		{ sid: 2, interest: 72 },
		{ sid: 3, interest: 60 },
	]);
	assert.closeTo(
		[...odds.values()].reduce((a, b) => a + b, 0),
		1,
		1e-9,
	);
	assert.isAbove(odds.get(1)!, 0.85);
	assert.isBelow(odds.get(3)!, 0.01);
});

test("portal, full: releases its weakest player for a big upgrade", () => {
	const bench = player("bench", 25);
	const starter = player("starter", 45);
	const transfer = player("transfer", 40);
	const v: CpuBoardView<P> = {
		...view(0, [], [transfer], {}),
		rosterOf: () => [bench, starter],
		releasesLeft: () => 1,
	};
	const take = cpuTakes(v, transfer, 1, false);
	assert.isTrue(take.ok);
	assert.strictEqual(take.ok && take.release, bench);
	// None left to release this spring, or not upgrade enough.
	assert.isFalse(
		cpuTakes({ ...v, releasesLeft: () => 0 }, transfer, 1, false).ok,
	);
	assert.isFalse(cpuTakes(v, player("meh", 25 + RELEASE_GAP - 1), 1, false).ok);
});
