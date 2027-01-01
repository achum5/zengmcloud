import { expect, test } from "vitest";
import {
	keepWhole,
	makeFollowed,
	makeKept,
	mostWords,
	PLACES,
	putMoved,
	readMoved,
	viewsOf,
} from "./follow.ts";

// (One end to the other, a frame at a time: what the other end has of it, and
// how many words it took.)
const line = () => {
	const here = makeKept();
	const there = makeKept();
	let begun = false;
	return (list: Float32Array, n = list.length) => {
		const w = viewsOf(new ArrayBuffer((mostWords(n) + 2) * 4));
		let to = 1 + n;
		if (begun) {
			to = putMoved(here, list, n, w, 1);
			expect(to - 1).toBeLessThanOrEqual(mostWords(n));
			expect(readMoved(there, w, 1, n)).toBe(to);
		} else {
			begun = true;
			w.f.set(list.subarray(0, n), 1);
			keepWhole(here, w, 1, n);
			keepWhole(there, w, 1, n);
		}
		// (Both ends the same.)
		expect(there.steps.subarray(0, n)).toEqual(here.steps.subarray(0, n));
		return { got: there.f.subarray(0, n), i: there.i, words: to - 1 };
	};
};
const furthest = (a: ArrayLike<number>, b: ArrayLike<number>) => {
	let most = 0;
	for (let i = 0; i < a.length; i++) {
		most = Math.max(most, Math.abs(a[i]! - b[i]!));
	}
	return most;
};

test("a list as it was: next to nothing sent", () => {
	const send = line();
	const list = Float32Array.from({ length: 5000 }, (_, i) => Math.sin(i) * 40);
	send(list);
	const { got, words } = send(list);
	expect(words).toBeLessThan(60);
	expect(furthest(got, list)).toBe(0);
});

test("everybody on the move: there to a hundredth of a millimeter, and never drifting off", () => {
	const send = line();
	const n = 6000;
	const at = (t: number) =>
		Float32Array.from(
			{ length: n },
			(_, i) =>
				Math.sin(i) * 30 + Math.sin(t / 9 + i) * (i % 7) * 0.3 + (i % 5) * t,
		);
	send(at(0));
	let words = 0;
	for (let t = 1; t <= 300; t++) {
		const list = at(t / 20);
		const sent = send(list);
		words += sent.words;
		expect(furthest(sent.got, list)).toBeLessThan(0.00003);
	}
	expect(words / 300).toBeLessThan(n * 0.53);
});

test("gone too far for that in a frame, a ball thrown: as they are", () => {
	const send = line();
	const list = Float32Array.from({ length: 2048 }, (_, i) => i / 100);
	send(list);
	for (let t = 0; t < 5; t++) {
		list[700]! += 3.3;
		const { got, words } = send(list);
		expect(got[700]).toBe(list[700]);
		expect(words).toBeLessThan(60);
	}
	list[700]! += 0.5;
	expect(furthest(send(list).got, list)).toBeLessThan(0.00003);
});

test("whole numbers among them: whole, however the rest move", () => {
	const send = line();
	const list = Float32Array.from({ length: 2048 }, (_, i) => i / 100);
	send(list);
	for (let t = 0; t < 40; t++) {
		for (let i = 0; i < list.length; i++) {
			list[i] =
				i % 16 === 3 ? Math.floor((t + i) / 7) % 4 : i / 100 + t * 0.031;
		}
		const { got } = send(list);
		for (let i = 3; i < list.length; i += 16) {
			expect(got[i]).toBe(list[i]! + 0);
		}
	}
});

test("numbers written in as whole ones, and none at all: as they are, to the bit", () => {
	const send = line();
	const list = Float32Array.from({ length: 2048 }, (_, i) => i / 100);
	const whole = new Int32Array(list.buffer);
	send(list);
	for (let t = 0; t < 10; t++) {
		whole[40] = 7 + (t >> 2);
		whole[900] = -1;
		list[1200] = Number.NaN;
		list[1500] = 1e35 * t;
		list[10]! += 0.4;
		const { i } = send(list);
		expect(i[40]).toBe(whole[40]);
		expect(i[900]).toBe(-1);
		expect(i[1200]).toBe(whole[1200]);
		expect(i[1500]).toBe(whole[1500]);
	}
});

test("more of it, or less, from one frame to the next", () => {
	const send = line();
	const list = Float32Array.from({ length: 9000 }, (_, i) => Math.cos(i) * 9);
	for (const n of [2000, 2600, 1500, 9000, 8999, 1500, 3000]) {
		for (let i = 0; i < list.length; i++) {
			list[i]! += 0.02;
		}
		expect(furthest(send(list, n).got, list.subarray(0, n))).toBeLessThan(
			0.00003,
		);
	}
});

test("only lists sent again and again have a place - the one longest unsent lets go of its", () => {
	const f = makeFollowed(() => true, makeKept);
	const lists = Array.from(
		{ length: PLACES + 1 },
		() => new Float32Array(2000),
	);
	expect(f.placeOf(new Float32Array(10), 10)).toBe(undefined);
	for (const [k, list] of lists.entries()) {
		expect(f.placeOf(list, 2000)).toBe(undefined);
		expect(f.placeOf(list, 2000)).toMatchObject({
			place: k % PLACES,
			begins: true,
		});
		expect(f.placeOf(list, 2000)).toMatchObject({ begins: false });
	}
	expect(f.placeOf(lists[0]!, 2000)).toMatchObject({ place: 1, begins: true });
});

test("no time to: each sent whole as any other, and from the start again after", () => {
	let on = true;
	const f = makeFollowed(() => on, makeKept);
	const list = new Float32Array(2000);
	f.placeOf(list, 2000);
	expect(f.placeOf(list, 2000)).toMatchObject({ begins: true });
	expect(f.placeOf(list, 2000)).toMatchObject({ begins: false });
	on = false;
	expect(f.placeOf(list, 2000)).toBe(undefined);
	on = true;
	expect(f.placeOf(list, 2000)).toMatchObject({ begins: true });
	expect(f.placeOf(list, 2000)).toMatchObject({ begins: false });
});
