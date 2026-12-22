import { describe, expect, it } from "vitest";
import {
	ByMaker,
	doneWith,
	leaveCard,
	PerGame,
	putOn,
	takeOff,
	turnOn,
	using,
	whoseTurn,
} from "./turns.ts";

const card = () => ({}) as unknown as WebGL2RenderingContext;

describe("whose turn it is", () => {
	it("is the game's that drew last on this card, or the card's own", () => {
		const gl = card();
		const other = card();
		const game = {};
		expect(whoseTurn(gl)).toBe(gl);
		turnOn(gl, game);
		expect(whoseTurn(gl)).toBe(game);
		expect(whoseTurn(other)).toBe(other);
		leaveCard(game);
		expect(whoseTurn(gl)).toBe(gl);
	});

	it("keeps each game its own", () => {
		const gl = card();
		const a = {};
		const b = {};
		const own = new PerGame<string>();
		turnOn(gl, a);
		own.set(gl, "a's");
		turnOn(gl, b);
		expect(own.get(gl)).toBeUndefined();
		own.set(gl, "b's");
		turnOn(gl, a);
		expect(own.get(gl)).toBe("a's");
	});
});

describe("what is on the card for several games", () => {
	it("goes when the last game using it leaves, and not before", () => {
		const gl = card();
		const a = {};
		const b = {};
		const gone: string[] = [];
		turnOn(gl, a);
		const both = putOn(gl, () => gone.push("both"));
		putOn(gl, () => gone.push("a's"));
		turnOn(gl, b);
		using(gl, both);
		leaveCard(a);
		expect(gone).toEqual(["a's"]);
		expect(both.gone).toBe(false);
		leaveCard(b);
		expect(gone).toEqual(["a's", "both"]);
	});

	it("goes when each is done with it", () => {
		const gl = card();
		const a = {};
		const b = {};
		let gone = 0;
		turnOn(gl, a);
		const on = putOn(gl, () => {
			gone += 1;
		});
		turnOn(gl, b);
		using(gl, on);
		doneWith(gl, on);
		expect(gone).toBe(0);
		turnOn(gl, a);
		doneWith(gl, on);
		expect(gone).toBe(1);
		leaveCard(a);
		leaveCard(b);
		expect(gone).toBe(1);
	});

	it("is one for all of them, by what it is made from", () => {
		const gl = card();
		const a = {};
		const b = {};
		const pic = {};
		const pics = new ByMaker<object, number>();
		let gone = 0;
		turnOn(gl, a);
		expect(pics.get(gl, pic)).toBeUndefined();
		pics.put(gl, pic, 7, () => {
			gone += 1;
		});
		turnOn(gl, b);
		expect(pics.get(gl, pic)).toBe(7);
		leaveCard(a);
		expect(pics.look(pic)).toBe(7);
		leaveCard(b);
		expect(gone).toBe(1);
		expect(pics.has(pic)).toBe(false);
		// (Asked for by another game later: made again, not the one let go.)
		turnOn(gl, a);
		expect(pics.get(gl, pic)).toBeUndefined();
	});

	it("only looked at, is not used", () => {
		const gl = card();
		const a = {};
		const b = {};
		const pic = {};
		const pics = new ByMaker<object, number>();
		let gone = 0;
		turnOn(gl, a);
		pics.put(gl, pic, 1, () => {
			gone += 1;
		});
		turnOn(gl, b);
		pics.look(pic);
		leaveCard(a);
		expect(gone).toBe(1);
	});

	it("is taken off for all of them at once, and only once", () => {
		const gl = card();
		const a = {};
		const b = {};
		let gone = 0;
		turnOn(gl, a);
		const on = putOn(gl, () => {
			gone += 1;
		});
		turnOn(gl, b);
		using(gl, on);
		takeOff(on);
		takeOff(on);
		leaveCard(a);
		leaveCard(b);
		expect(gone).toBe(1);
	});
});
