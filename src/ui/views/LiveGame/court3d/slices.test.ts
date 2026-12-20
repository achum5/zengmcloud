import { describe, expect, test } from "vitest";
import { sliced } from "./slices.ts";

const turns = async (n: number) => {
	for (let i = 0; i < n; i++) {
		await new Promise((resolve) => setTimeout(resolve, 0));
	}
};

// A painting of `n` steps, each `ms` long.
const steps = (n: number, ms: number, made = "done") => {
	const log = { begun: 0, steps: 0 };
	const make = function* () {
		log.begun += 1;
		for (let i = 0; i < n; i++) {
			const until = performance.now() + ms;
			while (performance.now() < until) {
				// (Busy, as painting is.)
			}
			log.steps += 1;
			yield;
		}
		return made;
	};
	return { log, make };
};

describe("sliced", () => {
	test("painted between frames, a little each time round, shown when done", async () => {
		const { log, make } = steps(20, 1);
		const s = sliced(make);
		expect(s.ask()).toBeUndefined();
		expect(log.steps).toBe(0);
		await turns(1);
		// (A few steps a turn, not all of them.)
		expect(log.steps).toBeGreaterThan(0);
		expect(log.steps).toBeLessThan(20);
		expect(s.made()).toBeUndefined();
		for (let i = 0; i < 40 && s.made() === undefined; i++) {
			s.ask();
			await turns(1);
		}
		expect(s.made()).toBe("done");
		expect(s.ask()).toBe("done");
		expect(log.begun).toBe(1);
	});

	test("there and then, when asked to be", async () => {
		const { log, make } = steps(20, 0);
		const s = sliced(make);
		expect(s.ask()).toBeUndefined();
		await turns(1);
		expect(s.ask(true)).toBe("done");
		expect(log.steps).toBe(20);
		expect(log.begun).toBe(1);
	});

	test("waits on a promise it yields, without holding up the rest", async () => {
		let release = () => {};
		const waited = new Promise<void>((resolve) => {
			release = resolve;
		});
		const a = sliced(function* () {
			yield waited;
			return "a";
		});
		const b = sliced(function* () {
			yield;
			return "b";
		});
		a.ask();
		b.ask();
		await turns(3);
		expect(a.made()).toBeUndefined();
		expect(b.made()).toBe("b");
		release();
		await turns(3);
		expect(a.made()).toBe("a");
	});

	test("let go of when not asked for lately, begun again if it is", async () => {
		const { log, make } = steps(1000, 1);
		const s = sliced(make);
		s.ask();
		await turns(1);
		expect(log.begun).toBe(1);
		// (Not asked for again in more than the half second it waits.)
		await new Promise((resolve) => setTimeout(resolve, 600));
		await turns(2);
		const stepped = log.steps;
		await turns(3);
		expect(log.steps).toBe(stepped);
		s.ask();
		await turns(1);
		expect(log.begun).toBe(2);
	});

	test("let go of part way: ended there and then, what it holds let go of in its own finally", async () => {
		let held = false;
		let letGo = 0;
		const make = function* () {
			held = true;
			try {
				for (let i = 0; i < 1000; i++) {
					const until = performance.now() + 1;
					while (performance.now() < until) {
						// (Busy, as painting is.)
					}
					yield;
				}
				return "done";
			} finally {
				held = false;
				letGo += 1;
			}
		};
		const s = sliced(make);
		// (Begun once any painting asked before it is done or let go of.)
		for (let i = 0; i < 200 && !held; i++) {
			s.ask();
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
		expect(held).toBe(true);
		// (Not asked for again in more than the half second it waits: let go
		// of at the next turn - another painting's, here.)
		await new Promise((resolve) => setTimeout(resolve, 600));
		sliced(steps(1, 0).make).ask();
		await turns(2);
		expect(held).toBe(false);
		expect(letGo).toBe(1);
		expect(s.made()).toBeUndefined();
	});
});
