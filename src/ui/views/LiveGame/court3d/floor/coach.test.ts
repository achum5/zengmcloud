import { describe, expect, test } from "vitest";
import { stage } from "./coach.ts";
import type { Start } from "./floor.ts";
import { fits, type Kind, type Result } from "./world.ts";

// A ball screen set like a real one (a 2015-16 possession's start, rounded):
// the guard bringing it up near half court, the big coming up from the low
// block to screen for him, two in the corners, one running to the dunker
// spot; each of the five guarding his man. Attacking the left rim.
const at = (
	pid: number,
	pos: string,
	[x, y, vx, vy]: [number, number, number, number],
): Start["men"][number] => ({
	pid,
	off: pid < 10,
	x,
	y,
	vx,
	vy,
	name: `${pid < 10 ? "O" : "D"}${pid % 10}`,
	pos,
});
const START: Start = {
	hoop: [5.25, 25],
	side: -1,
	holder: 1,
	screener: 3,
	guards: { "11": 1, "12": 2, "13": 3, "14": 4, "15": 5 },
	men: [
		at(1, "G", [44, 26, 0.4, 0.7]),
		at(2, "F", [5.7, 2.2, -1.7, -0.2]),
		at(3, "F-C", [11.4, 16, -3.5, -1.1]),
		at(4, "G-F", [6.2, 48.4, 1, 0]),
		at(5, "F-C", [23.2, 24.5, -9.5, 0.5]),
		at(11, "G", [31.5, 26.3, 0, -0.8]),
		at(12, "G", [7.1, 8.4, -2.3, -0.7]),
		at(13, "C-F", [12.9, 20.9, -0.5, -1.9]),
		at(14, "F", [8.6, 37, 0.2, 0.2]),
		at(15, "G-F", [26.4, 20.2, -6.5, 4.2]),
	],
};

// Each kind of ending the engine can ask of a ball screen: the man with it
// pulling up or going to the rim himself, the screener rolling or popping,
// a kick-out, a cut.
const CASES: [string, Omit<Result, "t">][] = [
	["pull-up jumper", { shooter: 1, kind: "mid", made: true }],
	["pull-up three", { shooter: 1, kind: "three", made: false }],
	["drive to the rim", { shooter: 1, kind: "rim", made: false }],
	["floater", { shooter: 1, kind: "post", made: true }],
	["roll to the rim", { shooter: 3, kind: "rim", made: true, ast: 1 }],
	["pop for three", { shooter: 3, kind: "three", made: false, ast: 1 }],
	["kick-out three", { shooter: 4, kind: "three", made: true, ast: 1 }],
	["corner man cutting", { shooter: 2, kind: "rim", made: true, ast: 1 }],
	["dunker spot", { shooter: 5, kind: "rim", made: true, ast: 1 }],
	["swing for three", { shooter: 2, kind: "three", made: true, ast: 4 }],
];

describe("the coach plays the possession to the engine's result", () => {
	for (const [what, r] of CASES) {
		test(what, () => {
			// (Given time to run it: a beat over the soonest it can come.)
			const soon = stage(START, 1, { ...r, t: 20 }).soonest;
			const t = soon + 1;
			const s = stage(START, 1, { ...r, t });
			const shot = s.w.shotUp;
			expect(shot?.by).toBe(r.shooter);
			expect(Math.abs(shot!.t0 - t)).toBeLessThan(0.02);
			expect(shot!.made).toBe(r.made);
			expect(fits(r.kind as Kind, s.w.rim, shot!.from)).toBe(true);
			// (The ball got to him by the man the engine says gave it.)
			if (r.ast !== undefined) {
				const last = s.w.notes.filter((n) => n.includes("passes to")).at(-1);
				expect(last).toContain(
					`${START.men.find((m) => m.pid === r.ast)!.name} passes to ${START.men.find((m) => m.pid === r.shooter)!.name}`,
				);
			}
		});
	}
});
