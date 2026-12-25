// The ball screen that comes as the ball is brought up (upScreen.ts).
import { expect, test } from "vitest";
import {
	UP_SCR_TILL,
	type UpMan,
	type UpMate,
	upScreenOdds,
	upScreenWhen,
} from "./upScreen.ts";

const MAN: UpMan = { out: 36, going: 6, left: 50, shoots: false };
const MATE: UpMate = { ft: 12, closing: 8, behind: -10, taller: 0 };
const odds = (man: Partial<UpMan>, mate: Partial<UpMate> = {}) =>
	upScreenOdds({ ...MAN, ...man }, { ...MATE, ...mate });

test("the big man near him and on his way to him comes most", () => {
	expect(odds({}, { ft: 12 })).toBeGreaterThan(odds({}, { ft: 24 }));
	expect(odds({}, { closing: 8 })).toBeGreaterThan(odds({}, { closing: -3 }));
	expect(odds({}, { taller: 0 })).toBeGreaterThan(odds({}, { taller: 3 }));
	// (Ahead of the ball, not trailing it.)
	expect(odds({}, { behind: -10 })).toBeGreaterThan(odds({}, { behind: 10 }));
});

test("with the shot 3 to 6 s off, more often than with time to spare", () => {
	expect(odds({ left: 40 })).toBeGreaterThan(odds({ left: 90 }));
	expect(odds({ left: 40 })).toBeGreaterThan(odds({ left: 12 }));
	expect(odds({ shoots: true })).toBeGreaterThan(odds({}));
});

test("the farther off he is, the later, and never past what is settled", () => {
	for (const u of [0, 0.2, 0.5, 0.8, 1]) {
		let was = 0;
		for (let ft = 3; ft < 40; ft += 2) {
			const at = upScreenWhen(ft, u);
			expect(at).toBeGreaterThanOrEqual(was);
			expect(at).toBeLessThanOrEqual(UP_SCR_TILL);
			was = at;
		}
	}
});
