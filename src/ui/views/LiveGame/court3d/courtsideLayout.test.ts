import { assert, test } from "vitest";
import { courtsideProps, courtsideSeats } from "./courtsideLayout.ts";
import { COURT_H, COURT_W, STANCHION_BACK, STANCHION_HALF, withEnds } from "./geometry.ts";

const rows = { endRows: 2, cornerRows: 2, nearRows: 2 };

test("the baseline risers leave both basket bases clear", () => {
	const { steps } = courtsideSeats(rows);
	for (const x of [-STANCHION_BACK + 1, COURT_W + STANCHION_BACK - 1]) {
		const spans = steps.filter(s => s.x0 <= x && x <= s.x1);
		assert.equal(spans.length, 2);
		assert.isTrue(spans.every(s =>
			s.y1 < COURT_H / 2 - STANCHION_HALF || s.y0 > COURT_H / 2 + STANCHION_HALF,
		));
	}
});

test("the lower floor carries seats and accessories without lowering the baskets", () => {
	const cs = { ...rows, deck: { side: 7.5, end: 7.5, drop: 2 } };
	for (const left of [true, false]) {
		withEnds(left, false, () => {
			const { steps, seats } = courtsideSeats(cs);
			const supports = steps.filter(s => s.z === 0);
			assert.equal(supports.length, 2);
			assert.equal(seats.filter(s => s.reporter).length, 1);
			for (const { at } of [...seats, ...courtsideProps(cs)]) {
				const under = steps.filter(s =>
					s.x0 <= at.x && at.x <= s.x1 && s.y0 <= at.y && at.y <= s.y1,
				);
				assert.isTrue(under.length <= 1);
				assert.equal(at.z, under[0]?.z ?? -2);
				assert.isTrue(at.z < 0);
			}
		});
	}
});
