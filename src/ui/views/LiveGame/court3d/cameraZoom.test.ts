import { assert, describe, test } from "vitest";
import { CAM_HOLD, courtFit, operate, type Operator } from "./camera.ts";

// THE CAMERA IN CLOSER THAN THE WHOLE FLOOR (see operate).

const fit = courtFit(16 / 9);
const wide = (x: number) => ({
	x,
	width: Math.max(72, fit.min),
	y: fit.y(Math.max(72, fit.min)),
});

describe("3D camera in close", () => {
	// Holding the shot: the play's little moves - a crossover, a jab, a man
	// shifting his feet - leave the camera be; it pans once the play goes on
	// somewhere.
	test("the operator holds his shot through the play's little moves", () => {
		const op: Operator = {
			camX: 70,
			camW: 40,
			camY: fit.y(40),
			camZ: 2,
			camVX: 0,
			camVW: 0,
			camVY: 0,
			camVZ: 0,
		};
		const hold = 40 * CAM_HOLD;
		let most = 0;
		for (let i = 0; i < 600; i++) {
			const x = 70 + 1.4 * Math.sin(i / 9);
			operate(
				op,
				{ x, width: 40, y: op.camY, loose: true },
				fit,
				1 / 60,
				false,
				hold,
			);
			most = Math.max(most, Math.abs(op.camX - 70));
		}
		assert.isBelow(most, 0.05);
		// Gone on along the floor: after it, to within the hold of it.
		for (let i = 0; i < 300; i++) {
			operate(
				op,
				{ x: 82, width: 40, y: op.camY, loose: true },
				fit,
				1 / 60,
				false,
				hold,
			);
		}
		assert.closeTo(op.camX, 82 - hold, 0.05);
	});

	test("the operator goes where a closer shot looks, across the floor too", () => {
		const op: Operator = {
			camX: 70,
			camW: fit.min,
			camY: fit.y(fit.min),
			camZ: 2,
			camVX: 0,
			camVW: 0,
			camVY: 0,
			camVZ: 0,
		};
		const aim = { x: 70, width: 36, y: 16, loose: true } as const;
		for (let i = 0; i < 240; i++) {
			operate(op, aim, fit, 1 / 60, false);
		}
		assert.closeTo(op.camW, aim.width, 0.3);
		assert.closeTo(op.camY, aim.y, 0.3);
		// Back out to the whole floor: across it where the whole floor has it.
		const back = wide(70);
		for (let i = 0; i < 240; i++) {
			operate(op, back, fit, 1 / 60, false);
		}
		assert.closeTo(op.camW, back.width, 0.3);
		assert.closeTo(op.camY, fit.y(op.camW), 1e-6);
	});
});
