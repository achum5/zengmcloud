import { assert, test } from "vitest";
import {
	broadcastFocus,
	courtFit,
	operate,
	type Operator,
	zoomedOn,
} from "./camera.ts";
import { carriedRound, type PlayerState } from "./evaluate.ts";

const handler: PlayerState = {
	pid: 3,
	team: 0,
	shown: true,
	moving: true,
	anim: "dribble",
	x: 47,
	y: 25,
	yaw: 0,
	z: 0,
	phase: 0,
	dribble: 0,
};

test("a crossover moves the zoomed shot less than a pass", () => {
	const fit = courtFit(16 / 9);
	const shot = { x: 47, y: 25, width: fit.min };
	const view = (y: number, holder?: number) => {
		const ball = { x: 47, y, z: 2, holder };
		const focus = broadcastFocus({ ball, players: [handler], t: 0 });
		return zoomedOn(shot, 2, fit, ball, 25, undefined, focus).y;
	};
	const pass = view(27) - view(23);
	assert.isAbove(pass, 1);
	assert.closeTo(view(27, 3) - view(23, 3), pass / 4, 1e-8);
	assert.equal(view(27, 8), view(27));
});

test("a camera at the baseline can reverse on the next frame", () => {
	const op: Operator = {
		camX: 86,
		camW: 40,
		camY: 25,
		camZ: 2,
		camVX: 20,
		camVW: -10,
		camVY: 0,
		camVZ: 0,
	};
	const fit = courtFit(16 / 9);
	const pan = (x: number) =>
		operate(op, { x, y: 25, width: 40 }, fit, 1 / 60, false);
	pan(86);
	assert.equal(op.camVX, 0);
	assert.equal(op.camVW, 0);
	pan(47);
	assert.isBelow(op.camX, 86);
});

test("a pickup follows the handler through a quarter turn", () => {
	const start = { x: 10, y: 20, yaw: 0 };
	const end = { x: 11, y: 21, yaw: Math.PI / 2 };
	const at = carriedRound({ x: 11, y: 22 }, start, end);
	assert.closeTo(at.x, 9, 1e-8);
	assert.closeTo(at.y, 22, 1e-8);
});
