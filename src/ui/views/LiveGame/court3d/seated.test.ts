import { assert, describe, test } from "vitest";
import { satAt, seatAt, TABLE_H, TABLE_R, TABLES } from "./draftStage.ts";
import { holdOn } from "./embrace.ts";
import { bodyPoint, type PlayerState, poseOf } from "./evaluate.ts";
import { type AnimName, bodyOf, skeleton } from "./poses.ts";
import { handsOn, seatOn } from "./seated.ts";

const SIZES = [
	[80, 215],
	[65, 140],
	[88, 260],
] as const;
const DOING: AnimName[] = [
	"tableSit",
	"sitTalk",
	"sitListen",
	"tableClasp",
	"planePhone",
	"sitLaugh",
	"sitCall",
	"sitComfort",
];
const table = TABLES[14]!;
const seat = seatAt(table, 1);
const man = (anim: AnimName, phase: number): PlayerState => ({
	pid: 1,
	team: 1,
	shown: true,
	x: seat.x,
	y: seat.y,
	z: 0,
	yaw: seat.yaw,
	anim,
	phase,
	moving: false,
});
const sat = (st: PlayerState, [h, w]: (typeof SIZES)[number]) => {
	const body = bodyOf(h, w);
	const bodyFor = () => body;
	const [me] = handsOn(
		holdOn(seatOn([st], bodyFor, satAt), bodyFor),
		bodyFor,
		satAt,
	) as [PlayerState];
	return { me, body, sk: skeleton(body, poseOf(me)) };
};

describe("sat at a table", () => {
	test("up on the chair, tall or short: hips over its seat, head clear of the table", () => {
		for (const size of SIZES) {
			const { me, body, sk } = sat(man("tableSit", 0), size);
			const hips = bodyPoint(me, sk.legR.root).z;
			assert.isAbove(hips, 1.65);
			assert.isBelow(hips, 1.7 + 0.107 * body.hipH);
			assert.isAbove(bodyPoint(me, sk.head).z, TABLE_H + 1);
		}
	});

	test("no hand in the table, nor under it reaching up through it, whatever they are at", () => {
		for (const size of SIZES) {
			for (const anim of DOING) {
				for (let phase = 0; phase < 1; phase += 0.05) {
					const { me, sk } = sat(man(anim, phase), size);
					for (const arm of [sk.armR, sk.armL]) {
						const tip = bodyPoint(me, arm.tip!);
						const over = TABLE_R - Math.hypot(tip.x - table.x, tip.y - table.y);
						if (over > 0.3) {
							assert.isAbove(
								tip.z,
								TABLE_H - 0.05,
								`${size[0]} ${anim} at ${phase}`,
							);
						}
					}
				}
			}
		}
	});

	test("at a straight one, as at a press conference: his hands flat on it, tall or short", () => {
		const straight = { x0: -4, x1: 4, y0: 1.1, y1: 3.6, z: 2.45 };
		const at = () => ({ up: 1.6, table: straight });
		for (const [h, w] of SIZES) {
			const body = bodyOf(h, w);
			const bodyFor = () => body;
			for (const anim of ["sitMicTalk", "sitMicListen"] as const) {
				for (let phase = 0; phase < 1; phase += 0.05) {
					const st = { ...man(anim, phase), x: 0, y: 0, yaw: Math.PI / 2 };
					const [me] = handsOn(seatOn([st], bodyFor, at), bodyFor, at) as [
						PlayerState,
					];
					const sk = skeleton(body, poseOf(me));
					for (const arm of [sk.armR, sk.armL]) {
						const wrist = bodyPoint(me, arm.end);
						const what = `${h} ${anim} at ${phase}`;
						if (wrist.y > straight.y0 + 0.3) {
							assert.isAbove(wrist.z, straight.z + 0.05, what);
						}
						if (anim === "sitMicListen") {
							// (A giant's shoulders are high over it: his wrists too.)
							assert.isBelow(wrist.z, straight.z + 0.31, what);
							assert.isAbove(wrist.y, straight.y0, what);
						}
					}
				}
			}
		}
	});

	test("up out of it back on the floor, with no jump; and nobody but those on the chairs touched", () => {
		let was: number | undefined;
		for (let phase = 0; phase <= 1; phase += 0.02) {
			const { me } = sat(man("chairUp", phase), SIZES[1]);
			if (was !== undefined) {
				assert.isBelow(Math.abs(me.z - was), 0.12);
			}
			was = me.z;
		}
		assert.strictEqual(was, 0);
		const off = { ...man("easy", 0), x: table.x + 4.4, y: table.y };
		assert.strictEqual(sat(off, SIZES[0]).me, off);
	});
});
