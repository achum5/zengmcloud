import { beforeAll, describe, expect, test, vi } from "vitest";
import { cameraAt } from "./camera.ts";
import { armMoved, PALM } from "./contact.ts";
import { holdOf, poseOf, type PlayerState } from "./evaluate.ts";
import { kitsFor, type Look } from "./dress.ts";
import { isJumperAnim, jumperTimingOf, type JumperAnim } from "./jumpers.ts";
import {
	loadMesh,
	meshData,
	MESH_BONES,
	MESH_KINDS,
	skinned,
} from "./meshBody.ts";
import {
	ANIMS,
	bodyOf,
	gripOf,
	handBy,
	JUMPER,
	type AnimName,
} from "./poses.ts";
import { build, meshRig } from "./sculpt.ts";

// HANDS ON THE BALL MEET IT AT ITS SURFACE (see contact.ts): his hands as
// drawn - his whole hand's mesh, palm, fingers and thumb, as skinned on him
// - never sunk into the ball he holds.

const R = 0.39;
const X = 70.75;
const Y = 25;
// Every move he can have the ball in his hands through.
const WITH_BALL =
	/^(jumper_|shoot|fade|setShot|shotFake|layup|fingerRoll|floater|scoop|dunk|tomahawk|windmill|hook|reverseLayup|powerLayup|euroStep|pass|catch|hold$|triple|post|jab|pickup|rebound|board|carry|dribbleJab|spinMove|stepBack|sideStep|kneelShoot|heave|toss|tipShot|snatch)/;

const look = (): Look => ({
	kit: kitsFor(undefined, undefined)[0]!,
	skin: "#8d5524",
	hair: "#1f1612",
	jerseyNumber: "7",
	name: "",
	lastName: "",
	wordmark: "",
});

// (A shot's ball is off his fingers from its release.)
const stillHeld = (anim: AnimName, u: number) =>
	gripOf(anim) !== "shot" ||
	u <
		(isJumperAnim(anim)
			? jumperTimingOf(anim.replace(/_[LR]$/, "") as JumperAnim).release
			: JUMPER.release);

describe("hands on the ball", () => {
	beforeAll(async () => {
		vi.stubGlobal(
			"ImageData",
			class {
				data: Uint8ClampedArray;
				width: number;
				height: number;
				constructor(width: number, height: number) {
					this.width = width;
					this.height = height;
					this.data = new Uint8ClampedArray(width * height * 4);
				}
			},
		);
		await loadMesh();
	});

	// The points his palm meets the ball with are the baked hand's own: each
	// of them a point of it (in his hand's frame, as his hand is posed -
	// those under his knuckles go a little way with his fingers).
	test("his palm, as baked", () => {
		const body = bodyOf(78);
		const m = meshData()!;
		const hk = MESH_KINDS.indexOf("handR");
		const hb = MESH_BONES.indexOf("handR");
		const pts = new Set<number>();
		for (let t = 0; t < m.kind.length; t++) {
			if (m.kind[t] === hk) {
				for (let c = 0; c < 3; c++) {
					pts.add(m.tris[t * 3 + c]!);
				}
			}
		}
		const st = {
			pid: 1,
			team: 0,
			shown: true,
			x: X,
			y: Y,
			z: 0,
			yaw: 0,
			anim: "hold",
			phase: 0.5,
			moving: false,
			holding: true,
		} as PlayerState;
		const cam = cameraAt(
			{ x: X, y: Y - 15, z: 4.6 },
			{ x: X, y: Y, width: 9, z: 4.4 },
			400,
			480,
			false,
			{ narrow: 0.5, wide: 0.5 },
		);
		const b = build(cam, st, bodyOf(78), look(), 1, 0, 0, true);
		const rig = meshRig(b, st, body);
		const out = new Float32Array(m.n * 3);
		skinned(rig.posed, body.H, out);
		const fr = rig.posed[hb]!.fr;
		const own: number[][] = [];
		for (const i of pts) {
			let w = 0;
			for (let j = m.start[i]!; j < m.start[i]! + m.counts[i]!; j++) {
				if (m.bone[j] === hb) {
					w += m.weight[j]!;
				}
			}
			if (w < 0.5) {
				continue;
			}
			const d = [
				out[i * 3]! - fr.h.f,
				out[i * 3 + 1]! - fr.h.s,
				out[i * 3 + 2]! - fr.h.u,
			];
			own.push(
				[fr.a, fr.f, fr.s].map(
					(v) => (d[0]! * v.f + d[1]! * v.s + d[2]! * v.u) / handBy(body),
				),
			);
		}
		for (const p of PALM) {
			const near = Math.min(
				...own.map((q) => Math.hypot(q[0]! - p[0], q[1]! - p[1], q[2]! - p[2])),
			);
			expect(near).toBeLessThan(0.0045);
		}
	});

	// Through every move with the ball in his hands, no point of either hand
	// more than a little way into it - and hardly ever any.
	test("never in the ball", { timeout: 300_000 }, () => {
		const body = bodyOf(78);
		const m = meshData()!;
		const hk = [MESH_KINDS.indexOf("handR"), MESH_KINDS.indexOf("handL")];
		const pts: number[] = [];
		for (let t = 0; t < m.kind.length; t++) {
			if (hk.includes(m.kind[t]!)) {
				for (let c = 0; c < 3; c++) {
					pts.push(m.tris[t * 3 + c]!);
				}
			}
		}
		const hand = [...new Set(pts)];
		const cam = cameraAt(
			{ x: X, y: Y - 15, z: 4.6 },
			{ x: X, y: Y, width: 9, z: 4.4 },
			400,
			480,
			false,
			{ narrow: 0.5, wide: 0.5 },
		);
		const out = new Float32Array(m.n * 3);
		const deep: number[] = [];
		const worst: string[] = [];
		for (const anim of (Object.keys(ANIMS) as AnimName[]).filter((a) =>
			WITH_BALL.test(a),
		)) {
			for (let u = 0; u <= 1; u += 0.05) {
				if (!stillHeld(anim, u)) {
					continue;
				}
				const st = {
					pid: 1,
					team: 0,
					shown: true,
					x: X,
					y: Y,
					z: 0,
					yaw: 0,
					anim,
					phase: u,
					moving: false,
					holding: true,
				} as PlayerState;
				const c = holdOf(st, body, poseOf(st)).ball;
				const b = build(cam, st, body, look(), 1, 0, 0, true);
				skinned(meshRig(b, st, body).posed, body.H, out);
				let most = 0;
				for (const i of hand) {
					const d =
						R -
						Math.hypot(
							out[i * 3]! - c.f,
							out[i * 3 + 1]! - c.s,
							out[i * 3 + 2]! - c.u,
						);
					most = Math.max(most, d);
				}
				deep.push(most * 12);
				if (most * 12 > 0.6) {
					worst.push(`${anim} ${u.toFixed(2)}: ${(most * 12).toFixed(2)} in`);
				}
			}
		}
		deep.sort((a, b) => a - b);
		const share = deep.filter((d) => d > 0.35).length / deep.length;
		// (Before: a hand an inch and a quarter into it at the middle frame,
		// over a quarter of an inch in all but one frame in a hundred. Pressed to
		// it, a hand gives a quarter of an inch: as far as it goes, .28.)
		expect(deep[Math.floor(deep.length * 0.9)]!).toBeLessThan(0.3);
		expect(share, worst.join("; ")).toBeLessThan(0.02);
		expect(worst.length, worst.join("; ")).toBeLessThanOrEqual(4);
	});
});

test("an arm goes after the ball no further than it is long", () => {
	const at = (f: number, s: number, u: number) => ({ f, s, u });
	const arm = {
		root: at(0, -0.6, 5),
		mid: at(0.3, -0.8, 4),
		end: at(1.2, -0.7, 4.2),
		tip: at(1.5, -0.7, 4),
	};
	const long = (a: typeof arm, from: "root" | "mid", to: "mid" | "end") =>
		Math.hypot(a[from].f - a[to].f, a[from].s - a[to].s, a[from].u - a[to].u);
	for (const by of [at(0.1, 0, 0), at(0, 0, -2), at(3, 2, -4)]) {
		const gone = armMoved(arm, by) as typeof arm;
		expect(long(gone, "root", "mid")).toBeCloseTo(long(arm, "root", "mid"), 6);
		expect(long(gone, "mid", "end")).toBeCloseTo(long(arm, "mid", "end"), 6);
	}
	expect(armMoved(arm, at(0.1, 0, 0)).end.f).toBeCloseTo(1.3, 9);
});
