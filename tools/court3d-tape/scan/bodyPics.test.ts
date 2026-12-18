// A TOOL, not a check: pictures of the body scorecard's worst moments
// (body.py worst.json) - each man drawn as the game draws him, from the
// side at his own height, a few frames across the moment, with the men
// near him and the ball. Skipped unless asked:
//
//   BODY_WORST=/out/worst.json BODY_GAMES=/dir/with/real_XX.json BODY_OUT=/out/pics \
//     npx vitest run --project basketball tools/court3d-tape/scan/bodyPics.test.ts
//
// Each game is staged exactly as scanTape.test.ts stages it, so a moment's
// time on the tape is its time here. Writes <out>/<k>.rgba (BODY_N frames
// of BODY_W x BODY_H, side by side) and <out>/pics.json; body.py's `sheet`
// lays them out with their notes.
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test, vi } from "vitest";
import { withShotsAt } from "../../../src/common/shotSpots.ts";
import {
	type Camera,
	cameraAt,
	project,
} from "../../../src/ui/views/LiveGame/court3d/camera.ts";
import { compileCourt } from "../../../src/ui/views/LiveGame/court3d/director.ts";
import {
	evalBall,
	evalPlayer,
	withBody,
} from "../../../src/ui/views/LiveGame/court3d/evaluate.ts";
import {
	kitsFor,
	type Look,
} from "../../../src/ui/views/LiveGame/court3d/figure.ts";
import { setNets } from "../../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import {
	bodyOf,
	MESH_BUILD,
} from "../../../src/ui/views/LiveGame/court3d/poses.ts";
import { handsOffBodies } from "../../../src/ui/views/LiveGame/court3d/handsOff.ts";
import { sculpt } from "../../../src/ui/views/LiveGame/court3d/sculpt.ts";

const W = Number(process.env.BODY_W ?? 300);
const H = Number(process.env.BODY_H ?? 360);
// Frames a moment, over BODY_SPAN ms round it.
const N = Number(process.env.BODY_N ?? 6);
const SPAN = Number(process.env.BODY_SPAN ?? 600);
const SIDE = 15;
const EYE = 4.2;
const LOOK_AT = 3.6;
const WIDTH = 11;
const NEAR = 9;

const FLOOR: [number, number, number] = [196, 160, 112];
const LINE: [number, number, number] = [160, 128, 90];
const SKY: [number, number, number] = [40, 44, 56];

const put = (
	d: Uint8ClampedArray,
	x: number,
	y: number,
	c: [number, number, number],
) => {
	const xi = Math.round(x);
	const yi = Math.round(y);
	if (xi < 0 || yi < 0 || xi >= W || yi >= H) {
		return;
	}
	const o = (yi * W + xi) * 4;
	d[o] = c[0];
	d[o + 1] = c[1];
	d[o + 2] = c[2];
	d[o + 3] = 255;
};
const dot = (
	d: Uint8ClampedArray,
	x: number,
	y: number,
	r: number,
	c: [number, number, number],
) => {
	for (let dy = -r; dy <= r; dy++) {
		for (let dx = -r; dx <= r; dx++) {
			if (dx * dx + dy * dy <= r * r) {
				put(d, x + dx, y + dy, c);
			}
		}
	}
};
// The floor (with a 2 ft grid, so a sliding foot shows) and the air.
const background = (cam: Camera, at: { x: number; y: number }) => {
	const d = new Uint8ClampedArray(W * H * 4);
	for (let y = 0; y < H; y++) {
		for (let x = 0; x < W; x++) {
			const o = (y * W + x) * 4;
			const ry = (cam.cy - y) / cam.f;
			const rx = (x - cam.cx) / cam.f;
			const dz = cam.fwd.z + cam.up.z * ry + cam.right.z * rx;
			const c = dz < -1e-3 ? FLOOR : SKY;
			d[o] = c[0];
			d[o + 1] = c[1];
			d[o + 2] = c[2];
			d[o + 3] = 255;
		}
	}
	const x0 = Math.floor(at.x / 2) * 2;
	const y0 = Math.floor(at.y / 2) * 2;
	for (let k = -12; k <= 12; k++) {
		for (let s = -24; s <= 24; s += 0.05) {
			for (const p of [
				{ x: x0 + k * 2, y: y0 + s, z: 0 },
				{ x: x0 + s, y: y0 + k * 2, z: 0 },
			]) {
				const q = project(cam, p);
				if (q.depth > 1) {
					put(d, q.x, q.y, LINE);
				}
			}
		}
	}
	return d;
};
const over = (d: Uint8ClampedArray, img: { data: Uint8ClampedArray }) => {
	const s = img.data;
	for (let i = 0; i < W * H; i++) {
		const a = s[i * 4 + 3]! / 255;
		if (a > 0) {
			for (let c = 0; c < 3; c++) {
				d[i * 4 + c] = d[i * 4 + c]! * (1 - a) + s[i * 4 + c]! * a;
			}
		}
	}
};

type Moment = {
	kind: string;
	game: string;
	pid: number;
	t: number;
	note: string;
	sev: number;
};

test.skipIf(!process.env.BODY_WORST)(
	"body scorecard pictures",
	() => {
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
		const buf = readFileSync("public/img/possessions/engine.bin");
		setNets(
			parseNets(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		);
		const moments: Moment[] = JSON.parse(
			readFileSync(process.env.BODY_WORST!, "utf8"),
		);
		const out = process.env.BODY_OUT ?? ".";
		mkdirSync(out, { recursive: true });
		const written: (Moment & { file: string; times: number[] })[] = [];
		const games = [...new Set(moments.map((m) => m.game))];
		for (const game of games) {
			const raw = JSON.parse(
				readFileSync(`${process.env.BODY_GAMES}/${game}.json`, "utf8"),
			);
			const events = withShotsAt(raw.events);
			const players = raw.players;
			// (As scanTape.test.ts stages it.)
			const tl = compileCourt({
				events,
				players,
				gid: Number(process.env.SCAN_GID ?? 1),
				step: true,
				possession: true,
				floor: false,
				learned: true,
			});
			const typical = bodyOf(79, 215, MESH_BUILD);
			const bodies = new Map<number, ReturnType<typeof bodyOf>>();
			const bodyFor = (pid: number) => {
				const inches = tl.gaits?.get(pid)?.inches;
				if (inches === undefined) {
					return typical;
				}
				let b = bodies.get(pid);
				if (!b) {
					b = bodyOf(inches, 215, MESH_BUILD);
					bodies.set(pid, b);
				}
				return b;
			};
			const kits = kitsFor(undefined, undefined);
			const teamOf = new Map<number, 0 | 1>();
			for (const tr of tl.tracks.values()) {
				teamOf.set(tr.pid, tr.team as 0 | 1);
			}
			const lookOf = (pid: number): Look => ({
				kit: kits[teamOf.get(pid) ?? 0]!,
				skin: "#8d5524",
				hair: "#1f1612",
				jerseyNumber: String(pid % 100),
				name: "",
				lastName: "",
				wordmark: "",
			});
			for (const m of moments.filter((q) => q.game === game)) {
				const t0 = m.t * 1000;
				const st0 = evalPlayer(tl, m.pid, t0);
				const a = evalPlayer(tl, m.pid, t0 - SPAN / 2);
				const b = evalPlayer(tl, m.pid, t0 + SPAN / 2);
				// Side on to the way he goes over the moment (standing: to his
				// facing), the camera on the floor's nearer side.
				const moved = Math.hypot(b.x - a.x, b.y - a.y);
				const way =
					moved > 1.5
						? Math.atan2(b.y - a.y, b.x - a.x)
						: (st0 as { yaw: number }).yaw;
				let nx = -Math.sin(way);
				let ny = Math.cos(way);
				if (ny < 0) {
					nx = -nx;
					ny = -ny;
				}
				const cx = (a.x + b.x) / 2;
				const cy = (a.y + b.y) / 2;
				const cam = cameraAt(
					{ x: cx + nx * SIDE, y: cy + ny * SIDE, z: EYE },
					{ x: cx, y: cy, width: WIDTH, z: LOOK_AT },
					W,
					H,
					false,
					{ narrow: 0.5, wide: 0.5 },
				);
				const times: number[] = [];
				const strip = new Uint8ClampedArray(N * W * H * 4);
				for (let k = 0; k < N; k++) {
					const t = t0 - SPAN / 2 + (SPAN * k) / (N - 1);
					times.push(Math.round(t - t0));
					const d = background(cam, { x: cx, y: cy });
					const men: {
						st: ReturnType<typeof withBody>;
						pid: number;
						far: number;
					}[] = [];
					for (const tr of tl.tracks.values()) {
						if (tr.pid < 0) {
							continue;
						}
						const o = evalPlayer(tl, tr.pid, t);
						if (!o.shown || Math.hypot(o.x - cx, o.y - cy) > NEAR) {
							continue;
						}
						men.push({
							st: withBody(o, bodyFor(tr.pid)),
							pid: tr.pid,
							far: Math.hypot(o.x - (cx + nx * SIDE), o.y - (cy + ny * SIDE)),
						});
					}
					// (His hands kept off the men near him, as the game has them - see
					// scene.ts momentNow.)
					handsOffBodies(
						men.map((x) => x.st),
						bodyFor,
						undefined,
						evalBall(tl, t, bodyFor),
						{ tl, t },
					);
					men.sort((p, q) => q.far - p.far);
					for (const man of men) {
						const fig = sculpt(
							cam,
							man.st,
							bodyFor(man.pid),
							lookOf(man.pid),
							1,
							0,
							0,
							W,
							H,
						);
						over(d, fig.img);
						dot(
							d,
							fig.head.x,
							fig.head.y,
							Math.round(fig.head.r),
							[70, 48, 36],
						);
						// (The man the moment is about: a mark over his head.)
						if (man.pid === m.pid) {
							dot(
								d,
								fig.head.x,
								fig.head.y - fig.head.r - 8,
								3,
								[255, 230, 60],
							);
						}
					}
					const bl = evalBall(tl, t, bodyFor);
					const q = project(cam, { x: bl.x, y: bl.y, z: bl.z });
					if (q.depth > 1) {
						dot(
							d,
							q.x,
							q.y,
							Math.max(2, Math.round((0.39 * cam.f) / q.depth)),
							[235, 110, 20],
						);
					}
					// (The frame at the moment itself: a bar along its foot.)
					if (Math.abs(t - t0) < SPAN / (N - 1) / 2) {
						for (let x = 0; x < W; x++) {
							put(d, x, H - 2, [255, 255, 255]);
							put(d, x, H - 3, [255, 255, 255]);
						}
					}
					strip.set(d, k * W * H * 4);
				}
				const file = String(written.length).padStart(2, "0");
				writeFileSync(`${out}/${file}.rgba`, strip);
				written.push({ ...m, file, times });
			}
		}
		writeFileSync(
			`${out}/pics.json`,
			JSON.stringify({ W, H, N, moments: written }, null, 1),
		);
	},
	3_600_000,
);
