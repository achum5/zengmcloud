// A TOOL, not part of the game: his bones as posed through real games, for his
// uniform to be hung on (see build.sh). Of each game (made by
// court3d-tape/realGames.test.ts), so many runs of three seconds of one man
// after another at 60 frames a second:
//
//   CLOTH_GAMES=/tmp/games/real_11.json:60 CLOTH_OUT=/tmp/court3d-cloth \
//     npx vitest run --project basketball tools/court3d-body/cloth/bones.test.ts
//
// -> tape0.f32 and tape0.json (a row a frame: ms, who, animation, phase,
// place, facing, then each bone's stretch along it and across it, its start,
// and its frame), and pit.json: how much of each of his points stays with his
// trunk as he raises an arm.
import { readFileSync, writeFileSync } from "node:fs";
import process from "node:process";
import { test } from "vitest";
import { withShotsAt } from "../../../src/common/shotSpots.ts";
import { cameraAt } from "../../../src/ui/views/LiveGame/court3d/camera.ts";
import { compileCourt } from "../../../src/ui/views/LiveGame/court3d/director.ts";
import {
	evalBall,
	evalPlayer,
} from "../../../src/ui/views/LiveGame/court3d/evaluate.ts";
import { kitsFor } from "../../../src/ui/views/LiveGame/court3d/figure.ts";
import { handsOffBodies } from "../../../src/ui/views/LiveGame/court3d/handsOff.ts";
import { setNets } from "../../../src/ui/views/LiveGame/court3d/learned/load.ts";
import { parseNets } from "../../../src/ui/views/LiveGame/court3d/learned/nets.ts";
import {
	loadMesh,
	MESH_BONES,
	meshData,
	restOf,
} from "../../../src/ui/views/LiveGame/court3d/meshBody.ts";
import {
	bodyOf,
	MESH_BUILD,
} from "../../../src/ui/views/LiveGame/court3d/poses.ts";
import {
	build,
	MESH_KEEPS,
	meshRig,
} from "../../../src/ui/views/LiveGame/court3d/sculpt.ts";
import type { PlayerState } from "../../../src/ui/views/LiveGame/court3d/types.ts";

const GAMES = process.env.CLOTH_GAMES;
const OUT = process.env.CLOTH_OUT ?? "/tmp/court3d-cloth";
// (All his pieces, the ones a body is given at load among them: his
// collarbones, his forearms' far ends - see meshBody.ts JOINTED.)
const BONES = MESH_BONES.length;
const FRAMES = 180;
const FPS = 60;
const LONGEST = 900_000;

test.skipIf(!GAMES)(
	"his bones through real games",
	async () => {
		await loadMesh();
		const m = meshData()!;
		writeFileSync(
			`${OUT}/pit.json`,
			JSON.stringify({
				first: m.nBare,
				pit: Array.from(m.pit),
				side: Array.from(m.pitSide),
				// (And his body as the game has it, not as baked: his pieces,
				// which hold each point and where on them.)
				bones: MESH_BONES,
				rest: MESH_BONES.map((_, i) => {
					const { h, a, f, s } = restOf(i);
					return [h, a, f, s].flatMap((v) => [v.f, v.s, v.u]);
				}),
				counts: Array.from(m.counts),
				bone: Array.from(m.bone),
				weight: Array.from(m.weight),
				local: Array.from(m.local),
			}),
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
		const body = bodyOf(79, 215, MESH_BUILD);
		const bodyFor = () => body;
		const kit = kitsFor(undefined, {
			colors: ["#fff", "#1d428a", "#c8102e"],
		})[1];
		const look = {
			kit,
			skin: "#aa7755",
			hair: "#000",
			jerseyNumber: "8",
			real: true,
		} as unknown as Parameters<typeof build>[3];
		const cam = cameraAt(
			{ x: 47, y: 65, z: 5 },
			{ x: 47, y: 25, width: 10, z: 3 },
			300,
			400,
		);
		for (const [g, game] of GAMES!.split(",").entries()) {
			const [file, runs] = game.split(":") as [string, string];
			const raw = JSON.parse(readFileSync(file, "utf8"));
			const tl = compileCourt({
				events: withShotsAt(raw.events),
				players: raw.players,
				gid: 1,
				step: true,
				possession: true,
				floor: false,
				learned: true,
			});
			const tracks = [...tl.tracks.values()].filter((t) => t.pid >= 0);
			const anims: string[] = [];
			const rows: number[][] = [];
			const n = Number(runs);
			for (let k = 0; k < n; k++) {
				const from = (Math.min(tl.end, LONGEST) / n) * k + 500;
				// (On the floor through all of it: not a man subbed out halfway.)
				const upTo = from + ((FRAMES - 1) * 1000) / FPS;
				const on = tracks.filter((x) =>
					[from, (from + upTo) / 2, upTo].every(
						(t) => evalPlayer(tl, x.pid, t).shown,
					),
				);
				if (on.length === 0) {
					continue;
				}
				const { pid } = on[(k * 7) % on.length]!;
				for (let j = 0; j < FRAMES; j++) {
					const t = from + (j * 1000) / FPS;
					const men: PlayerState[] = tracks
						.map((x) => evalPlayer(tl, x.pid, t))
						.filter((st) => st.shown);
					const ball = evalBall(tl, t, bodyFor);
					handsOffBodies(men, bodyFor, undefined, ball, { tl, t });
					const st = men.find((x) => x.pid === pid)!;
					let anim = anims.indexOf(st.anim);
					if (anim < 0) {
						anim = anims.push(st.anim) - 1;
					}
					const b = build(cam, st, body, look, 1, 0, 0, true, MESH_KEEPS);
					const { posed } = meshRig(b, st, body);
					const row = [t, pid, anim, st.phase, st.x, st.y, st.z, st.yaw];
					for (let i = 0; i < BONES; i++) {
						const { fr, ax, rad } = posed[i]!;
						row.push(ax, rad);
						for (const v of [fr.h, fr.a, fr.f, fr.s]) {
							row.push(v.f, v.s, v.u);
						}
					}
					rows.push(row);
				}
			}
			const wide = rows[0]!.length;
			const all = new Float32Array(rows.length * wide);
			for (const [i, r] of rows.entries()) {
				all.set(r, i * wide);
			}
			writeFileSync(`${OUT}/tape${g}.f32`, Buffer.from(all.buffer));
			writeFileSync(
				`${OUT}/tape${g}.json`,
				JSON.stringify({
					n: rows.length,
					W: wide,
					NB: BONES,
					bones: MESH_BONES,
					anims,
					H: body.H,
				}),
			);
		}
	},
	3_600_000,
);
