import { generate } from "facesjs";
import { expect, test } from "vitest";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import { headColors, loadHead, profileOf } from "./faces.ts";
import { gearFor, kitsFor, type Look } from "./figure.ts";
import { dressKit } from "./kitArt.ts";
import { loadMesh } from "./meshBody.ts";
import { bodyOf, MESH_BUILD } from "./poses.ts";
import { drawSprite, makeScratch, makeSpriteCache } from "./sprite.ts";

// A MAN DRAWN AS THE GEAR PREVIEW DRAWS HIM (see GearPreview.tsx): in his
// uniform made as cloth, with and without a T-shirt under it - the first
// drawn without one too (its points were once asked for, and not made).
test("he is drawn in his uniform as cloth, a T-shirt under it or not", async () => {
	await loadMesh();
	const colors = ["#ce1141", "#000000", "#ffffff"] as [string, string, string];
	const dress = { colors, region: "A", name: "B" } as any;
	const kit = dressKit(kitsFor(undefined, dress)[1], undefined);
	const face = generate();
	const hc = headColors(face);
	const head = (await loadHead(face, colors)).sprite;
	const out: string[] = [];
	for (const build of [undefined, MESH_BUILD]) {
		for (const withHead of [false, true]) {
			for (const gear of [
				undefined,
				{ tee: null },
				{ tee: "white" },
			] as any[]) {
				const look: Look = {
					kit,
					gear: gearFor(141, kit, { colors, picks: gear, season: 2026 }),
					skin: hc.skin,
					hair: hc.hair,
					cut: hc.cut,
					style: hc.style,
					profile: profileOf(face, colors),
					jerseyNumber: "7",
					name: "",
					lastName: "X",
					wordmark: "B",
					...(withHead ? { head } : {}),
					real: true,
				} as Look;
				const body = bodyOf(78, 215, build);
				const cv = document.createElement("canvas");
				cv.width = 360;
				cv.height = 540;
				const ctx = cv.getContext("2d")!;
				const cam = makeCamera(
					{ x: 47, width: 360 / (540 / (body.H * 1.25)), y: 25, z: body.H / 2 },
					360,
					540,
					MAIN_RIG,
				);
				for (const [anim, phase] of [
					["easy", 0.1],
					["shoot", 0.42],
					["guard", 0.25],
				] as const) {
					const st = {
						pid: 141,
						team: 1,
						shown: true,
						x: 47,
						y: 25,
						z: 0,
						yaw: 1,
						anim,
						phase,
						moving: false,
						holding: false,
					} as PlayerState;
					try {
						drawSprite(
							ctx,
							makeScratch(),
							cam,
							st,
							body,
							look,
							1,
							makeSpriteCache(),
						);
					} catch (error) {
						out.push(
							`${build ? "mesh" : "plain"} head=${withHead} gear=${JSON.stringify(gear)} ${anim}: ${(error as Error).message}`,
						);
					}
				}
			}
		}
	}
	expect(out).toEqual([]);
});
