import type { FaceConfig } from "facesjs";
import { useEffect, useMemo, useRef, useState } from "react";
import type { PlayerGear } from "../../../../common/playerGear.ts";
import { makeCamera, MAIN_RIG } from "./camera.ts";
import type { PlayerState } from "./evaluate.ts";
import type { HeadSprite } from "./faces.ts";
import { headColors, loadHead, profileOf } from "./faces.ts";
import { gearFor, kitsFor, type Look, type TeamDress } from "./figure.ts";
import { loadMesh, meshReady } from "./meshBody.ts";
import { bodyOf, MESH_BUILD } from "./poses.ts";
import { shortsHemFor } from "./shortsEra.ts";
import { useShoeArts } from "./useShoeArts.ts";
import { drawSprite, makeScratch, makeSpriteCache } from "./sprite.ts";

// What part of him is shown: all of him, or closer in on his top half or
// his legs and feet.
export type GearView = "full" | "upper" | "lower";
const VIEWS: Record<GearView, { zoom: number; at: number }> = {
	full: { zoom: 1, at: 0.5 },
	upper: { zoom: 1.9, at: 0.7 },
	lower: { zoom: 1.9, at: 0.24 },
};

// How he stands: easy, up in his jump shot, or down in his stance on
// defense - a sleeve on a raised arm, a knee sleeve on a bent knee.
export type GearPose = "stand" | "shoot" | "defend";
const POSES: Record<GearPose, { anim: PlayerState["anim"]; phase: number }> = {
	stand: { anim: "ready", phase: 0.3 },
	shoot: { anim: "shoot", phase: 0.42 },
	defend: { anim: "guard", phase: 0.25 },
};

// A PLAYER IN HIS GEAR, turning slowly: his face, his build, his team's home
// or road uniform, his own gear with whatever has been picked for him over
// it (see common/playerGear.ts) - drawn the way the game draws him.
const GearPreview = ({
	pid,
	face,
	picks,
	realShoe,
	real,
	age,
	dress,
	side,
	wordmark,
	jerseyNumber,
	lastName,
	hgt,
	weight,
	season,
	view,
	pose = "stand",
	width = 180,
	height = 270,
}: {
	pid: number;
	face: FaceConfig | undefined;
	picks: PlayerGear | undefined;
	// His real shoes from Real Team Info (see common/realShoes.ts), and what
	// the real man wore that season (common/realGear.ts).
	realShoe?: string;
	real?: PlayerGear;
	age?: number;
	dress: TeamDress | undefined;
	side: "home" | "away";
	wordmark: string;
	jerseyNumber: string;
	lastName: string;
	hgt: number | undefined;
	weight: number | undefined;
	season: number;
	view: GearView;
	pose?: GearPose;
	width?: number;
	height?: number;
}) => {
	const canvas = useRef<HTMLCanvasElement>(null);

	// The players' body (see meshBody.ts): drawn once it is here - or, not
	// to be had, the sculpted one.
	const [mesh, setMesh] = useState<"loading" | "ok" | "failed">(() =>
		meshReady() ? "ok" : "loading",
	);
	useEffect(() => {
		if (mesh !== "loading") {
			return;
		}
		let alive = true;
		loadMesh().then(
			() => alive && setMesh("ok"),
			() => alive && setMesh("failed"),
		);
		return () => {
			alive = false;
		};
	}, [mesh]);

	// His head, drawn from his face.
	const colors = dress?.colors;
	const [head, setHead] = useState<HeadSprite>();
	useEffect(() => {
		let alive = true;
		setHead(undefined);
		if (!face) {
			return;
		}
		void loadHead(face, colors).then((made) => {
			if (alive) {
				setHead(made.sprite);
			}
		});
		return () => {
			alive = false;
		};
	}, [face, colors]);

	// (A real shoe's picture, once it is in - see shoeArt.ts.)
	const shoeArts = useShoeArts();
	const look = useMemo((): Look => {
		// (Made again once his shoe's picture is in: gearFor puts it on.)
		void shoeArts;
		const kits = kitsFor(
			side === "away" ? dress : undefined,
			side === "home" ? dress : undefined,
		);
		const kit = kits[side === "away" ? 0 : 1];
		const hc = headColors(face);
		return {
			kit,
			gear: gearFor(pid, kit, {
				colors,
				picks,
				realShoe,
				season,
				road: side === "away",
				real,
				age,
			}),
			skin: hc.skin,
			hair: hc.hair,
			cut: hc.cut,
			style: hc.style,
			profile: profileOf(face, colors),
			jerseyNumber,
			name: "",
			lastName,
			wordmark,
			...(head ? { head } : {}),
			...(mesh === "ok" ? { real: true as const } : {}),
			hem: shortsHemFor(season),
		};
	}, [
		dress,
		side,
		face,
		pid,
		colors,
		picks,
		realShoe,
		real,
		age,
		jerseyNumber,
		lastName,
		wordmark,
		head,
		mesh,
		season,
		shoeArts,
	]);

	const body = useMemo(
		() => bodyOf(hgt, weight, mesh === "ok" ? MESH_BUILD : undefined),
		[hgt, weight, mesh],
	);

	useEffect(() => {
		const cv = canvas.current;
		const ctx = cv?.getContext("2d");
		if (!cv || !ctx || mesh === "loading") {
			return;
		}
		const dpr = Math.min(2, window.devicePixelRatio || 1);
		cv.width = Math.round(width * dpr);
		cv.height = Math.round(height * dpr);
		const { zoom, at } = VIEWS[view];
		const k = (cv.height / (body.H * 1.25)) * zoom;
		const cam = makeCamera(
			{ x: 47, width: cv.width / k, y: 25, z: body.H * at },
			cv.width,
			cv.height,
			MAIN_RIG,
		);
		const { anim, phase } = POSES[pose];
		const scratch = makeScratch();
		const cache = makeSpriteCache();
		let raf = 0;
		const t0 = performance.now();
		const frame = (now: number) => {
			// Facing out to begin with, a turn every six seconds.
			const yaw = Math.PI / 2 + ((now - t0) / 6000) * Math.PI * 2;
			ctx.clearRect(0, 0, cv.width, cv.height);
			const st = {
				pid,
				team: side === "away" ? 0 : 1,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw,
				anim,
				phase,
				moving: false,
				holding: false,
			} as PlayerState;
			drawSprite(ctx, scratch, cam, st, body, look, 1, cache);
			raf = requestAnimationFrame(frame);
		};
		raf = requestAnimationFrame(frame);
		return () => {
			cancelAnimationFrame(raf);
		};
	}, [look, body, side, width, height, mesh, view, pose, pid]);

	return (
		<canvas
			ref={canvas}
			style={{
				width,
				height,
				background: "#c99a5e",
				borderRadius: 6,
				display: "block",
			}}
		/>
	);
};

export default GearPreview;
