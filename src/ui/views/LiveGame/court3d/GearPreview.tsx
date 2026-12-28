import type { FaceConfig } from "facesjs";
import { useEffect, useMemo, useRef, useState } from "react";
import { DEFAULT_TEAM_COLORS } from "../../../../common/constants.ts";
import type { Hurt } from "../../../../common/hurtGear.ts";
import type { PlayerGear } from "../../../../common/playerGear.ts";
import { wholeGear } from "./ownGear.ts";
import type { JerseySkinIds } from "../../../../common/types.ts";
import { toWorker } from "../../../util/toWorker.ts";
import { makeCamera, MAIN_RIG, project } from "./camera.ts";
import { bodyPoint, type PlayerState, poseOf } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { faceInGear } from "./courtFace.ts";
import { type OnFace, onFaceOf } from "./faceLayers.ts";
import type { HeadSprite } from "./faces.ts";
import { headColors, loadHead, profileOf } from "./faces.ts";
import {
	type Gear,
	gearFor,
	hemFor,
	kitsFor,
	type Look,
	type TeamDress,
} from "./figure.ts";
import { dressKit, kitArtOf, type KitArt, loadKitPicture } from "./kitArt.ts";
import { leftyOf } from "./lefty.ts";
import { loadMesh, meshReady } from "./meshBody.ts";
import {
	type Body,
	bodyOf,
	type Limb,
	MESH_BUILD,
	type Skeleton,
	skeleton,
	type V3,
} from "./poses.ts";
import { useShoeArts } from "./useShoeArts.ts";
import {
	drawSprite,
	makeScratch,
	makeSpriteCache,
	releaseSprites,
} from "./sprite.ts";
import {
	type Studio,
	studioDraw,
	studioDrop,
	studioLost,
	studioOn,
} from "./studio.ts";

// What part of him is shown: all of him, or closer in on his top half, his
// legs or his shoes.
export type GearView = "full" | "upper" | "lower" | "feet";

// What he has on, his own and picked together - on his face too - and how long
// his shorts are.
// (`whole`: all of it as it would be saved - see ownGear.ts.)
export type Worn = {
	gear: Gear;
	hem: number;
	onFace?: OnFace;
	whole: PlayerGear;
};

// FRAMED ON HIS POSE. A view shows points of him (each with the room round
// it, feet: a head, a hand, a shoe), and keeps them in the picture whichever
// way he is turned - each on a ring round him as far out as it is from where
// he stands, seen the way the game's camera sees it - coming in as close as
// that allows, or as close as it says; and what room is left over goes to
// the end away from what it is about: his legs over his shoes, his middle
// under his shoulders. All of him is framed as it always was. Stood still,
// his shoes are framed where they are, not where they could be: in close.
type Framing = {
	points: (sk: Skeleton, b: Body) => (readonly [V3, number])[];
	anchor: "top" | "bottom";
	// (How close in, as a share of all of him - see framedShot.)
	zoom?: number;
	still?: true;
};
const limb = (l: Limb, room: number, end = room, tip = end) => [
	[l.root, room] as const,
	[l.mid, room] as const,
	[l.end, end] as const,
	[l.tip ?? l.end, tip] as const,
];
// (Behind his ankle to his heel, beyond his toes, round his hand.)
const HEEL = 0.35;
const TOE = 0.3;
const HAND = 0.3;
const FRAMINGS: Record<Exclude<GearView, "full">, Framing> = {
	upper: {
		points: (sk, b) => [
			// (Room over him for all the hair a man has - see hairGrown.ts.)
			[sk.head, b.headR * 1.7 + 0.1],
			...limb(sk.armR, HAND),
			...limb(sk.armL, HAND),
		],
		anchor: "top",
		zoom: 1.9,
	},
	lower: {
		points: (sk) => [
			[sk.pelvis, 0.4],
			...limb(sk.legR, 0.3, HEEL, TOE),
			...limb(sk.legL, 0.3, HEEL, TOE),
		],
		anchor: "bottom",
	},
	// (Up to the middle of his calves, for his socks.)
	feet: {
		points: (sk) =>
			[sk.legR, sk.legL].flatMap((l) => [
				[l.end, HEEL] as const,
				[l.tip ?? l.end, TOE] as const,
				[
					{
						f: (l.end.f + l.mid.f) / 2,
						s: (l.end.s + l.mid.s) / 2,
						u: (l.end.u + l.mid.u) / 2,
					},
					0.05,
				] as const,
			]),
		anchor: "bottom",
		still: true,
	},
};
const PAD = 0.05;
type Framed = { x: number; y: number; width: number; z: number };
const framedShot = (
	view: GearView,
	body: Body,
	st: PlayerState,
	w: number,
	h: number,
	still: boolean,
): Framed => {
	// (All of him: 1.25 times his height down the picture, looking at his
	// middle.)
	const allK = h / (body.H * 1.25);
	if (view === "full") {
		return { x: st.x, y: st.y, width: w / allK, z: body.H / 2 };
	}
	const { points, anchor, zoom, still: close } = FRAMINGS[view];
	const where = (v: V3, room: number): Pt3[] => {
		if (still && close) {
			const p = bodyPoint(st, v);
			return [
				{ ...p, x: p.x - room },
				{ ...p, x: p.x + room },
				{ ...p, z: p.z - room },
				{ ...p, z: p.z + room },
			];
		}
		const out = Math.hypot(v.f, v.s);
		return [
			{ x: st.x - out - room, y: st.y, z: v.u },
			{ x: st.x + out + room, y: st.y, z: v.u },
			{ x: st.x, y: st.y + out, z: v.u - room },
			{ x: st.x, y: st.y - out, z: v.u + room },
		];
	};
	// (Seen first ten feet across, then brought in - see cameraAt.)
	const width = 10;
	const cam = makeCamera({ x: st.x, width, y: st.y, z: 0 }, w, h, MAIN_RIG);
	let x0 = Infinity;
	let x1 = -Infinity;
	let y0 = Infinity;
	let y1 = -Infinity;
	for (const [v, room] of points(skeleton(body, poseOf(st)), body)) {
		for (const p of where(v, room)) {
			const at = project(cam, p);
			x0 = Math.min(x0, at.x);
			x1 = Math.max(x1, at.x);
			y0 = Math.min(y0, at.y);
			y1 = Math.max(y1, at.y);
		}
	}
	const fit =
		zoom === undefined
			? Math.min(
					(w * (1 - 2 * PAD)) / (x1 - x0),
					(h * (1 - 2 * PAD)) / (y1 - y0),
				)
			: (allK * zoom * width) / w;
	// (Moved up or down the picture to put that end of it there.)
	const [from, to] = anchor === "top" ? [y0, h * PAD] : [y1, h * (1 - PAD)];
	const k = (w / width) * fit;
	return {
		x: st.x,
		width: width / fit,
		y: st.y,
		z: (to - cam.cy - (from - cam.cy) * fit) / k,
	};
};
// (Brought to a new framing over about this long.)
const EASE_MS = 110;

// (Drawn at no more than this many pixels on a phone - see the drawing's
// effect.)
const PHONE =
	typeof matchMedia !== "undefined" && matchMedia("(pointer: coarse)").matches;
const PHONE_PX = 200_000;
// (By the card, as fine as the screen - two of its pixels to a point at most
// on a phone.)
const CARD_MOST = PHONE ? 2 : 3;
// What he stands in front of.
const BG = "#c99a5e";
// Enough of his pictures kept for a whole turn of him at that, in close (see
// SpriteCache.most): turning, nothing new to make after the first.
const KEEP_PX = PHONE ? 10_000_000 : 20_000_000;

// A turn every six seconds; dragged across the whole picture, half a turn.
const TURN_MS = 6000;
const DRAG_TURN = Math.PI;

// How he stands: easy, up in his jump shot, or down in his stance on
// defense - a sleeve on a raised arm, a knee sleeve on a bent knee.
export type GearPose = "stand" | "shoot" | "defend";
const POSES: Record<GearPose, { anim: PlayerState["anim"]; phase: number }> = {
	stand: { anim: "easy", phase: 0.1 },
	shoot: { anim: "shoot", phase: 0.42 },
	defend: { anim: "guard", phase: 0.25 },
};

// A team's uniform drawn from a picture (Team Info, or Manage Teams), as the
// game draws it (see broadcast.ts useKitArts): each loaded once a session.
const kitArts = new Map<string, Promise<KitArt | undefined>>();
const kitArtFor = (id: string): Promise<KitArt | undefined> => {
	let made = kitArts.get(id);
	if (!made) {
		made = (async () => {
			try {
				const url = (await toWorker("main", "getJerseySkins", [id]))?.[id];
				return url === undefined
					? undefined
					: kitArtOf(await loadKitPicture(url), id);
			} catch {
				return undefined;
			}
		})();
		kitArts.set(id, made);
	}
	return made;
};

// (Or from a picture of its own, being made: not kept.)
const kitArtOfUrl = async (url: string): Promise<KitArt | undefined> => {
	try {
		return kitArtOf(await loadKitPicture(url), url.slice(-48));
	} catch {
		return undefined;
	}
};

// A PLAYER IN HIS GEAR, turning slowly: his face, his build, his team's home
// or road uniform, his own gear with whatever has been picked for him over
// it (see common/playerGear.ts) - drawn by the game's own card, as the game
// draws him (see studio.ts): his head with depth, never his face's drawing
// (the page's own drawing of him only where there is no card to be had).
// Dragged, he turns with the finger and stays where he is left; a tap stops
// or starts his turning.
const GearPreview = ({
	pid,
	face: his,
	picks,
	realShoe,
	real,
	age,
	hurt,
	dress,
	skins,
	kitUrl,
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
	onWorn,
}: {
	pid: number;
	face: FaceConfig | undefined;
	picks: PlayerGear | undefined;
	// His real shoes from Real Team Info (see common/realShoes.ts), and what
	// the real man wore that season (common/realGear.ts).
	realShoe?: string;
	real?: PlayerGear;
	age?: number;
	// What he has been hurt lately (common/hurtGear.ts): what he wears for it
	// is on him here as it is in the game.
	hurt?: Hurt[];
	dress: TeamDress | undefined;
	// Its uniforms drawn from pictures, home and road, if it has them - or
	// this one's picture (a data URL), being made.
	skins?: JerseySkinIds;
	kitUrl?: string;
	side: "home" | "away";
	wordmark: string;
	jerseyNumber: string;
	lastName: string;
	hgt: number | undefined;
	weight: number | undefined;
	season: number | undefined;
	view: GearView;
	pose?: GearPose;
	width?: number;
	height?: number;
	// Told what he has on, each time it changes.
	onWorn?: (worn: Worn) => void;
}) => {
	const canvas = useRef<HTMLCanvasElement>(null);
	const lefty = leftyOf(pid, picks?.hand ?? real?.hand);
	// (His face with what he plays in on it.)
	const face = useMemo(
		() =>
			his &&
			faceInGear(pid, his, { gear: picks, realGear: real, hurt, age, season }),
		[pid, his, picks, real, hurt, age, season],
	);
	const onFace = face && onFaceOf(face);

	// Which way he faces, kept through every change to what he wears; whether
	// he is turning by himself; a drag under way; and the drawing woken for a
	// change of either (see the drawing's effect).
	const yaw = useRef(Math.PI / 2);
	const turning = useRef(true);
	const drag = useRef<{
		id: number;
		x: number;
		yaw: number;
		moved: boolean;
	}>(undefined);
	const wake = useRef(() => {});
	const refit = useRef(() => {});
	// (Held still by the shoes' view - see below.)
	const heldForFeet = useRef(false);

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

	// WHO DRAWS HIM: the game's own card, on this canvas (see studio.ts) -
	// or, with none to be had here (or the mesh not), the page. (A canvas of
	// each kind its own: one the card has had can't be the page's.)
	const [painter, setPainter] = useState<"card" | "page">("card");
	const studio = useRef<Studio>(undefined);
	useEffect(() => {
		if (painter !== "card" || mesh === "loading") {
			return;
		}
		const cv = canvas.current;
		const made = mesh === "ok" && cv ? studioOn(cv) : undefined;
		if (!made) {
			setPainter("page");
			return;
		}
		studio.current = made;
		return () => {
			studio.current = undefined;
			studioDrop(made);
		};
	}, [painter, mesh]);
	const card = painter === "card";

	// His head, as the game has it: on the card, with depth (see faces.ts
	// loadHead) - and he is shown once it is in, not before (his face's
	// drawing never on him). The page draws his face's drawing.
	const colors = dress?.colors;
	const [head, setHead] = useState<HeadSprite>();
	useEffect(() => {
		let alive = true;
		setHead(undefined);
		if (!face) {
			return;
		}
		void loadHead(face, colors, false, false, card).then(async (made) => {
			await made.deep;
			if (alive) {
				setHead(made.sprite);
			}
		});
		return () => {
			alive = false;
		};
	}, [face, colors, card]);
	// (No face to wait for: a plain head.)
	const headIn = !face || head !== undefined;

	// The uniform's picture, once it is in.
	const skin = kitUrl ?? (side === "home" ? skins?.home : skins?.away);
	const [art, setArt] = useState<{ id: string; art?: KitArt }>();
	useEffect(() => {
		if (skin === undefined) {
			return;
		}
		let alive = true;
		void (kitUrl === undefined ? kitArtFor(skin) : kitArtOfUrl(kitUrl)).then(
			(made) => {
				if (alive) {
					setArt({ id: skin, art: made });
				}
			},
		);
		return () => {
			alive = false;
		};
	}, [skin, kitUrl]);
	const kitArt = art !== undefined && art.id === skin ? art.art : undefined;

	// (A real shoe's picture, once it is in - see shoeArt.ts.)
	const shoeArts = useShoeArts();
	const { look, whole } = useMemo((): { look: Look; whole: PlayerGear } => {
		// (Made again once his shoe's picture is in: gearFor puts it on.)
		void shoeArts;
		const kits = kitsFor(dress, dress);
		const shown = side === "away" ? 0 : 1;
		const kit = dressKit(kits[shown], kitArt);
		kits[shown] = kit;
		const hc = headColors(face);
		const about = { picks, realShoe, season, real, age };
		const look: Look = {
			kit,
			...(kitArt ? { kitArt } : {}),
			gear: gearFor(pid, kit, {
				...about,
				colors,
				road: side === "away",
				hurt,
			}),
			skin: hc.skin,
			hair: hc.hair,
			cut: hc.cut,
			style: hc.style,
			profile: profileOf(face, colors),
			jerseyNumber,
			name: "",
			lastName,
			// (The uniform's own across his chest, if it has any.)
			wordmark: kit.chestText ?? wordmark,
			...(head ? { head } : {}),
			...(mesh === "ok" ? { real: true as const } : {}),
			hem: hemFor(pid, { season, picks, real }),
		};
		return {
			look,
			whole: wholeGear(pid, kits, {
				...about,
				colors: colors ?? DEFAULT_TEAM_COLORS,
			}),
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
		hurt,
		jerseyNumber,
		lastName,
		wordmark,
		head,
		mesh,
		season,
		shoeArts,
		kitArt,
	]);

	const { gear, hem } = look;
	useEffect(() => {
		if (gear && hem !== undefined) {
			onWorn?.({ gear, hem, ...(onFace ? { onFace } : {}), whole });
		}
	}, [gear, hem, onFace, whole, onWorn]);

	const body = useMemo(
		() => bodyOf(hgt, weight, mesh === "ok" ? MESH_BUILD : undefined),
		[hgt, weight, mesh],
	);

	useEffect(() => {
		const cv = canvas.current;
		if (!cv || mesh === "loading") {
			return;
		}
		const on = card ? studio.current : undefined;
		const ctx = card ? undefined : cv.getContext("2d");
		if (!on && !ctx) {
			return;
		}
		// SHARP: drawn at the screen's own pixels, three of them to a point at
		// most (two on a phone, by the card) - and on a screen with fewer, at
		// two all the same, shrunk to fit by the page: his edges smooth, his
		// lettering clean. (Drawn by the page, on a phone, no more than
		// PHONE_PX of them: the card's sheets he is made on are kept as big as
		// the biggest he has been - see sculptGl.ts.)
		const sharp = Math.min(
			on ? CARD_MOST : 3,
			Math.max(2, window.devicePixelRatio || 1),
			PHONE && !on ? Math.sqrt(PHONE_PX / (width * height)) : Infinity,
		);
		cv.width = Math.round(width * sharp);
		cv.height = Math.round(height * sharp);
		const { anim, phase } = POSES[pose];
		const stateAt = (turned: number) =>
			({
				pid,
				team: side === "away" ? 0 : 1,
				shown: true,
				x: 47,
				y: 25,
				z: 0,
				yaw: turned,
				anim,
				phase,
				moving: false,
				holding: false,
				// (Up off his left, a left-hander - see lefty.ts.)
				...(pose === "shoot" && lefty ? { mirror: true } : {}),
			}) as PlayerState;

		// Picked, the shoes' view holds him still for a close look at them -
		// and lets him turn again once another is picked, unless he has been
		// stopped or started by hand since.
		if (view === "feet" && turning.current) {
			turning.current = false;
			heldForFeet.current = true;
		} else if (view !== "feet" && heldForFeet.current) {
			turning.current = true;
			heldForFeet.current = false;
		}

		// Where the camera is, and where it is going (see framedShot): eased
		// there, in close on his shoes once he is still, back out once he
		// turns.
		const goalOf = () =>
			framedShot(
				view,
				body,
				stateAt(yaw.current),
				cv.width,
				cv.height,
				!turning.current && !drag.current,
			);
		let goal = goalOf();
		let shot = goal;
		let cam = makeCamera(shot, cv.width, cv.height, MAIN_RIG);
		const scratch = makeScratch();
		// (Never coarser in close: see SpriteCache.close.)
		const cache = makeSpriteCache();
		cache.close = true;
		cache.most = KEEP_PX;
		let drawn = Number.NaN;
		let moved = true;
		// (On the card: drawn again each frame till all of his head is in -
		// see studioDraw.)
		let settled = true;
		const draw = () => {
			const st = stateAt(yaw.current);
			if (on) {
				if (studioLost(on)) {
					setPainter("page");
					return;
				}
				// (Till his head is in: what he stands in front of, alone.)
				const done = studioDraw(
					on,
					cam,
					headIn ? [{ st, body, look }] : [],
					BG,
				);
				settled = done.settled || !done.drawn;
			} else if (ctx) {
				ctx.clearRect(0, 0, cv.width, cv.height);
				drawSprite(ctx, scratch, cam, st, body, look, 1, cache);
			}
			drawn = st.yaw;
			moved = false;
		};

		// Drawn a frame at a time only while he turns, by himself or by hand,
		// or the camera moves, and he is on the screen - stood still or
		// scrolled away, not at all.
		let raf = 0;
		let last = 0;
		let seen = true;
		const frame = (now: number) => {
			raf = 0;
			const dt = Math.min(100, now - last);
			last = now;
			if (turning.current && !drag.current) {
				yaw.current += (dt / TURN_MS) * Math.PI * 2;
			}
			if (shot !== goal) {
				const ease = 1 - Math.exp(-dt / EASE_MS);
				const next = {
					...goal,
					width: shot.width + (goal.width - shot.width) * ease,
					z: shot.z + (goal.z - shot.z) * ease,
				};
				shot =
					Math.abs(next.width - goal.width) < goal.width * 0.002 &&
					Math.abs(next.z - goal.z) < 0.005
						? goal
						: next;
				cam = makeCamera(shot, cv.width, cv.height, MAIN_RIG);
				moved = true;
			}
			if (moved || yaw.current !== drawn || !settled) {
				draw();
			}
			if (
				seen &&
				(turning.current || drag.current || shot !== goal || !settled)
			) {
				raf = requestAnimationFrame(frame);
			}
		};
		wake.current = () => {
			if (seen && raf === 0) {
				last = performance.now();
				raf = requestAnimationFrame(frame);
			}
		};
		refit.current = () => {
			goal = goalOf();
			wake.current();
		};
		const watch =
			typeof IntersectionObserver === "undefined"
				? undefined
				: new IntersectionObserver(([entry]) => {
						seen = entry?.isIntersecting ?? true;
						wake.current();
					});
		watch?.observe(cv);
		draw();
		wake.current();
		return () => {
			cancelAnimationFrame(raf);
			watch?.disconnect();
			// (His pictures let go of now, not whenever the page tidies up.)
			releaseSprites(cache);
			wake.current = () => {};
			refit.current = () => {};
		};
	}, [
		look,
		body,
		side,
		width,
		height,
		mesh,
		view,
		pose,
		pid,
		lefty,
		card,
		headIn,
	]);

	return (
		<canvas
			key={painter}
			ref={canvas}
			title="Drag to turn"
			style={{
				width,
				height,
				background: BG,
				borderRadius: 6,
				display: "block",
				cursor: "grab",
				touchAction: "pan-y",
			}}
			onPointerDown={(event) => {
				if (event.button !== 0 || drag.current) {
					return;
				}
				drag.current = {
					id: event.pointerId,
					x: event.clientX,
					yaw: yaw.current,
					moved: false,
				};
				event.currentTarget.setPointerCapture(event.pointerId);
				event.currentTarget.style.cursor = "grabbing";
			}}
			onPointerMove={(event) => {
				const d = drag.current;
				if (d?.id !== event.pointerId) {
					return;
				}
				const dx = event.clientX - d.x;
				if (!d.moved && Math.abs(dx) < 4) {
					return;
				}
				// (The side of him nearest the camera follows the finger.)
				d.moved = true;
				turning.current = false;
				heldForFeet.current = false;
				yaw.current = d.yaw - (dx / width) * DRAG_TURN;
				wake.current();
			}}
			onPointerUp={(event) => {
				const d = drag.current;
				if (d?.id !== event.pointerId) {
					return;
				}
				drag.current = undefined;
				event.currentTarget.style.cursor = "grab";
				if (!d.moved) {
					turning.current = !turning.current;
					heldForFeet.current = false;
				}
				refit.current();
			}}
			onPointerCancel={(event) => {
				if (drag.current?.id === event.pointerId) {
					drag.current = undefined;
					event.currentTarget.style.cursor = "grab";
					refit.current();
				}
			}}
		/>
	);
};

export default GearPreview;
